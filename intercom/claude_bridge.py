#!/usr/bin/env python3
"""Bidirectional NDJSON stdin/stdout streaming bridge for Claude Code (`llm-intercom`).

Spawned by Claude Code's `llm-intercom` mod via `$.process.open`.
Python 3.9+ compatible, zero third-party dependencies.
"""
from __future__ import annotations

import argparse
import json
import os
import queue
import signal
import socket
import sys
import threading
import time
from typing import Any, Dict, Optional, Sequence, Tuple

_SCRIPT_DIR = os.path.realpath(os.path.expanduser(
    os.environ.get("LLM_INTERCOM_HOME") or os.path.dirname(os.path.realpath(__file__))
))
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

import client as intercom_client
import protocol as proto

_BACKOFF_SECONDS = (0.5, 1.0, 2.0, 5.0, 10.0)
_BADGE_PERIODIC_INTERVAL_S = 15.0
_BADGE_MIN_GAP_S = 0.15
_SUB_RECV_TIMEOUT_S = 1.0
_MAX_RPC_WORKERS = 8

_FORWARDED_EVENTS = frozenset(
    {
        "deliver",
        "peer_idle_notice",
        "peer_message_status",
        "message_control",
    }
)
_BADGE_TRIGGER_EVENTS = frozenset(
    {
        "deliver",
        "message_control",
        "session_joined",
        "session_left",
    }
)
_BADGE_TRIGGER_OPS = frozenset(
    {
        "claim_inbox",
        "rollback_claim",
        "approve_held",
        "reject_held",
        "cancel",
        "send",
        "reply",
        "presence",
    }
)


def _is_parent_alive(parent_pid: int) -> bool:
    if parent_pid <= 1:
        return True
    try:
        os.kill(parent_pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


class ClaudeIntercomBridge:
    def __init__(
        self,
        session_id: str,
        cwd: str,
        parent_pid: int = 0,
        model: Optional[str] = None,
        name: Optional[str] = None,
        permission_mode: Optional[str] = None,
        socket_path: str = proto.NATIVE_SOCKET_PATH,
    ) -> None:
        self.session_id = session_id.strip()
        self.cwd = proto.normalize_path(cwd) or os.getcwd()
        self.parent_pid = int(parent_pid) if parent_pid else 0
        self.socket_path = socket_path

        self._state_lock = threading.Lock()
        self._status: str = "idle"
        self._status_detail: Optional[str] = None
        self._name: Optional[str] = name
        self._model: Optional[str] = model
        self._permission_mode: Optional[str] = permission_mode
        self._title = ""
        self._fenced = proto.may_be_fenced(self.cwd)

        self.endpoint_epoch: Optional[str] = None
        self.session_token: Optional[str] = (
            os.environ.get("LLM_INTERCOM_SESSION_TOKEN") or ""
        ).strip() or None
        self._replaced = False

        self._stdout_lock = threading.Lock()
        self._sock_lock = threading.Lock()
        self._active_sock: Optional[socket.socket] = None
        self._subscribed = threading.Event()
        self._stop_event = threading.Event()

        self._badge_wake = threading.Event()
        self._badge_force = False
        self._badge_lock = threading.Lock()
        self._last_badge: Optional[Tuple[int, int]] = None

        self._ctrl_queue: "queue.Queue[Optional[Dict[str, Any]]]" = queue.Queue()
        self._rpc_sem = threading.BoundedSemaphore(_MAX_RPC_WORKERS)

    def _log(self, msg: str) -> None:
        ts = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())
        try:
            sys.stderr.write(f"[{ts}] claude_bridge[{self.session_id[:12]}]: {msg}\n")
            sys.stderr.flush()
        except OSError:
            pass

    def emit(self, obj: Dict[str, Any]) -> bool:
        line = json.dumps(obj, separators=(",", ":"), ensure_ascii=False) + "\n"
        with self._stdout_lock:
            if self._stop_event.is_set() or (self._replaced and obj.get("event") != "replaced"):
                return False
            try:
                if sys.stdout.write(line) != len(line):
                    raise BrokenPipeError("short bridge write")
                sys.stdout.flush()
                return True
            except (ValueError, OSError):
                self.stop("stdout pipe closed")
                return False

    def stop(self, reason: str = "") -> None:
        if reason and not self._stop_event.is_set():
            self._log(f"stopping ({reason})")
        self._stop_event.set()
        self._badge_wake.set()
        try:
            self._ctrl_queue.put_nowait(None)
        except Exception:
            pass
        self._close_active_socket()

    def _close_active_socket(self) -> None:
        with self._sock_lock:
            sock = self._active_sock
            self._active_sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def _read_title(self) -> Optional[str]:
        """This session's title, "" when peers may not see it, None when it cannot be read."""
        if self._fenced:
            return ""
        root = os.environ.get("CLAUDE_CONFIG_DIR") or os.path.expanduser("~/.claude")
        try:
            # Claude Code does not document this file, so nothing here may depend on it.
            with open(os.path.join(root, "sessions", f"{self.parent_pid}.json"), encoding="utf-8") as f:
                data = json.load(f)
            if data["sessionId"] != self.session_id:
                return None
            title = " ".join(data["name"].split())
            fenced = proto.fenced_names()
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return None
        # Titles are written from the conversation, which may be about a fenced project.
        letters = proto.letters(title)
        if any(name in letters for name in fenced):
            return ""
        return title[:120]

    def _push_title(self) -> None:
        title = self._read_title()
        if title is None or title == self._title:
            return
        payload: Dict[str, Any] = {"session_id": self.session_id, "meta": {"title": title}}
        if self.session_token:
            payload["session_token"] = self.session_token
        try:
            intercom_client.IntercomClient(
                socket_path=self.socket_path, timeout=2.0, auto_start=False
            ).call("presence", payload, cancel_event=self._stop_event)
            self._title = title
        except Exception as exc:
            self._log(f"title update failed: {exc}")

    def _request_badge_refresh(self, force: bool = False) -> None:
        if force:
            with self._badge_lock:
                self._badge_force = True
        self._badge_wake.set()

    def _refresh_badge(self) -> None:
        if not self._subscribed.is_set() or self._stop_event.is_set():
            return
        with self._badge_lock:
            force = self._badge_force
            self._badge_force = False

        cli = intercom_client.IntercomClient(
            socket_path=self.socket_path, timeout=2.0, auto_start=False
        )
        try:
            lp_payload: Dict[str, Any] = {
                "session_id": self.session_id,
                "cwd": self.cwd,
            }
            if self.session_token:
                lp_payload["session_token"] = self.session_token
            peers_resp = cli.call(
                "list_peers", lp_payload, timeout=2.0, cancel_event=self._stop_event
            )
            peers = peers_resp.get("peers") or []
            if any(p.get("session_id") == self.session_id and p.get("privacy_fence") for p in peers):
                self._fenced = True
            peer_count = sum(
                1
                for p in peers
                if isinstance(p, dict)
                and p.get("session_id") != self.session_id
                and p.get("status") != "disconnected"
            )
            pk_payload: Dict[str, Any] = {
                "session_id": self.session_id,
                "include_held": True,
                "count_only": True,
            }
            if self.session_token:
                pk_payload["session_token"] = self.session_token
            inbox_resp = cli.call(
                "peek_inbox", pk_payload, timeout=2.0, cancel_event=self._stop_event
            )
            raw_unread = inbox_resp.get("unread_count")
            if isinstance(raw_unread, int):
                unread_count = raw_unread
            else:
                unread_count = len(inbox_resp.get("messages") or [])
        except Exception:
            return

        current = (peer_count, unread_count)
        with self._badge_lock:
            changed = force or (current != self._last_badge)
            if changed:
                self._last_badge = current
        if changed and not self._stop_event.is_set():
            self.emit({"event": "badge", "peers": peer_count, "unread": unread_count})

    def _subscribe_payload(self) -> Dict[str, Any]:
        title = self._read_title()
        with self._state_lock:
            payload: Dict[str, Any] = {
                "id": proto.new_id("sub_"),
                "op": "subscribe",
                "session_id": self.session_id,
                "harness": "claude",
                "delivery_tier": "push",
                "cwd": self.cwd,
                "status": self._status,
            }
            if self.parent_pid > 1:
                payload["session_pid"] = self.parent_pid
            if self._status_detail is not None:
                payload["status_detail"] = self._status_detail
            if self._name is not None:
                payload["name"] = self._name
            if self._model is not None:
                payload["model"] = self._model
            if self._permission_mode is not None:
                payload["permission_mode"] = self._permission_mode
            if self.session_token:
                payload["session_token"] = self.session_token
            if title is not None:
                self._title = title
                payload["meta"] = {"title": title}
        return payload

    def _connect_and_subscribe(self) -> socket.socket:
        if not os.path.exists(self.socket_path):
            intercom_client.ensure_broker_running(
                socket_path=self.socket_path, timeout=1.5
            )
        if self._stop_event.is_set():
            raise RuntimeError("bridge stopping")

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            try:
                sock.connect(self.socket_path)
            except (FileNotFoundError, ConnectionRefusedError):
                if self._stop_event.is_set():
                    raise
                if intercom_client.ensure_broker_running(
                    socket_path=self.socket_path, timeout=1.5
                ):
                    try:
                        sock.close()
                    except OSError:
                        pass
                    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                    sock.settimeout(5.0)
                    sock.connect(self.socket_path)
                else:
                    raise
        except Exception:
            try:
                sock.close()
            except OSError:
                pass
            raise
        return sock

    def _subscriber_loop(self) -> None:
        backoff_idx = 0
        while not self._stop_event.is_set():
            sock: Optional[socket.socket] = None
            try:
                sock = self._connect_and_subscribe()
                with self._sock_lock:
                    if self._stop_event.is_set():
                        sock.close()
                        break
                    self._active_sock = sock

                sock.sendall(proto.encode_ndjson(self._subscribe_payload()))

                sock.settimeout(_SUB_RECV_TIMEOUT_S)
                handshake_deadline = time.monotonic() + 5.0
                buf = b""
                while b"\n" not in buf:
                    if self._stop_event.is_set():
                        break
                    if time.monotonic() >= handshake_deadline:
                        raise socket.timeout("timed out waiting for subscribe ack")
                    try:
                        chunk = sock.recv(65536)
                    except socket.timeout:
                        continue
                    if not chunk:
                        raise EOFError("broker closed during subscribe handshake")
                    buf += chunk
                    if len(buf) > proto.MAX_FRAME_BYTES and b"\n" not in buf:
                        raise ValueError("subscribe handshake exceeded MAX_FRAME_BYTES")

                if self._stop_event.is_set():
                    break

                first_line, buf = buf.split(b"\n", 1)
                resp = proto.decode_ndjson(first_line)
                if not resp.get("ok"):
                    if resp.get("code") == "E_PRIVACY_FENCE":
                        self._log("Private session requires its original owner or bound session token")
                        self._replaced = True
                        self.emit({"event": "replaced"})
                        self.stop("private session ownership required")
                        return
                    raise RuntimeError(
                        f"subscribe rejected: {resp.get('code')} {resp.get('error')}"
                    )

                sess = resp.get("session") if isinstance(resp.get("session"), dict) else {}
                ep = sess.get("endpoint_epoch") or resp.get("endpoint_epoch")
                if ep:
                    self.endpoint_epoch = str(ep)
                tok = sess.get("session_token") or resp.get("session_token")
                if tok:
                    self.session_token = str(tok)

                ready_session = dict(sess)
                if self.session_token and "session_token" not in ready_session:
                    ready_session["session_token"] = self.session_token
                if self.endpoint_epoch and "endpoint_epoch" not in ready_session:
                    ready_session["endpoint_epoch"] = self.endpoint_epoch

                self._subscribed.set()
                backoff_idx = 0
                sock.settimeout(_SUB_RECV_TIMEOUT_S)
                self.emit({"event": "ready", "session": ready_session})
                self._request_badge_refresh(force=True)

                while not self._stop_event.is_set():
                    while b"\n" in buf:
                        line, buf = buf.split(b"\n", 1)
                        if not line.strip():
                            continue
                        try:
                            frame = proto.decode_ndjson(line)
                        except Exception as exc:
                            self._log(f"malformed frame from broker: {exc}")
                            continue
                        self._handle_broker_frame(frame)
                        if self._stop_event.is_set():
                            break

                    if self._stop_event.is_set():
                        break

                    try:
                        chunk = sock.recv(65536)
                    except socket.timeout:
                        continue
                    if not chunk:
                        break
                    buf += chunk
                    if len(buf) > proto.MAX_FRAME_BYTES and b"\n" not in buf:
                        raise ValueError("incoming broker frame exceeded MAX_FRAME_BYTES")
            except Exception as exc:
                if not self._stop_event.is_set():
                    self._log(f"broker subscriber disconnected: {exc}")
            finally:
                if self._subscribed.is_set():
                    self._subscribed.clear()
                    if not self._stop_event.is_set():
                        self.emit({"event": "offline"})
                with self._sock_lock:
                    if self._active_sock is sock:
                        self._active_sock = None
                if sock is not None:
                    try:
                        sock.close()
                    except OSError:
                        pass

            if self._stop_event.is_set():
                break
            delay = _BACKOFF_SECONDS[min(backoff_idx, len(_BACKOFF_SECONDS) - 1)]
            backoff_idx += 1
            self._stop_event.wait(delay)

    def _handle_broker_frame(self, frame: Dict[str, Any]) -> None:
        ev = frame.get("event")
        if not ev or ev == "ping":
            return
        if ev == "replaced":
            self._replaced = True
            self.emit({"event": "replaced"})
            self.stop("replaced by newer subscriber")
            return
        if ev in _FORWARDED_EVENTS:
            self.emit(frame)
        if ev in _BADGE_TRIGGER_EVENTS:
            self._request_badge_refresh(force=False)

    def _spawn_rpc_worker(self, cmd: Dict[str, Any]) -> None:
        if self._stop_event.is_set():
            return
        if not self._rpc_sem.acquire(blocking=False):
            self.emit({
                "event": "rpc_result",
                "req_id": cmd.get("req_id"),
                "ok": False,
                "code": "E_BRIDGE_BUSY",
                "error": "Bridge RPC workers busy. Retry shortly.",
            })
            return

        def _run() -> None:
            try:
                if not self._stop_event.is_set():
                    self._execute_rpc(cmd)
            except Exception as exc:
                self._log(f"rpc worker error: {exc}")
            finally:
                self._rpc_sem.release()

        try:
            # A claim may already have committed when shutdown starts.
            threading.Thread(
                target=_run, name="claude-rpc", daemon=cmd.get("op") != "claim_inbox"
            ).start()
        except RuntimeError:
            self._rpc_sem.release()
            raise

    def _execute_rpc(self, cmd: Dict[str, Any]) -> None:
        req_id = cmd.get("req_id")
        op = str(cmd.get("op") or "").strip()
        payload = cmd.get("payload")
        if payload is None:
            payload = {}
        if not op or not isinstance(payload, dict):
            self.emit(
                {
                    "event": "rpc_result",
                    "req_id": req_id,
                    "ok": False,
                    "code": "E_INVALID_REQUEST",
                    "error": "rpc requires non-empty 'op' and object 'payload'",
                }
            )
            return

        rpc_payload = dict(payload)
        if self.session_token and not rpc_payload.get("session_token"):
            rpc_payload["session_token"] = self.session_token
        if (
            "owner_origin" in cmd
            and cmd["owner_origin"] is not None
            and "owner_origin" not in rpc_payload
        ):
            rpc_payload["owner_origin"] = cmd["owner_origin"]

        if op == "ask":
            try:
                timeout_ms = int(rpc_payload.get("timeout_ms") or proto.DEFAULT_ASK_TIMEOUT_MS)
            except (TypeError, ValueError):
                timeout_ms = proto.DEFAULT_ASK_TIMEOUT_MS
            eff_timeout = (max(1000, timeout_ms) / 1000.0) + 5.0
        else:
            try:
                eff_timeout = float(cmd.get("timeout") or 10.0)
            except (TypeError, ValueError):
                eff_timeout = 10.0

        cli = intercom_client.IntercomClient(
            socket_path=self.socket_path, timeout=eff_timeout, auto_start=True
        )
        try:
            resp = cli.call(
                op,
                rpc_payload,
                timeout=eff_timeout,
                cancel_event=None if op == "claim_inbox" else self._stop_event,
            )
            if op == "presence":
                sess_out = (
                    resp.get("session")
                    if isinstance(resp, dict) and isinstance(resp.get("session"), dict)
                    else {}
                )
                with self._state_lock:
                    if sess_out.get("status") in proto.VALID_STATUSES:
                        self._status = str(sess_out["status"])
                    if "status_detail" in rpc_payload:
                        self._status_detail = rpc_payload["status_detail"]
                    if "name" in rpc_payload and rpc_payload["name"] is not None:
                        self._name = str(rpc_payload["name"])
            delivered = not self._stop_event.is_set() and self.emit(
                {
                    "event": "rpc_result",
                    "req_id": req_id,
                    "ok": True,
                    "result": resp,
                }
            )
            if not delivered and op == "claim_inbox":
                ids = [m["message_id"] for m in resp.get("messages", [])]
                if ids:
                    cli.rollback_claim(
                        rpc_payload["session_id"], ids,
                        expected_claimer=rpc_payload.get("claimer"),
                        detail="bridge closed before claim handoff",
                        timeout=0.5, session_token=rpc_payload.get("session_token"),
                    )
            if op in _BADGE_TRIGGER_OPS:
                self._request_badge_refresh(force=False)
        except intercom_client.IntercomClientError as exc:
            if not self._stop_event.is_set():
                self.emit(
                    {
                        "event": "rpc_result",
                        "req_id": req_id,
                        "ok": False,
                        "code": exc.code,
                        "error": exc.message,
                    }
                )
        except intercom_client.BrokerUnavailableError as exc:
            if not self._stop_event.is_set():
                self.emit(
                    {
                        "event": "rpc_result",
                        "req_id": req_id,
                        "ok": False,
                        "code": "E_BROKER_UNAVAILABLE",
                        "error": str(exc),
                    }
                )
        except Exception as exc:
            if not self._stop_event.is_set():
                self.emit(
                    {
                        "event": "rpc_result",
                        "req_id": req_id,
                        "ok": False,
                        "code": "E_BRIDGE_ERROR",
                        "error": str(exc),
                    }
                )

    def _control_worker_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                item = self._ctrl_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            if item is None or self._stop_event.is_set():
                return
            while not self._subscribed.wait(0.5):
                if self._stop_event.is_set():
                    return
            kind = item.get("cmd")
            cli = intercom_client.IntercomClient(
                socket_path=self.socket_path, timeout=3.0, auto_start=True
            )
            try:
                if kind == "presence":
                    updates: Dict[str, Any] = {}
                    for field in (
                        "status",
                        "status_detail",
                        "name",
                        "model",
                        "cwd",
                        "permission_mode",
                    ):
                        if field in item and item[field] is not None:
                            updates[field] = item[field]
                    if updates:
                        pres_payload: Dict[str, Any] = {"session_id": self.session_id}
                        pres_payload.update(updates)
                        tok = item.get("session_token") or self.session_token
                        if tok:
                            pres_payload["session_token"] = tok
                        cli.call("presence", pres_payload, cancel_event=self._stop_event)
                        # A turn starts right after the prompt hook claimed mail in its own process.
                        self._request_badge_refresh()
                elif kind == "human_turn":
                    ht_payload: Dict[str, Any] = {"session_id": self.session_id}
                    tok = item.get("session_token") or self.session_token
                    if tok:
                        ht_payload["session_token"] = tok
                    try:
                        cli.call("human_turn", ht_payload, cancel_event=self._stop_event)
                    except intercom_client.IntercomClientError as exc:
                        # This refusal precedes dispatch. A transport timeout could have applied the reset.
                        if exc.code != "E_RATE_LIMITED" or self._stop_event.wait(0.12):
                            raise
                        cli.call("human_turn", ht_payload, cancel_event=self._stop_event)
            except Exception as exc:
                if not self._stop_event.is_set():
                    self._log(f"{kind} RPC failed: {exc}")

    def _stdin_reader_loop(self) -> None:
        try:
            while not self._stop_event.is_set():
                line = sys.stdin.readline()
                if line == "":
                    # Stdin reached EOF (Claude session closed).
                    self.stop("stdin EOF")
                    return
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    cmd = json.loads(stripped)
                except Exception as exc:
                    self._log(f"ignoring invalid JSON on stdin: {exc}")
                    continue
                if not isinstance(cmd, dict):
                    continue
                kind = cmd.get("cmd")
                if kind == "shutdown":
                    self.stop("shutdown command")
                    return
                if kind == "presence":
                    with self._state_lock:
                        if cmd.get("status") in proto.VALID_STATUSES:
                            self._status = str(cmd["status"])
                        if "status_detail" in cmd:
                            self._status_detail = cmd["status_detail"]
                        if "name" in cmd and cmd["name"] is not None:
                            self._name = str(cmd["name"])
                        if "model" in cmd and cmd["model"] is not None:
                            self._model = str(cmd["model"])
                        if "permission_mode" in cmd and cmd["permission_mode"] is not None:
                            self._permission_mode = str(cmd["permission_mode"])
                        if "cwd" in cmd and cmd["cwd"]:
                            self.cwd = proto.normalize_path(str(cmd["cwd"]))
                    self._ctrl_queue.put(cmd)
                elif kind == "human_turn":
                    self._ctrl_queue.put(cmd)
                elif kind == "rpc":
                    self._spawn_rpc_worker(cmd)
                else:
                    self._log(f"ignoring unknown stdin cmd: {kind!r}")
        except Exception as exc:
            if not self._stop_event.is_set():
                self._log(f"stdin reader error: {exc}")
                self.stop("stdin error")

    def _monitor_and_badge_loop(self) -> None:
        last_badge_ts = 0.0
        while not self._stop_event.is_set():
            if self.parent_pid > 1 and not _is_parent_alive(self.parent_pid):
                self.stop(f"parent pid {self.parent_pid} exited")
                return

            now = time.monotonic()
            dirty = self._badge_wake.is_set()
            if dirty:
                self._badge_wake.clear()
            periodic_due = (now - last_badge_ts) >= _BADGE_PERIODIC_INTERVAL_S
            if self._subscribed.is_set() and (dirty or periodic_due):
                if dirty and (now - last_badge_ts) < _BADGE_MIN_GAP_S:
                    self._stop_event.wait(_BADGE_MIN_GAP_S - (now - last_badge_ts))
                self._refresh_badge()
                self._push_title()
                last_badge_ts = time.monotonic()

            # Wait up to 1.0s (for parent-PID monitoring) or wake immediately on badge/stop.
            if self._badge_wake.wait(timeout=1.0):
                if self._stop_event.is_set():
                    return

    def _unregister_best_effort(self) -> None:
        if not self.endpoint_epoch or self._replaced:
            return
        try:
            intercom_client.IntercomClient(
                socket_path=self.socket_path, timeout=1.5, auto_start=False
            ).unregister(
                self.session_id,
                endpoint_epoch=self.endpoint_epoch,
                session_token=self.session_token,
            )
        except Exception:
            pass

    def run(self) -> int:
        if self.parent_pid > 1 and not _is_parent_alive(self.parent_pid):
            return 0

        stdin_thread = threading.Thread(
            target=self._stdin_reader_loop, name="claude-stdin", daemon=True
        )
        ctrl_thread = threading.Thread(
            target=self._control_worker_loop, name="claude-ctrl", daemon=True
        )
        sub_thread = threading.Thread(
            target=self._subscriber_loop, name="claude-sub", daemon=True
        )
        mon_thread = threading.Thread(
            target=self._monitor_and_badge_loop, name="claude-mon", daemon=True
        )

        stdin_thread.start()
        ctrl_thread.start()
        sub_thread.start()
        mon_thread.start()

        try:
            while not self._stop_event.is_set():
                self._stop_event.wait(0.5)
        finally:
            self._stop_event.set()
            self._badge_wake.set()
            try:
                self._ctrl_queue.put_nowait(None)
            except Exception:
                pass
            self._close_active_socket()
            self._unregister_best_effort()
            sub_thread.join(timeout=1.5)
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="claude_bridge",
        description="Bidirectional NDJSON stdin/stdout streaming bridge for Claude Code.",
    )
    parser.add_argument("--rollback-only", action="store_true")
    parser.add_argument("--session-id", required=True, help="Claude Code session ID.")
    parser.add_argument("--cwd", required=True, help="Session working directory.")
    parser.add_argument("--parent-pid", type=int, default=0, help="Owning Claude process PID.")
    parser.add_argument("--model", help="Active model identifier.")
    parser.add_argument("--name", help="Human-readable session name.")
    parser.add_argument("--permission-mode", help="Claude Code permission mode.")
    parser.add_argument(
        "--socket",
        default=proto.NATIVE_SOCKET_PATH,
        help="Path to native broker UDS socket (default: %(default)s)",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    args.socket = os.path.expanduser(args.socket)

    if args.rollback_only:
        try:
            data = json.loads(sys.stdin.readline(proto.MAX_FRAME_BYTES))
            payload = data["payload"]
            if payload["session_id"] != args.session_id or data["op"] != "rollback_claim":
                return 1
            client = intercom_client.IntercomClient(args.socket, timeout=1.0, auto_start=False)
            client.call("rollback_claim", payload)
            return 0
        except (OSError, ValueError, KeyError, TypeError, intercom_client.IntercomClientError,
                intercom_client.BrokerUnavailableError):
            return 1

    bridge = ClaudeIntercomBridge(
        session_id=args.session_id,
        cwd=args.cwd,
        parent_pid=args.parent_pid,
        model=args.model,
        name=args.name,
        permission_mode=args.permission_mode,
        socket_path=args.socket,
    )

    def _handle_signal(_signum: int, _frame: Any) -> None:
        # Signal-safe: ONLY set _stop_event (no lock acquisition, no stderr writes).
        bridge._stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    return bridge.run()


if __name__ == "__main__":
    sys.exit(main())
