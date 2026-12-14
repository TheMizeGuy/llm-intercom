#!/usr/bin/env python3
"""Long-lived session-owned push wake relay for Antigravity (`agy`).

Keeps ANTIGRAVITY_LS_ADDRESS, ANTIGRAVITY_CSRF_TOKEN, and
LLM_INTERCOM_SESSION_TOKEN strictly in process RAM; never writes secrets to
disk, logs, SQLite, or argv. Uses pure pointer-wake signals so message bodies
are never placed in argv and PreInvocation(invocationNum=0) claims them over UDS.

Python 3.9+ compatible, zero third-party dependencies.
"""
from __future__ import annotations

import argparse
import errno
import fcntl
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Tuple

_SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

import client as intercom_client
import protocol as proto

_BACKOFF_SECONDS = (0.5, 1.0, 2.0, 5.0, 10.0)
_LS_DEAD_THRESHOLD_S = 5.0
_GET_CONV_TIMEOUT_S = 3.0
_MAX_CONVERSATION_BYTES = 8 * 1024 * 1024
_AGENTAPI_TIMEOUT_S = 15.0
_SUB_RECV_TIMEOUT_S = 1.0
_WAKE_COOLDOWN_S = 2.5
_PRIO_RANK = {"now": 0, "next": 1, "later": 2}

# Direct opener bypassing system HTTP proxies for local LS calls.
_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _safe_conv_id(session_id: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "_", session_id.strip())
    return cleaned[:120] or "unknown"


def _resolve_agentapi_exe(env_exe: str = "") -> str:
    if env_exe.strip():
        return os.path.expanduser(env_exe.strip())
    for candidate in (
        "agentapi",
        os.path.join(proto.HOME, ".gemini", "antigravity-cli", "bin", "agentapi"),
        "agy",
        os.path.join(proto.HOME, ".local", "bin", "agy"),
    ):
        resolved = shutil.which(candidate)
        if resolved:
            return resolved
    return "agentapi"


def build_agentapi_command(
    agentapi_exe: str, title: str, session_id: str, body: str
) -> List[str]:
    if agentapi_exe.endswith("/agy") or os.path.basename(agentapi_exe) == "agy":
        return [
            agentapi_exe,
            "agentapi",
            "send-message",
            "--title",
            title,
            "--",
            session_id,
            body,
        ]
    return [agentapi_exe, "send-message", "--title", title, "--", session_id, body]


def _extract_run_state(payload: Any) -> Optional[str]:
    if not isinstance(payload, dict):
        return None
    conv = payload.get("conversation", payload)
    if not isinstance(conv, dict):
        return None
    state = conv.get("state")
    if not isinstance(state, dict):
        return None
    val = state.get("runState")
    return str(val) if isinstance(val, str) and val else None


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


class SingleInstanceLock:
    """Atomic flock-backed single-instance PID file (0600 inside 0700 dir)."""

    def __init__(self, pid_path: str) -> None:
        self.pid_path = pid_path
        self._fd: Optional[int] = None
        self._ino: Optional[int] = None

    def acquire(self) -> bool:
        proto.ensure_private_dir(os.path.dirname(os.path.abspath(self.pid_path)))
        for _ in range(3):
            fd = os.open(self.pid_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                try:
                    os.chmod(self.pid_path, 0o600)
                except OSError:
                    pass
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                        os.close(fd)
                        return False
                    os.close(fd)
                    raise
                # Verify the path still points to the inode we locked.
                try:
                    st_path = os.stat(self.pid_path)
                    st_fd = os.fstat(fd)
                except FileNotFoundError:
                    os.close(fd)
                    continue
                if st_path.st_ino != st_fd.st_ino:
                    os.close(fd)
                    continue
                os.ftruncate(fd, 0)
                os.lseek(fd, 0, os.SEEK_SET)
                os.write(fd, f"{os.getpid()}\n".encode("ascii"))
                self._fd = fd
                self._ino = st_fd.st_ino
                return True
            except Exception:
                try:
                    os.close(fd)
                except OSError:
                    pass
                raise
        return False

    def release(self) -> None:
        fd = self._fd
        ino = self._ino
        self._fd = None
        self._ino = None
        if fd is None:
            return
        try:
            try:
                st = os.stat(self.pid_path)
                if ino is not None and st.st_ino == ino:
                    os.unlink(self.pid_path)
            except OSError:
                pass
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass


class AgyWakeRelay:
    def __init__(
        self,
        session_id: str,
        cwd: str,
        parent_pid: int = 0,
        model: Optional[str] = None,
        name: Optional[str] = None,
        workspace_paths: Optional[Sequence[str]] = None,
        socket_path: str = proto.NATIVE_SOCKET_PATH,
        ls_address: Optional[str] = None,
        csrf_token: Optional[str] = None,
        agentapi_exe: Optional[str] = None,
        initial_status: str = "idle",
    ) -> None:
        self.session_id = session_id.strip()
        self.cwd = proto.normalize_path(cwd) or os.getcwd()
        self.parent_pid = int(parent_pid) if parent_pid else 0
        self.model = model
        self.name = name
        self.initial_status = initial_status if initial_status in ("idle", "busy") else "idle"
        self.workspace_paths = [
            proto.normalize_path(p) for p in (workspace_paths or []) if p
        ]
        self.socket_path = socket_path

        # Kept strictly in RAM; never persisted, logged, or sent over broker RPCs.
        self._ls_address = (
            os.environ.get("ANTIGRAVITY_LS_ADDRESS", "")
            if ls_address is None
            else ls_address
        ).strip()
        self._csrf_token = (
            os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "")
            if csrf_token is None
            else csrf_token
        )
        raw_exe = (
            os.environ.get("ANTIGRAVITY_AGENTAPI_EXE", "")
            if agentapi_exe is None
            else agentapi_exe
        )
        self._agentapi_exe = _resolve_agentapi_exe(raw_exe)

        self.endpoint_epoch: Optional[str] = None
        self.session_token: Optional[str] = (
            os.environ.get("LLM_INTERCOM_SESSION_TOKEN") or ""
        ).strip() or None
        self.privacy_fence: Optional[str] = proto.classify_privacy_fence(
            self.cwd, self.workspace_paths
        )

        self._stop_event = threading.Event()
        self._pending_drain = threading.Event()
        self._unregister_on_exit = False
        self._replaced = False
        self._sock_lock = threading.Lock()
        self._active_sock: Optional[socket.socket] = None
        self._subscribed = False
        self._wake_cooldown_s: float = _WAKE_COOLDOWN_S
        self._last_wake_ts: float = 0.0
        self._last_wake_ids: Tuple[str, ...] = ()
        self._last_unread_count = 0
        self._wake_attempts = 0
        self._ls_state_lock = threading.Lock()
        self._ls_dead_since: Optional[float] = None
        self._oversize_retry_at = 0.0

    def redact(self, text: str) -> str:
        """Scrub in-RAM Antigravity secrets before any log or receipt output."""
        out = str(text or "")
        if self._csrf_token:
            out = out.replace(self._csrf_token, "[REDACTED]")
        if self._ls_address:
            out = out.replace(self._ls_address, "[LS_ADDR]")
        if self.session_token:
            out = out.replace(self.session_token, "[REDACTED_TOKEN]")
        return out

    def _log(self, msg: str) -> None:
        ts = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())
        safe_msg = self.redact(msg)
        try:
            sys.stderr.write(f"[{ts}] agy_wake_relay[{self.session_id[:12]}]: {safe_msg}\n")
            sys.stderr.flush()
        except OSError:
            pass

    def stop(self, reason: str = "") -> None:
        if reason and not self._stop_event.is_set():
            self._log(f"stopping ({reason})")
        self._stop_event.set()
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

    def _note_ls_status(self, status: str) -> bool:
        """Track sustained missing conversations, invalid credentials or refused connections."""
        now = time.monotonic()
        with self._ls_state_lock:
            if status == "OK":
                self._ls_dead_since = None
                return False
            if status == "DEAD":
                if self._ls_dead_since is None:
                    self._ls_dead_since = now
                    return False
                return (now - self._ls_dead_since) > _LS_DEAD_THRESHOLD_S
            return False

    def query_run_state(self) -> Tuple[str, Optional[str]]:
        """Query Antigravity GetConversation in RAM. Returns (status, runState)."""
        if not self._ls_address:
            return ("NO_LS", None)
        if time.monotonic() < self._oversize_retry_at:
            return ("ERROR", None)
        base = self._ls_address.rstrip("/")
        if not (base.startswith("http://") or base.startswith("https://")):
            base = f"http://{base}"
        url = f"{base}/product.v1.ConversationService/GetConversation"
        body = json.dumps({"conversationId": self.session_id}).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
        }
        try:
            req = urllib.request.Request(url, data=body, headers=headers, method="POST")
            req.add_unredirected_header("x-antigravity-csrf-token", self._csrf_token)
            with _NO_PROXY_OPENER.open(req, timeout=_GET_CONV_TIMEOUT_S) as resp:
                raw = resp.read(_MAX_CONVERSATION_BYTES + 1)
                if len(raw) > _MAX_CONVERSATION_BYTES:
                    if self._oversize_retry_at:
                        self.stop("GetConversation repeatedly exceeded size limit, falling back to hooks")
                    else:
                        self._oversize_retry_at = time.monotonic() + _LS_DEAD_THRESHOLD_S
                    return ("ERROR", None)
                self._oversize_retry_at = 0.0
                data = json.loads(raw.decode("utf-8", "replace"))
                run_state = _extract_run_state(data)
                self._note_ls_status("OK")
                return ("OK", run_state)
        except urllib.error.HTTPError as exc:
            missing = exc.code == 404
            auth_failed = exc.code in (401, 403)
            with exc:
                if not missing and not auth_failed:
                    try:
                        parsed = json.loads(exc.read(4096))
                        missing = isinstance(parsed, dict) and parsed.get("code") == "not_found"
                    except Exception:
                        pass
            if missing or auth_failed:
                if self._note_ls_status("DEAD"):
                    # Release a stale relay lock so a new hook can supply fresh LS credentials.
                    self._unregister_on_exit = missing
                    self.stop(f"GetConversation returned {exc.code} for >5s")
                return ("DEAD", None)
            self._note_ls_status("OK")
            self._log(f"GetConversation HTTP error {exc.code}")
            return ("ERROR", None)
        except urllib.error.URLError as exc:
            reason = exc.reason
            if isinstance(reason, ConnectionRefusedError) or (
                isinstance(reason, OSError) and reason.errno == errno.ECONNREFUSED
            ):
                if self._note_ls_status("DEAD"):
                    self._unregister_on_exit = True
                    self.stop("GetConversation connection refused for >5s")
                return ("DEAD", None)
            self._log(f"GetConversation URL error: {type(reason).__name__}")
            return ("ERROR", None)
        except ConnectionRefusedError:
            if self._note_ls_status("DEAD"):
                self._unregister_on_exit = True
                self.stop("GetConversation connection refused for >5s")
            return ("DEAD", None)
        except Exception as exc:
            self._log(f"GetConversation error: {type(exc).__name__}")
            return ("ERROR", None)

    def _invoke_agentapi(self, title: str, body: str) -> Tuple[int, str]:
        cmd = build_agentapi_command(self._agentapi_exe, title, self.session_id, body)
        child_env = proto.build_clean_subprocess_env()
        if self._ls_address:
            child_env["ANTIGRAVITY_LS_ADDRESS"] = self._ls_address
        if self._csrf_token:
            child_env["ANTIGRAVITY_CSRF_TOKEN"] = self._csrf_token
        try:
            proc = subprocess.run(
                cmd,
                env=child_env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=_AGENTAPI_TIMEOUT_S,
            )
            detail = (proc.stderr or proc.stdout or "").strip()
            return (proc.returncode, self.redact(detail))
        except subprocess.TimeoutExpired:
            return (124, "agentapi send-message timed out")
        except OSError as exc:
            return (127, self.redact(f"agentapi exec failed: {exc}"))

    def _rpc_client(self, timeout: float = 4.0, auto_start: bool = False) -> intercom_client.IntercomClient:
        return intercom_client.IntercomClient(
            socket_path=self.socket_path,
            timeout=timeout,
            auto_start=auto_start,
        )

    def _drain_pending_inbox(self) -> None:
        if self._stop_event.is_set() or not self._pending_drain.is_set():
            return
        if self._last_wake_ts and time.monotonic() - self._last_wake_ts < self._wake_cooldown_s:
            return

        # Clear before I/O so an arrival during a peek or wake schedules another drain.
        self._pending_drain.clear()
        status, run_state = self.query_run_state()
        if status != "OK" or run_state != "RUN_STATE_IDLE":
            self._pending_drain.set()
            return
        try:
            peek = self._rpc_client(timeout=3.0).call(
                "peek_inbox",
                {"session_id": self.session_id, "session_token": self.session_token, "wake_only": True, "wake_source": True},
            )
            wakeable = [
                m for m in peek.get("messages", [])
                if m.get("message_id") and not m.get("no_wake")
            ]
            ids = tuple(m["message_id"] for m in wakeable)
            # Hooks lacking a wake banner may drain higher-priority silent mail first.
            unread = peek["unread_count"]
            if ids != self._last_wake_ids or unread < self._last_unread_count:
                self._wake_attempts = 0
            self._last_wake_ids = ids
            self._last_unread_count = unread
            # A pointer only starts the hook. Recheck after cooldown for unclaimed pages,
            # but do not keep starting turns when the same page never drains.
            if not ids or self._stop_event.is_set() or self._wake_attempts >= 2:
                return
            priority = min(
                (m.get("priority") or "next" for m in wakeable),
                key=lambda p: _PRIO_RANK.get(p, 1),
            )
            body = proto.format_pointer_wake_signal(count=len(wakeable), priority=priority)
            self._wake_attempts += 1
            # The agentapi title goes into argv. Only use a known harness and a hashed reference.
            title = "Intercom message"
            source = peek.get("wake_source") or {}
            ref = source.get("ref")
            label = {"claude": "Claude Code", "codex": "Codex", "agy": "Antigravity", "cli": "CLI"}.get(
                source.get("harness")
            )
            if label and isinstance(ref, str) and re.fullmatch("[0-9a-f]{6}", ref):
                title = f"Message from {label} [{ref}]"
                if source.get("expects_reply"):
                    title += " · reply requested"
            rc, detail = self._invoke_agentapi(title, body)
            self._last_wake_ts = time.monotonic()
            if rc:
                self._log(f"agentapi pointer wake failed (rc={rc}): {self.redact(detail)[:240]}")
            self._pending_drain.set()
        except Exception as exc:
            self._log(f"pointer wake failed: {exc}")
            self._pending_drain.set()

    def _watchdog_loop(self) -> None:
        next_check = time.monotonic() + 2.0
        while not self._stop_event.is_set():
            pending = self._pending_drain.wait(1.0)
            if self._stop_event.is_set():
                break
            if self.parent_pid > 1 and not _is_parent_alive(self.parent_pid):
                self._unregister_on_exit = True
                self.stop(f"parent pid {self.parent_pid} exited")
                return
            if pending:
                self._drain_pending_inbox()
                if self._pending_drain.is_set():
                    self._stop_event.wait(1.0)
            elif self._ls_address and time.monotonic() >= next_check:
                self.query_run_state()
                next_check = time.monotonic() + 2.0

    def _subscribe_payload(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "id": proto.new_id("sub_"),
            "op": "subscribe",
            "session_id": self.session_id,
            "harness": "agy",
            "delivery_tier": "push",
        }
        if self.parent_pid > 1:
            payload["session_pid"] = self.parent_pid
        if not self.endpoint_epoch:
            payload.update(status=self.initial_status, cwd=self.cwd)
            if self.workspace_paths:
                payload["workspace_paths"] = list(self.workspace_paths)
            if self.model:
                payload["model"] = self.model
            if self.name:
                payload["name"] = self.name
        if self.session_token:
            payload["session_token"] = self.session_token
        return payload

    def _accept_subscription(self, request_id: str, response: Dict[str, Any]) -> bool:
        if response.get("id") != request_id or not isinstance(response.get("ok"), bool):
            raise ValueError("unexpected subscription response")
        if not response["ok"]:
            if response.get("code") in ("E_PRIVACY_FENCE", "E_SESSION_HELD"):
                self.stop("subscribe ownership changed")
                return False
            raise RuntimeError(f"subscribe rejected: {response.get('code')}")
        sess = response.get("session")
        if not isinstance(sess, dict) or sess.get("session_id") != self.session_id:
            raise ValueError("subscription session mismatch")
        epoch = sess.get("endpoint_epoch") or response.get("endpoint_epoch")
        if not isinstance(epoch, str) or not epoch:
            raise ValueError("missing subscription epoch")
        self.endpoint_epoch = epoch
        tok = sess.get("session_token") or response.get("session_token")
        if tok:
            self.session_token = str(tok)
        self.privacy_fence = proto.merge_privacy_fences(self.privacy_fence, sess.get("privacy_fence"))
        self._subscribed = True
        return True

    def _run_subscribe_loop(self) -> None:
        backoff_idx = 0
        while not self._stop_event.is_set():
            sock: Optional[socket.socket] = None
            try:
                if not os.path.exists(self.socket_path):
                    intercom_client.ensure_broker_running(
                        socket_path=self.socket_path, timeout=2.0
                    )
                if self._stop_event.is_set():
                    break
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(5.0)
                try:
                    sock.connect(self.socket_path)
                except (FileNotFoundError, ConnectionRefusedError):
                    if self._stop_event.is_set():
                        break
                    if intercom_client.ensure_broker_running(
                        socket_path=self.socket_path, timeout=2.0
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
                with self._sock_lock:
                    if self._stop_event.is_set():
                        sock.close()
                        break
                    self._active_sock = sock

                request = self._subscribe_payload()
                sock.sendall(proto.encode_ndjson(request))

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
                if not self._accept_subscription(request["id"], resp):
                    break
                backoff_idx = 0
                sock.settimeout(_SUB_RECV_TIMEOUT_S)

                # Process any buffered frames plus subsequent push frames.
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
                        self._dispatch_frame(frame)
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
                    self._log(f"broker connection lost: {exc}")
            finally:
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

    def _dispatch_frame(self, frame: Dict[str, Any]) -> None:
        ev = frame.get("event")
        if ev == "replaced":
            self._replaced = True
            self._unregister_on_exit = False
            self._stop_event.set()
            self._close_active_socket()
            return
        if ev == "deliver":
            msg = frame.get("message")
            if isinstance(msg, dict) and msg.get("message_id") and not msg.get("no_wake"):
                self._pending_drain.set()
        elif ev == "peer_idle_notice" and frame.get("message_id"):
            self._pending_drain.set()

    def _unregister_best_effort(self) -> None:
        if not self._subscribed or not self._unregister_on_exit or self._replaced:
            return
        try:
            self._rpc_client(timeout=2.0, auto_start=False).unregister(
                self.session_id,
                endpoint_epoch=self.endpoint_epoch,
                session_token=self.session_token,
            )
        except Exception:
            pass

    def run(self) -> int:
        if self.parent_pid > 1 and not _is_parent_alive(self.parent_pid):
            return 0
        if not self._ls_address:
            self._log("ANTIGRAVITY_LS_ADDRESS is unset; idle-state checks disabled")

        watchdog = threading.Thread(
            target=self._watchdog_loop, name="agy-watchdog", daemon=True
        )
        watchdog.start()

        try:
            self._run_subscribe_loop()
        finally:
            self._stop_event.set()
            self._close_active_socket()
            self._unregister_best_effort()
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agy_wake_relay",
        description="Session-owned push wake relay for Antigravity (agy).",
    )
    parser.add_argument("--session-id", required=True, help="Antigravity conversation ID.")
    parser.add_argument("--cwd", required=True, help="Session working directory.")
    parser.add_argument("--parent-pid", type=int, default=0, help="Owning agy process PID to monitor.")
    parser.add_argument("--model", help="Active model identifier.")
    parser.add_argument("--name", help="Human-readable session name.")
    parser.add_argument(
        "--initial-status",
        choices=("idle", "busy"),
        default="idle",
        help="Initial presence status on subscribe (default: idle).",
    )
    parser.add_argument(
        "--workspace",
        dest="workspaces",
        action="extend",
        nargs="+",
        default=[],
        help="Additional workspace paths for privacy-fence classification.",
    )
    parser.add_argument(
        "--socket",
        default=proto.NATIVE_SOCKET_PATH,
        help="Path to native broker UDS socket (default: %(default)s)",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    relays_dir = os.path.join(
        os.path.dirname(os.path.abspath(args.socket)), "relays"
    )
    pid_path = os.path.join(relays_dir, f"agy-{_safe_conv_id(args.session_id)}.pid")
    lock = SingleInstanceLock(pid_path)
    if not lock.acquire():
        # Another relay instance is already running for this conversation.
        return 0

    relay = AgyWakeRelay(
        session_id=args.session_id,
        cwd=args.cwd,
        parent_pid=args.parent_pid,
        model=args.model,
        name=args.name,
        workspace_paths=args.workspaces,
        socket_path=args.socket,
        initial_status=args.initial_status,
    )

    def _handle_signal(_signum: int, _frame: Any) -> None:
        # Signal-safe: ONLY set _stop_event (no lock acquisition, no stderr writes).
        relay._stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        return relay.run()
    finally:
        lock.release()


if __name__ == "__main__":
    sys.exit(main())
