#!/usr/bin/env python3
"""Synchronous Unix socket client shared by the CLI, harness hooks and MCP server."""
from __future__ import annotations

import errno
import fcntl
import os
import socket
import sys
import time
from typing import TYPE_CHECKING, Any, Dict, Optional, Sequence

if __package__:
    from . import protocol as proto
else:
    import protocol as proto

if TYPE_CHECKING:
    import threading

_CANCEL_POLL_SECONDS = 0.15


class BrokerUnavailableError(RuntimeError):
    pass


class IntercomClientError(RuntimeError):
    def __init__(
        self, code: str, message: str, payload: Optional[Dict[str, Any]] = None
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.payload = payload or {}


def probe_broker(
    socket_path: str = proto.NATIVE_SOCKET_PATH, timeout: float = 0.4
) -> Optional[Dict[str, Any]]:
    socket_path = os.path.abspath(os.path.expanduser(socket_path))
    if not os.path.exists(socket_path):
        return None
    try:
        resp = IntercomClient(socket_path, timeout=timeout, auto_start=False).health()
    except (OSError, BrokerUnavailableError, IntercomClientError):
        return None
    return resp if resp.get("protocol") == proto.PROTOCOL_NAME else None


def _check_cancelled(cancel_event: Optional[threading.Event]) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise IntercomClientError("E_CANCELLED", "Request cancelled by caller")


def _remaining(deadline: float, cancel_event: Optional[threading.Event]) -> float:
    _check_cancelled(cancel_event)
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise BrokerUnavailableError("Intercom request timed out")
    return remaining


def _send_frame(
    sock: socket.socket, frame: bytes, deadline: float, cancel_event: Optional[threading.Event]
) -> None:
    if cancel_event is None:
        sock.settimeout(_remaining(deadline, None))
        sock.sendall(frame)
        return
    pending = memoryview(frame)
    while pending:
        sock.settimeout(min(_CANCEL_POLL_SECONDS, _remaining(deadline, cancel_event)))
        try:
            sent = sock.send(pending)
        except socket.timeout:
            continue
        if not sent:
            raise BrokerUnavailableError("Broker closed connection during request")
        pending = pending[sent:]


def ensure_broker_running(
    socket_path: str = proto.NATIVE_SOCKET_PATH,
    timeout: float = 3.0,
    cancel_event: Optional[threading.Event] = None,
) -> bool:
    """Start a detached broker if needed and wait for a successful health probe."""
    deadline = time.monotonic() + timeout
    _check_cancelled(cancel_event)
    if timeout <= 0:
        return False
    if probe_broker(socket_path, timeout=min(timeout, 0.35)) is not None:
        return True

    _check_cancelled(cancel_event)
    if time.monotonic() >= deadline:
        return False
    socket_path = os.path.abspath(os.path.expanduser(socket_path))
    state_dir = os.path.dirname(socket_path)
    proto.ensure_private_dir(state_dir)
    spawn_lock = os.path.join(state_dir, "broker.spawn.lock")
    fd = os.open(spawn_lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        # The kernel releases this lock if a starting client dies.
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            acquired = False
        else:
            acquired = True

        if acquired:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if probe_broker(socket_path, timeout=min(remaining, 0.25)) is not None:
                return True
            _check_cancelled(cancel_event)
            if time.monotonic() >= deadline:
                return False
            broker_script = os.path.join(os.path.dirname(os.path.realpath(__file__)), "broker.py")
            import subprocess

            log_path = os.path.join(state_dir, "broker.log")
            log_fd = os.open(log_path, os.O_APPEND | os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
            with os.fdopen(log_fd, "ab") as log:
                env = proto.build_clean_subprocess_env(extra={"LLM_INTERCOM_SOCKET": socket_path})
                subprocess.Popen(
                    [sys.executable, "-B", broker_script],
                    stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                    close_fds=True, start_new_session=True, env=env,
                )

        while True:
            _check_cancelled(cancel_event)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if probe_broker(socket_path, timeout=min(remaining, 0.25)) is not None:
                return True
            delay = min(0.05, max(0, deadline - time.monotonic()))
            if cancel_event is None:
                time.sleep(delay)
            else:
                cancel_event.wait(delay)
    finally:
        os.close(fd)


class IntercomClient:
    """Synchronous RPC client for the local LLM Intercom broker."""

    def __init__(
        self,
        socket_path: str = proto.NATIVE_SOCKET_PATH,
        timeout: float = 5.0,
        auto_start: bool = True,
        via_mcp: bool = False,
        via_cli: bool = False,
    ) -> None:
        self.socket_path = os.path.abspath(os.path.expanduser(socket_path))
        self.timeout = timeout
        self.auto_start = auto_start and os.environ.get("LLM_INTERCOM_NO_AUTO_START", "").strip().lower() not in (
            "1", "true", "yes"
        )
        self.via_mcp = via_mcp
        self.via_cli = via_cli

    def call(
        self,
        op: str,
        payload: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
        cancel_event: Optional[threading.Event] = None,
    ) -> Dict[str, Any]:
        eff_timeout = self.timeout if timeout is None else timeout
        deadline = time.monotonic() + eff_timeout
        _check_cancelled(cancel_event)
        req_id = proto.new_id("r_")
        body = dict(payload or {}, id=req_id, op=op)
        if self.via_mcp:
            body["via_mcp"] = True
        if self.via_cli:
            body["via_cli"] = True
            try:
                body["shell_cwd"] = os.getcwd()
            except OSError:
                pass
        try:
            frame = proto.encode_ndjson(body)
        except proto.FrameTooLargeError as exc:
            raise IntercomClientError("E_FRAME_TOO_LARGE", str(exc)) from exc
        except (ValueError, TypeError, RecursionError) as exc:
            raise IntercomClientError("E_INVALID_REQUEST", "Cannot encode request") from exc

        auto_start = self.auto_start
        while True:
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                    remaining = _remaining(deadline, cancel_event)
                    sock.settimeout(min(_CANCEL_POLL_SECONDS, remaining) if cancel_event else remaining)
                    try:
                        sock.connect(self.socket_path)
                    except OSError as exc:
                        # A full Unix listen backlog is transient. Only retry before writing.
                        if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK) or (
                            cancel_event is not None and isinstance(exc, socket.timeout)
                        ):
                            pause = min(0.025, _remaining(deadline, cancel_event))
                            if cancel_event is None:
                                time.sleep(pause)
                            else:
                                cancel_event.wait(pause)
                            continue
                        if not auto_start or exc.errno not in (errno.ENOENT, errno.ECONNREFUSED):
                            raise
                        auto_start = False
                        if ensure_broker_running(
                            self.socket_path,
                            timeout=min(3.0, _remaining(deadline, cancel_event)),
                            cancel_event=cancel_event,
                        ):
                            continue
                        raise

                    _send_frame(sock, frame, deadline, cancel_event)
                    buf = bytearray()
                    while True:
                        remaining = _remaining(deadline, cancel_event)
                        sock.settimeout(min(_CANCEL_POLL_SECONDS, remaining) if cancel_event else remaining)
                        try:
                            chunk = sock.recv(65536)
                        except socket.timeout:
                            if cancel_event is None:
                                raise
                            continue
                        if not chunk:
                            raise BrokerUnavailableError("Broker closed connection before responding")
                        end = chunk.find(b"\n")
                        buf.extend(chunk if end < 0 else chunk[:end])
                        if len(buf) + 1 > proto.MAX_FRAME_BYTES:
                            raise BrokerUnavailableError("Broker response exceeded frame limit")
                        if end >= 0:
                            break
            except OSError as exc:
                raise BrokerUnavailableError(f"Intercom socket error: {exc}") from exc
            break

        try:
            resp = proto.decode_ndjson(bytes(buf))
        except (ValueError, RecursionError) as exc:
            raise BrokerUnavailableError("Invalid broker response") from exc
        if not isinstance(resp.get("ok"), bool):
            raise BrokerUnavailableError("Invalid broker response status")
        if resp.get("id") != req_id and (resp.get("ok") or resp.get("id") is not None):
            raise BrokerUnavailableError("Broker response ID mismatch")
        if not resp.get("ok"):
            raise IntercomClientError(
                str(resp.get("code") or "E_BROKER_ERROR"),
                str(resp.get("error") or "Unknown broker error"),
                resp,
            )
        return resp

    # High-level convenience methods
    def health(self) -> Dict[str, Any]:
        return self.call("health")

    def register(self, **kwargs: Any) -> Dict[str, Any]:
        sid = os.environ.get("LLM_INTERCOM_SESSION_ID")
        if sid and sid == kwargs.get("session_id") and not self.via_mcp:
            token = os.environ.get("LLM_INTERCOM_SESSION_TOKEN")
            if token:
                kwargs.setdefault("session_token", token)
        return self.call("register", kwargs)

    def unregister(
        self,
        session_id: str,
        endpoint_epoch: Optional[str] = None,
        session_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"session_id": session_id}
        if endpoint_epoch:
            payload["endpoint_epoch"] = endpoint_epoch
        if session_token:
            payload["session_token"] = session_token
        return self.call("unregister", payload)

    def presence(self, session_id: str, **kwargs: Any) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"session_id": session_id}
        payload.update(kwargs)
        return self.call("presence", payload)

    def human_turn(
        self, session_id: str, session_token: Optional[str] = None
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"session_id": session_id}
        if session_token:
            payload["session_token"] = session_token
        return self.call("human_turn", payload)

    def list_peers(self, **kwargs: Any) -> Dict[str, Any]:
        return self.call("list_peers", kwargs)

    def find_peer(
        self,
        query: str,
        session_id: Optional[str] = None,
        session_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"query": query, "session_id": session_id}
        if session_token:
            payload["session_token"] = session_token
        return self.call("find_peer", payload)

    def send(
        self,
        from_session: str,
        to: str,
        message: str,
        summary: Optional[str] = None,
        priority: str = "next",
        notify_when_idle: bool = False,
        no_wake: bool = False,
        reply_to: Optional[str] = None,
        supersedes: Optional[str] = None,
        message_id: Optional[str] = None,
        hop_chain: Optional[Sequence[str]] = None,
        **extra: Any,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "from_session": from_session,
            "to": to,
            "message": message,
            "priority": priority,
            "notify_when_idle": bool(notify_when_idle),
            "no_wake": bool(no_wake),
        }
        if summary is not None:
            payload["summary"] = summary
        if reply_to is not None:
            payload["reply_to"] = reply_to
        if supersedes is not None:
            payload["supersedes"] = supersedes
        if message_id is not None:
            payload["message_id"] = message_id
        if hop_chain is not None:
            payload["hop_chain"] = list(hop_chain)
        payload.update(extra)
        return self.call("send", payload)

    def ask(
        self,
        from_session: str,
        to: str,
        message: str,
        timeout_ms: int = proto.DEFAULT_ASK_TIMEOUT_MS,
        priority: str = "next",
        summary: Optional[str] = None,
        cancel_event: Optional[threading.Event] = None,
        **extra: Any,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "from_session": from_session,
            "to": to,
            "message": message,
            "timeout_ms": int(timeout_ms),
            "priority": priority,
        }
        if summary is not None:
            payload["summary"] = summary
        payload.update(extra)
        return self.call(
            "ask",
            payload,
            timeout=(timeout_ms / 1000.0) + 5.0,
            cancel_event=cancel_event,
        )

    def reply(
        self,
        from_session: str,
        message: str,
        reply_to: Optional[str] = None,
        to: Optional[str] = None,
        summary: Optional[str] = None,
        priority: str = "next",
        session_token: Optional[str] = None,
        message_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "from_session": from_session,
            "message": message,
            "priority": priority,
        }
        if reply_to:
            payload["reply_to"] = reply_to
        if to:
            payload["to"] = to
        if summary:
            payload["summary"] = summary
        if session_token:
            payload["session_token"] = session_token
        if message_id is not None:
            payload["message_id"] = message_id
        return self.call("reply", payload)

    def claim_inbox(
        self,
        session_id: str,
        priorities: Sequence[str] = ("now", "next", "later"),
        claimer: str = "hook",
        max_count: int = 10,
        format_mode: str = "busy",
        message_ids: Optional[Sequence[str]] = None,
        timeout: Optional[float] = None,
        session_token: Optional[str] = None,
        wake_only: bool = False,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "session_id": session_id,
            "priorities": list(priorities),
            "claimer": claimer,
            "max_count": max_count,
            "format_mode": format_mode,
        }
        if wake_only:
            payload["wake_only"] = True
        if message_ids is not None:
            payload["message_ids"] = list(message_ids)
        if session_token:
            payload["session_token"] = session_token
        return self.call("claim_inbox", payload, timeout=timeout)

    def rollback_claim(
        self,
        session_id: str,
        message_ids: Sequence[str],
        expected_claimer: Optional[str] = None,
        detail: Optional[str] = None,
        timeout: Optional[float] = None,
        session_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "session_id": session_id,
            "message_ids": list(message_ids),
        }
        if expected_claimer:
            payload["expected_claimer"] = expected_claimer
        if detail:
            payload["detail"] = detail
        if session_token:
            payload["session_token"] = session_token
        return self.call("rollback_claim", payload, timeout=timeout)

    def peek_inbox(
        self,
        session_id: str,
        include_held: bool = False,
        session_token: Optional[str] = None,
        priorities: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "session_id": session_id,
            "include_held": include_held,
        }
        if session_token:
            payload["session_token"] = session_token
        if priorities is not None:
            payload["priorities"] = list(priorities)
        return self.call("peek_inbox", payload)

    def receipt(
        self,
        session_id: str,
        message_id: str,
        status: str,
        detail: Optional[str] = None,
        session_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "session_id": session_id,
            "message_id": message_id,
            "status": status,
        }
        if detail:
            payload["detail"] = detail
        if session_token:
            payload["session_token"] = session_token
        return self.call("receipt", payload)

    def cancel(
        self,
        from_session: str,
        message_id: str,
        session_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "from_session": from_session,
            "message_id": message_id,
        }
        if session_token:
            payload["session_token"] = session_token
        return self.call("cancel", payload)

    def doctor(self) -> Dict[str, Any]:
        return self.call("doctor")
