#!/usr/bin/env python3
"""Local LLM Intercom broker for Claude Code, Codex and Antigravity.

Uses a Unix domain socket with kernel peer credentials and a SQLite WAL mailbox.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import errno
import fcntl
import json
import os
import shutil
import signal
import sqlite3
import stat
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

if __package__:
    from . import client as intercom_client, protocol as proto, store as intercom_store
    from .store import IntercomError, IntercomStore
else:
    sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))
    import client as intercom_client
    import protocol as proto
    import store as intercom_store
    from store import IntercomError, IntercomStore


REAPER_INTERVAL_S = 15.0
MAX_QUEUED_WRITE_BYTES = 8 * proto.MAX_FRAME_BYTES
CODEX_WAKE_TIMEOUT_S = 15.0
CODEX_WAKE_COOLDOWN_S = 3.0
SUBSCRIBER_PING_INTERVAL_MS = 30_000
SUBSCRIBER_FLUSH_PAGE_SIZE = 50
CLAIM_COMPACT_TEXT_THRESHOLD_BYTES = 256 * 1024
CLAIM_FRAME_HEADROOM_BYTES = 8192
AGENT_HARNESSES = frozenset({"claude", "codex", "agy"})

_UNSET = object()


def _log(level: str, msg: str) -> None:
    ts = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())
    sys.stderr.write(f"[{ts}] [{level}] [intercom-broker] {msg}\n")
    sys.stderr.flush()


@dataclass
class TokenBucket:
    burst: float
    rate_per_sec: float
    tokens: float = 0.0
    last_refill: float = field(default_factory=time.monotonic)

    def __post_init__(self) -> None:
        self.tokens = float(self.burst)

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self.last_refill
        if elapsed > 0:
            self.tokens = min(self.burst, self.tokens + elapsed * self.rate_per_sec)
            self.last_refill = now

    def can_consume(self, amount: float = 1.0) -> bool:
        self._refill()
        return self.tokens >= amount

    def consume(self, amount: float = 1.0) -> bool:
        self._refill()
        if self.tokens < amount:
            return False
        self.tokens -= amount
        return True


@dataclass
class NativeSubscriber:
    session_id: str
    writer: asyncio.StreamWriter
    peer_pid: int
    peer_uid: int
    scope_id: Optional[str]
    privacy_fence: Optional[str]
    endpoint_epoch: Optional[str] = None
    conn_peer_pid: int = 0
    last_activity_ms: int = field(default_factory=proto.now_ms)
    replaced: bool = False


@dataclass
class PendingAsk:
    ask_message_id: str
    from_session: str
    to_session: str
    created_at_ms: int
    expires_at_ms: int
    waiters: Dict[str, asyncio.Future] = field(default_factory=dict)
    delivered: Optional[asyncio.Future] = None

    def add_waiter(self, loop: asyncio.AbstractEventLoop) -> Tuple[str, asyncio.Future]:
        waiter_id = proto.new_id("aw_")
        fut: asyncio.Future = loop.create_future()
        fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
        self.waiters[waiter_id] = fut
        return (waiter_id, fut)

    def has_active_waiters(self) -> bool:
        return any(not f.done() for f in self.waiters.values())


class MonitoredStreamReaderProtocol(asyncio.StreamReaderProtocol):
    """StreamReaderProtocol that resolves a Future when the peer disconnects."""

    def __init__(
        self,
        stream_reader: asyncio.StreamReader,
        client_connected_cb: Callable[
            [asyncio.StreamReader, asyncio.StreamWriter, asyncio.Future], Any
        ],
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self.disconnected: asyncio.Future = loop.create_future()

        def _wrapped_cb(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> Any:
            return client_connected_cb(reader, writer, self.disconnected)

        super().__init__(stream_reader, _wrapped_cb, loop=loop)

    def eof_received(self) -> Optional[bool]:
        if not self.disconnected.done():
            self.disconnected.set_result(True)
        return super().eof_received()

    def connection_lost(self, exc: Optional[BaseException]) -> None:
        if not self.disconnected.done():
            self.disconnected.set_result(True)
        super().connection_lost(exc)


def _write_pid_file(path: str) -> None:
    fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, f"{os.getpid()}\n".encode("ascii"))
    finally:
        os.close(fd)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def _unlink_if_exists(path: str) -> None:
    try:
        if os.path.lexists(path):
            os.unlink(path)
    except OSError:
        pass


def _parse_codex_bin_env() -> Optional[str]:
    raw = os.environ.get("LLM_INTERCOM_CODEX_BIN", "codex").strip()
    if not raw or raw.lower() == "none":
        return None
    return shutil.which(os.path.expanduser(raw))


def _collect_ancestor_depths(leaf_pid: int, max_depth: int = 10) -> Dict[int, int]:
    """Return {pid: depth} walking leaf_pid's parent chain up to max_depth."""
    depths: Dict[int, int] = {}
    if not isinstance(leaf_pid, int) or leaf_pid <= 1:
        return depths
    cur = leaf_pid
    depths[cur] = 0
    for depth in range(1, max_depth + 1):
        parent = proto.get_process_parent_pid(cur)
        if not parent or parent <= 1 or parent == cur or parent in depths:
            break
        depths[parent] = depth
        cur = parent
    return depths


def _compact_claimed_message(m: Dict[str, Any]) -> Dict[str, Any]:
    """Compact claimed message summary omitting duplicated body already in formatted_block."""
    return {
        "message_id": m.get("message_id"),
        "from_session": m.get("from_session"),
        "from_harness": m.get("from_harness"),
        "from_name": m.get("from_name"),
        "priority": m.get("priority"),
        "summary": m.get("summary"),
        "expects_reply": m.get("expects_reply"),
        "reply_to": m.get("reply_to"),
        "late_reply_to": m.get("late_reply_to"),
        "attachments": m.get("attachments"),
        "hop_chain": m.get("hop_chain"),
        "created_at_ms": m.get("created_at_ms"),
        "state": m.get("state"),
    }


class IntercomBroker:
    def __init__(
        self,
        native_socket_path: str,
        db_path: str,
        codex_bin: Optional[str],
    ) -> None:
        self.native_socket_path = os.path.abspath(os.path.expanduser(native_socket_path))
        self.db_path = os.path.abspath(os.path.expanduser(db_path))
        self.codex_bin = codex_bin
        state_dir = os.path.dirname(self.native_socket_path)
        self.pid_path = os.path.join(state_dir, "broker.pid")
        self.lock_path = os.path.join(state_dir, "broker.lock")
        self._lock_fd: Optional[int] = None
        self.started_at_ms = proto.now_ms()
        self.owner_uid = os.getuid()

        self.store: Optional[IntercomStore] = None
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.native_server: Optional[asyncio.AbstractServer] = None
        self._bound_native = False
        self._shutting_down = False

        self.native_subscribers: Dict[str, NativeSubscriber] = {}
        self.pending_asks: Dict[str, PendingAsk] = {}
        self.pid_buckets: Dict[int, TokenBucket] = {}
        self._codex_waking_sessions: Set[str] = set()
        self._codex_last_wake_mono: Dict[str, float] = {}
        self._active_connections: Set[Tuple[asyncio.StreamReader, asyncio.StreamWriter]] = set()
        self._background_tasks: Set[asyncio.Task] = set()
        self._reaper_task: Optional[asyncio.Task] = None
        self._shutdown_event = asyncio.Event()
        self._asking: Set[asyncio.Task] = set()
        self._codex_pending: Set[str] = set()

    def _release_lock(self) -> None:
        fd = self._lock_fd
        self._lock_fd = None
        if fd is None:
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass

    async def _acquire_broker_lock(self) -> bool:
        """Hold non-blocking exclusive flock on broker.lock before touching broker.sock.

        Returns True when this process holds the lock, False if another healthy
        broker already owns it (caller should exit 0 cleanly).
        """
        fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            try:
                os.chmod(self.lock_path, 0o600)
            except OSError:
                pass

            deadline = time.monotonic() + 2.0
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                        raise
                    existing = await asyncio.to_thread(
                        intercom_client.probe_broker, self.native_socket_path, 0.3
                    )
                    if existing is not None:
                        _log(
                            "INFO",
                            f"Another healthy LLM Intercom broker holds {self.lock_path} "
                            f"(pid={existing.get('pid')}); exiting cleanly.",
                        )
                        os.close(fd)
                        return False
                    if time.monotonic() >= deadline:
                        os.close(fd)
                        raise RuntimeError(
                            f"Lock {self.lock_path} held by another process but broker socket is not responding"
                        )
                    await asyncio.sleep(0.05)

            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            self._lock_fd = fd
            return True
        except Exception:
            if self._lock_fd is not fd:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> bool:
        """Initialize store and native listener. Returns False if another healthy broker already owns the socket."""
        proto.validate_privacy_config(freeze=True)
        os.umask(0o077)
        self.loop = asyncio.get_running_loop()

        proto.ensure_private_dir(os.path.dirname(self.native_socket_path))
        proto.ensure_private_dir(os.path.dirname(self.db_path))

        # Acquire exclusive broker.lock BEFORE probing, unlinking, or binding broker.sock
        acquired = await self._acquire_broker_lock()
        if not acquired:
            return False

        try:
            existing = await asyncio.to_thread(
                intercom_client.probe_broker, self.native_socket_path, 0.4
            )
            if existing is not None:
                _log(
                    "INFO",
                    f"Live LLM Intercom broker already healthy at {self.native_socket_path} "
                    f"(pid={existing.get('pid')}); exiting cleanly.",
                )
                self._release_lock()
                return False

            if os.path.lexists(self.native_socket_path) and not stat.S_ISSOCK(
                os.lstat(self.native_socket_path).st_mode
            ):
                raise RuntimeError("Refusing to replace a non-socket broker path")
            self.store = IntercomStore(db_path=self.db_path)
            self.store.refresh_privacy_fences()
            self.store.recover_deliveries()
            # No transport from the previous broker can still own a subscription or reply.
            self.store.conn.execute(
                """UPDATE sessions SET connected=0,
                   delivery_tier=CASE WHEN delivery_tier='push' THEN 'hook' ELSE delivery_tier END
                   WHERE connected=1"""
            )
            self.store.conn.execute(
                """UPDATE messages SET claimed_by=NULL, claimed_at_ms=NULL
                   WHERE state IN ('queued','socket_delivered') AND claimed_by='ask-rpc'"""
            )

            _unlink_if_exists(self.native_socket_path)
            self.native_server = await self.loop.create_unix_server(
                lambda: MonitoredStreamReaderProtocol(
                    asyncio.StreamReader(
                        limit=proto.MAX_FRAME_BYTES + 1024, loop=self.loop
                    ),
                    self._handle_native_connection,
                    self.loop,
                ),
                path=self.native_socket_path,
            )
            os.chmod(self.native_socket_path, 0o600)
            self._bound_native = True
            _write_pid_file(self.pid_path)
            _log(
                "INFO",
                f"Native listener bound at {self.native_socket_path} (pid={os.getpid()})",
            )

            self._reaper_task = asyncio.create_task(self._reaper_loop())
            self._resume_codex_mail()
            return True
        except Exception:
            if self.store is not None:
                self.store.close()
                self.store = None
            self._release_lock()
            raise

    async def run_forever(self) -> None:
        await self._shutdown_event.wait()

    def request_shutdown(self, reason: str = "signal") -> None:
        if not self._shutting_down:
            _log("INFO", f"Shutdown requested ({reason})")
            self._shutting_down = True
            self._shutdown_event.set()

    async def shutdown(self) -> None:
        self._shutting_down = True
        self._shutdown_event.set()

        # 1. Stop accepting new connections first
        server = self.native_server
        if server is not None:
            server.close()

        # Wake any blocked ask waiters before tearing down client writers
        for ask_id in list(self.pending_asks.keys()):
            self._fail_pending_ask(ask_id, "E_BROKER_SHUTDOWN", "Broker shutting down")

        if self._asking:
            await asyncio.wait(list(self._asking), timeout=0.75)

        # Close all writers before waiting for the listener to finish.
        for _reader, writer in list(self._active_connections):
            try:
                writer.close()
            except Exception:
                pass
        for sub in list(self.native_subscribers.values()):
            try:
                sub.writer.close()
            except Exception:
                pass
        if server is not None and hasattr(server, "close_clients"):
            try:
                server.close_clients()
            except Exception:
                pass

        # 3. Cancel and gather all background tasks (reaper, wake tasks)
        tasks_to_await: List[asyncio.Task] = []
        if self._reaper_task is not None and not self._reaper_task.done():
            self._reaper_task.cancel()
            tasks_to_await.append(self._reaper_task)
        for task in list(self._background_tasks):
            if not task.done():
                task.cancel()
            tasks_to_await.append(task)
        if tasks_to_await:
            await asyncio.gather(*tasks_to_await, return_exceptions=True)

        # 4. Wait for server close with bounded timeout; abort lingering clients on timeout
        if server is not None:
            try:
                await asyncio.wait_for(server.wait_closed(), timeout=2.0)
            except asyncio.TimeoutError:
                if hasattr(server, "abort_clients"):
                    try:
                        server.abort_clients()
                    except Exception:
                        pass
                for _reader, writer in list(self._active_connections):
                    try:
                        if writer.transport is not None:
                            writer.transport.abort()
                    except Exception:
                        pass
                try:
                    await asyncio.wait_for(server.wait_closed(), timeout=0.5)
                except Exception:
                    pass
            except Exception:
                pass
            self.native_server = None

        # 5. Unlink owned socket & PID file, close SQLite store, release broker.lock last
        if self._bound_native:
            _unlink_if_exists(self.native_socket_path)
            self._bound_native = False
            try:
                if os.path.exists(self.pid_path):
                    raw = open(self.pid_path, "r", encoding="utf-8").read().strip()
                    if raw == str(os.getpid()):
                        os.unlink(self.pid_path)
            except OSError:
                pass

        if self.store is not None:
            self.store.close()
            self.store = None
        self._release_lock()
        _log("INFO", "Broker stopped cleanly")

    async def _reaper_loop(self) -> None:
        while not self._shutting_down:
            try:
                await asyncio.sleep(REAPER_INTERVAL_S)
            except asyncio.CancelledError:
                return
            if self._shutting_down or self.store is None:
                return
            try:
                res = self.store.reap_stale()
                for reaped_sess in res.get("reaped_session_records") or []:
                    rsid = reaped_sess["session_id"]
                    stale = self.native_subscribers.pop(rsid, None)
                    if stale:
                        self._retire_subscriber(stale)
                    self._fail_pending_asks_for_target(
                        rsid, f"Target session {rsid} was reaped"
                    )
                    self._broadcast_session_event(
                        "session_left", reaped_sess, exclude_session_id=rsid
                    )
                if (
                    res["reaped_sessions"]
                    or res["expired_messages"]
                    or res["expired_asks"]
                ):
                    _log(
                        "INFO",
                        f"Reaped sessions={res['reaped_sessions']} "
                        f"expired_msgs={res['expired_messages']} "
                        f"expired_asks={res['expired_asks']}",
                    )
            except Exception as exc:
                _log("ERROR", f"Reaper error: {exc}")

            # Prune rate-limit buckets for dead PIDs
            for pid in list(self.pid_buckets.keys()):
                if not proto.is_pid_alive(pid):
                    self.pid_buckets.pop(pid, None)

            # Prune stale Codex wake cooldown timestamps
            now_mono = time.monotonic()
            for sid, ts_mono in list(self._codex_last_wake_mono.items()):
                if sid not in self._codex_waking_sessions and (now_mono - ts_mono) > 60.0:
                    self._codex_last_wake_mono.pop(sid, None)

            # Clean up expired or orphaned pending asks
            now = proto.now_ms()
            for ask_id, pa in list(self.pending_asks.items()):
                if not pa.has_active_waiters():
                    self.pending_asks.pop(ask_id, None)
                    continue
                if now >= pa.expires_at_ms:
                    self._fail_pending_ask(
                        ask_id, "E_ASK_TIMEOUT", "Ask timed out waiting for reply"
                    )
                    continue
                target = self.store.get_session(pa.to_session)
                if target is None or target["status"] == "disconnected":
                    self._fail_pending_ask(
                        ask_id,
                        "E_TARGET_DISCONNECTED",
                        f"Target session {pa.to_session} disconnected before replying",
                    )

            # Lightweight keepalive ping for long-idle native subscribers
            for sid, sub in list(self.native_subscribers.items()):
                if now - sub.last_activity_ms >= SUBSCRIBER_PING_INTERVAL_MS:
                    if self._write_native(sub.writer, {"event": "ping", "ts": now}):
                        sub.last_activity_ms = now

    # ------------------------------------------------------------------
    # Peer Credentials, Ownership, PID Validation, Projection Helpers
    # ------------------------------------------------------------------

    def _check_peer_cred(
        self, writer: asyncio.StreamWriter
    ) -> Optional[Tuple[int, int]]:
        sock = writer.get_extra_info("socket")
        if sock is None:
            return None
        try:
            peer_uid, peer_pid = proto.get_peer_cred(sock)
        except Exception as exc:
            _log("WARN", f"Rejecting connection: cannot read peer credentials ({exc})")
            return None
        if peer_uid != self.owner_uid:
            _log(
                "WARN",
                f"Rejecting connection from uid={peer_uid} (expected {self.owner_uid})",
            )
            return None
        return (peer_uid, peer_pid)

    def _get_pid_bucket(self, peer_pid: int) -> TokenBucket:
        bucket = self.pid_buckets.get(peer_pid)
        if bucket is None:
            bucket = TokenBucket(
                proto.RATE_LIMIT_BURST * 2, proto.RATE_LIMIT_PER_SEC
            )
            self.pid_buckets[peer_pid] = bucket
        return bucket

    @staticmethod
    def _public_session(sess: Dict[str, Any]) -> Dict[str, Any]:
        """Return a session dict with private session_token stripped."""
        if "session_token" not in sess:
            return sess
        clean = dict(sess)
        clean.pop("session_token", None)
        return clean

    @staticmethod
    def _sender_native_summary(msg: Dict[str, Any]) -> Dict[str, Any]:
        """Build sender display metadata exclusively from persisted immutable message columns."""
        from_sid = str(msg.get("from_session") or "")
        return {
            "session_id": from_sid,
            "ref": proto.session_ref(from_sid) if from_sid else "",
            "harness": msg.get("from_harness") or "other",
            "name": msg.get("from_name") or from_sid[:12],
            "permission_mode": msg.get("from_mode") or "unknown",
        }

    async def _authorize_session_access(
        self,
        session_id: str,
        peer_uid: int,
        peer_pid: int,
        session_token: Optional[str] = None,
        active_sub_sid: Optional[str] = None,
    ) -> None:
        """Verify caller ownership for privacy-fenced sessions (live or disconnected)."""
        assert self.store is not None
        sess = self.store.get_session(session_id)
        if sess is None or not sess.get("privacy_fence"):
            return
        sub = self.native_subscribers.get(session_id)
        if active_sub_sid == session_id and sub and sub.conn_peer_pid == peer_pid and not sub.replaced:
            return
        if session_token and isinstance(session_token, str):
            if self.store.verify_session_token(session_id, session_token):
                return
        sess_pid = int(sess["pid"])
        if peer_pid == sess_pid:
            return
        if await asyncio.to_thread(proto.is_ancestor_pid, sess_pid, peer_pid):
            current = self.store.get_session(session_id)
            if current and current["pid"] == sess_pid and current["endpoint_epoch"] == sess["endpoint_epoch"]:
                return
        raise IntercomError(
            "E_PRIVACY_FENCE",
            "Privacy-fenced session requires ownership proof (session_token or owning process).",
        )

    async def _require_owner_only(
        self,
        req: Dict[str, Any],
        session_id: str,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> None:
        """Restrict message approvals and inbound policy changes to the owner."""
        assert self.store is not None
        if req.get("via_mcp"):
            raise IntercomError(
                "E_OWNER_ONLY",
                "This operation is owner-only and cannot be invoked via MCP.",
            )

        anc_depths = await asyncio.to_thread(_collect_ancestor_depths, peer_pid)
        agent_pids = {
            int(r["pid"]) for r in self.store.conn.execute(
                f"SELECT pid,harness FROM sessions WHERE pid IN ({','.join('?' for _ in anc_depths)})",
                tuple(anc_depths),
            ) if r["harness"] in AGENT_HARNESSES
        }
        if not (agent_pids & anc_depths.keys()):
            return

        if req.get("owner_origin") == "composer":
            target_sess = self.store.get_session(session_id)
            sub = self.native_subscribers.get(session_id)
            if (
                target_sess is not None
                and target_sess.get("harness") == "claude"
                and sub is not None
                and not sub.writer.is_closing()
                and (active_sub_sid == session_id or peer_pid == sub.conn_peer_pid)
            ):
                return

        raise IntercomError(
            "E_OWNER_ONLY",
            "This operation is owner-only; run from a direct terminal or Claude composer slash command.",
        )

    async def _validate_session_pid(
        self,
        requested_pid: Any,
        peer_uid: int,
        peer_pid: int,
        existing: Optional[Dict[str, Any]] = None,
        session_id: Optional[str] = None,
    ) -> int:
        if (
            isinstance(requested_pid, int)
            and not isinstance(requested_pid, bool)
            and requested_pid > 1
        ):
            if requested_pid == peer_pid:
                return peer_pid
            is_anc = await asyncio.to_thread(
                proto.is_ancestor_pid, requested_pid, peer_pid
            )
            if is_anc:
                return requested_pid
            # Reparented relay support (e.g. detached agy_wake_relay.py):
            # accept requested_pid when this session was already registered under
            # that exact PID by a direct child hook proving ancestry, no other
            # live subscriber currently holds the session, and the PID is alive
            # and owned by the same UID.
            if (
                existing is not None
                and int(existing.get("pid") or 0) == requested_pid
                and int(existing.get("peer_uid", -1)) == peer_uid
            ):
                sid = session_id or existing.get("session_id")
                held_by_other = False
                if sid:
                    cur_sub = self.native_subscribers.get(sid)
                    if (
                        cur_sub is not None
                        and not cur_sub.writer.is_closing()
                        and cur_sub.conn_peer_pid != peer_pid
                    ):
                        held_by_other = True
                if not held_by_other and await asyncio.to_thread(
                    proto.is_pid_owned_by_uid, requested_pid, peer_uid
                ):
                    return requested_pid
        return peer_pid

    def _write_native_bytes(
        self, writer: asyncio.StreamWriter, payload: bytes
    ) -> bool:
        if writer.is_closing():
            return False
        transport = writer.transport
        if transport is not None and transport.get_write_buffer_size() > MAX_QUEUED_WRITE_BYTES:
            _log("WARN", "Closing slow native subscriber exceeding write buffer cap")
            transport.abort()
            return False
        try:
            writer.write(payload)
            return True
        except Exception:
            return False

    def _write_native(self, writer: asyncio.StreamWriter, obj: Dict[str, Any]) -> bool:
        try:
            payload = proto.encode_ndjson(obj)
        except Exception as exc:
            _log("WARN", f"Failed to encode native frame: {exc}")
            return False
        return self._write_native_bytes(writer, payload)

    # ------------------------------------------------------------------
    # Broadcasts, Idle Watches, Receipts, Control, Delivery
    # ------------------------------------------------------------------

    def _broadcast_session_event(
        self,
        event_type: str,
        sess: Dict[str, Any],
        exclude_session_id: Optional[str] = None,
    ) -> None:
        pub_sess = self._public_session(sess)
        src_scope = pub_sess.get("scope_id")
        src_fence = pub_sess.get("privacy_fence")
        sid = pub_sess["session_id"]

        native_frame = {"event": event_type, "session": pub_sess}
        for target_sid, sub in list(self.native_subscribers.items()):
            if target_sid == exclude_session_id or target_sid == sid:
                continue
            if sub.scope_id != src_scope:
                continue
            if not proto.can_communicate_fence(src_fence, sub.privacy_fence):
                continue
            self._write_native(sub.writer, native_frame)

    async def _fire_idle_watches(
        self, target_sess: Dict[str, Any], fired_watches: List[Dict[str, Any]]
    ) -> None:
        if not fired_watches or self.store is None:
            return
        target_id = target_sess["session_id"]
        target_name = target_sess.get("name")
        target_harness = target_sess["harness"]
        target_fence = target_sess.get("privacy_fence")
        target_scope = target_sess.get("scope_id")

        for watch in fired_watches:
            watcher_id = watch["watcher_session"]
            orig_msg_id = watch.get("orig_msg_id")
            watcher_sess = self.store.get_session(watcher_id)
            if watcher_sess is None:
                continue
            if watcher_sess.get("scope_id") != target_scope:
                continue
            if not proto.can_communicate_fence(
                target_fence, watcher_sess.get("privacy_fence")
            ):
                continue

            enq = watch["notice"]
            notice_msg = enq["message"]
            if enq["replayed"] or notice_msg["state"] != "queued":
                continue
            sub = self.native_subscribers.get(watcher_id)
            if (
                sub is not None
                and not sub.writer.is_closing()
                and sub.scope_id == target_scope
                and proto.can_communicate_fence(target_fence, sub.privacy_fence)
            ):
                ev: Dict[str, Any] = {
                    "event": "peer_idle_notice",
                    "target_session": target_id,
                    "target_name": target_name,
                    "target_harness": target_harness,
                    "orig_msg_id": orig_msg_id,
                }
                ev["message_id"] = notice_msg["message_id"]
                if self._write_native(sub.writer, ev):
                    sub.last_activity_ms = proto.now_ms()
                    continue

            await self._dispatch_message(notice_msg, enq["target"])

    def _notify_sender_status(
        self,
        msg: Dict[str, Any],
        status: str,
        detail: Optional[str] = None,
        receiver_session_id: Optional[str] = None,
    ) -> None:
        if self.store is None:
            return
        sender_id = msg["from_session"]
        msg_id = msg["message_id"]
        recv_id = receiver_session_id or msg["to_session"]

        sub = self.native_subscribers.get(sender_id)
        if sub is None or sub.writer.is_closing():
            return

        # Revalidate fence & scope before forwarding any receipt across a subscriber socket
        if not proto.can_communicate_fence(
            msg.get("sender_fence"), sub.privacy_fence
        ) or (msg.get("sender_scope") != sub.scope_id):
            return
        recv_sess = self.store.get_session(recv_id)
        if recv_sess is not None:
            if not proto.can_communicate_fence(
                recv_sess.get("privacy_fence"), sub.privacy_fence
            ) or (recv_sess.get("scope_id") != sub.scope_id):
                return

        self._write_native(
            sub.writer,
            {
                "event": "peer_message_status",
                "message_id": msg_id,
                "status": status,
                "detail": detail,
                "session_id": recv_id,
            },
        )

    def _emit_message_control(
        self,
        target_id: str,
        msg: Dict[str, Any],
        action: str,
        message_id: Optional[str] = None,
        superseded_by: Optional[str] = None,
        detail: Optional[str] = None,
        sender_fence: Any = _UNSET,
        sender_scope: Any = _UNSET,
    ) -> None:
        if self.store is None:
            return
        sub = self.native_subscribers.get(target_id)
        if sub is None or sub.writer.is_closing():
            return

        msg_fence = msg.get("sender_fence")
        msg_scope = msg.get("sender_scope")
        if not proto.can_communicate_fence(msg_fence, sub.privacy_fence) or (
            msg_scope != sub.scope_id
        ):
            return
        target_sess = self.store.get_session(target_id)
        if target_sess is not None:
            if not proto.can_communicate_fence(
                msg_fence, target_sess.get("privacy_fence")
            ) or (msg_scope != target_sess.get("scope_id")):
                return
        if sender_fence is not _UNSET and not proto.can_communicate_fence(
            sender_fence, sub.privacy_fence
        ):
            return
        if sender_scope is not _UNSET and sender_scope != sub.scope_id:
            return

        ev: Dict[str, Any] = {
            "event": "message_control",
            "action": action,
            "message_id": message_id or msg["message_id"],
        }
        if superseded_by:
            ev["superseded_by"] = superseded_by
        if detail:
            ev["detail"] = detail
        self._write_native(sub.writer, ev)

    async def _resolve_pending_ask(self, reply_msg: Dict[str, Any]) -> bool:
        reply_to = reply_msg.get("reply_to")
        if not reply_to or self.store is None:
            return False
        pa = self.pending_asks.pop(reply_to, None)
        if pa is None or not pa.has_active_waiters():
            return False

        # Keep the durable reply out of competing claims until a waiter drains it.
        mid = reply_msg["message_id"]
        self.store.conn.execute(
            "UPDATE messages SET claimed_by='ask-rpc', claimed_at_ms=? WHERE message_id=?",
            (proto.now_ms(), mid),
        )
        pa.delivered = asyncio.get_running_loop().create_future()
        for fut in pa.waiters.values():
            if not fut.done():
                fut.set_result(reply_msg)
        try:
            if await asyncio.wait_for(pa.delivered, timeout=5.5) and self.store:
                self.store.record_receipt(
                    reply_msg["to_session"], mid, "acknowledged", detail="ask-rpc-resolved"
                )
                return True
        except (asyncio.TimeoutError, IntercomError):
            pass
        finally:
            if self.store:
                self.store.conn.execute(
                    """UPDATE messages SET claimed_by=NULL, claimed_at_ms=NULL
                       WHERE message_id=? AND claimed_by='ask-rpc' AND state IN ('queued','socket_delivered')""",
                    (mid,),
                )
        return False

    def _detach_ask_waiter(
        self, ask_id: str, pa: PendingAsk, waiter_id: str, timed_out: bool = False
    ) -> None:
        """Detach one waiter; only cancel ask_edges when the LAST waiter leaves."""
        pa.waiters.pop(waiter_id, None)
        if self.pending_asks.get(ask_id) is pa and not pa.has_active_waiters():
            self.pending_asks.pop(ask_id, None)
            if self.store is not None:
                try:
                    if timed_out:
                        self.store.conn.execute(
                            "UPDATE ask_edges SET status='expired' WHERE message_id=? AND status='open'",
                            (ask_id,),
                        )
                    else:
                        self.store.cancel_ask(pa.from_session, ask_id)
                except Exception:
                    pass

    def _fail_pending_ask(self, ask_id: str, code: str, reason: str) -> None:
        pa = self.pending_asks.pop(ask_id, None)
        if pa is None:
            return
        if self.store is not None:
            try:
                if code == "E_ASK_TIMEOUT":
                    self.store.conn.execute(
                        "UPDATE ask_edges SET status='expired' WHERE message_id=? AND status='open'",
                        (ask_id,),
                    )
                else:
                    self.store.cancel_ask(pa.from_session, ask_id)
            except Exception:
                pass
        for fut in list(pa.waiters.values()):
            if not fut.done():
                fut.set_exception(
                    IntercomError(code, reason, extra={"ask_message_id": ask_id})
                )

    def _fail_pending_asks_for_target(self, target_id: str, reason: str) -> None:
        if self.store and not self._shutting_down:
            self.store.conn.execute(
                "UPDATE ask_edges SET status='cancelled' WHERE to_session=? AND status='open'",
                (target_id,),
            )
        for ask_id, pa in list(self.pending_asks.items()):
            if pa.to_session == target_id:
                self._fail_pending_ask(ask_id, "E_TARGET_DISCONNECTED", reason)

    async def _dispatch_message(
        self,
        msg: Dict[str, Any],
        target: Dict[str, Any],
    ) -> Tuple[str, str]:
        """Deliver an enqueued message via native push, Codex pointer-wake, or mailbox queue."""
        assert self.store is not None
        if msg.get("reply_to"):
            # A failed answer write can yield to cancellation or a session change.
            msg = self.store.get_message(msg["message_id"]) or msg
            target = self.store.get_session(msg["to_session"])
            if target is None or msg.get("claimed_at_ms") is not None or msg.get("cancel_requested"):
                return (msg["state"], msg["state"])
        if msg["state"] == "held":
            return ("held", "held")
        if msg["state"] != "queued":
            return (msg["state"], msg["state"])

        target_id = target["session_id"]
        target_fence = target.get("privacy_fence")
        target_scope = target.get("scope_id")

        # Revalidate persisted sender_fence/scope against target's current fence/scope
        if not proto.can_communicate_fence(
            msg.get("sender_fence"), target_fence
        ) or (msg.get("sender_scope") != target_scope):
            try:
                self.store.record_receipt(
                    target_id,
                    msg["message_id"],
                    "refused",
                    detail="privacy_fence changed before delivery",
                )
            except Exception:
                pass
            return ("refused", "refused")

        # 1. Active native push subscriber
        sub = self.native_subscribers.get(target_id)
        if (
            sub is not None
            and not sub.writer.is_closing()
            and sub.scope_id == msg.get("sender_scope")
            and proto.can_communicate_fence(msg.get("sender_fence"), sub.privacy_fence)
        ):
            pushed = self._write_native(
                sub.writer,
                {
                    "event": "deliver",
                    "message": msg,
                    "sender": self._sender_native_summary(msg),
                },
            )
            if pushed:
                sub.last_activity_ms = proto.now_ms()
                self.store.record_receipt(
                    target_id, msg["message_id"], "socket_delivered", detail="native-push"
                )
                return ("socket_delivered", "socket_delivered")

        # 2. Codex idle pointer-wake driver (never claims inbox, never puts message body in argv)
        if (
            self.codex_bin
            and target.get("harness") == "codex"
            and target.get("status") == "idle"
            and not msg.get("no_wake")
            and msg.get("state") == "queued"
        ):
            self._schedule_codex_wake(target_id)
            return ("daemon-wake", "queued")

        return ("queued", "queued")

    def _resume_codex_mail(self, sid: Optional[str] = None) -> None:
        if not self.codex_bin or not self.store or self._shutting_down:
            return
        sessions = self.store.conn.execute(
            """SELECT s.session_id, s.pid FROM sessions s
               WHERE s.harness='codex' AND s.status='idle' AND (? IS NULL OR s.session_id=?)
                 AND EXISTS (SELECT 1 FROM messages m WHERE m.to_session=s.session_id
                       AND m.state='queued' AND m.no_wake=0 AND m.cancel_requested=0
                       AND m.claimed_at_ms IS NULL AND m.wake_dispatched_at_ms IS NULL
                       AND m.sender_fence IS s.privacy_fence AND m.sender_scope IS s.scope_id
                       AND m.expires_at_ms>?)""", (sid, sid, proto.now_ms())
        )
        for session in sessions:
            if proto.is_pid_alive(session["pid"]):
                self._schedule_codex_wake(session["session_id"])

    def _schedule_codex_wake(self, sid: str) -> None:
        if not self.codex_bin or self._shutting_down:
            return
        self._codex_pending.add(sid)
        if sid in self._codex_waking_sessions:
            return
        self._codex_waking_sessions.add(sid)
        task = asyncio.create_task(self._drain_codex_wakes(sid))
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _drain_codex_wakes(self, sid: str) -> None:
        retry = False
        try:
            while sid in self._codex_pending and not self._shutting_down:
                last = self._codex_last_wake_mono.get(sid)
                if last is not None:
                    await asyncio.sleep(max(0, last + CODEX_WAKE_COOLDOWN_S - time.monotonic()))
                self._codex_pending.discard(sid)
                if self.store is None or self._shutting_down:
                    return
                target = self.store.get_session(sid)
                if (not target or target["harness"] != "codex" or target["status"] != "idle"
                        or not proto.is_pid_alive(target["pid"])):
                    return
                mail = self.store.peek_inbox(sid, queued_only=True, wake_only=True, undispatched_only=True)
                if not mail:
                    return
                before = self.store.conn.execute("SELECT COALESCE(MAX(id), 0) FROM receipts").fetchone()[0]
                ok = await self._run_codex_wake(target, len(mail), mail[0]["priority"])
                self._codex_last_wake_mono[sid] = time.monotonic()
                if ok:
                    # A single wake can claim less than a page when bodies are large.
                    self.store.conn.execute(
                        """UPDATE messages SET wake_dispatched_at_ms=?
                           WHERE state='queued' AND message_id=?
                             AND EXISTS (SELECT 1 FROM sessions WHERE session_id=? AND endpoint_epoch=?)
                             AND NOT EXISTS (SELECT 1 FROM receipts WHERE id>? AND session_id=? AND status='injected')""",
                        (proto.now_ms(), mail[0]["message_id"], sid, target["endpoint_epoch"], before, sid),
                    )
                if not ok and not retry:
                    self._codex_pending.add(sid)
                    retry = True
                else:
                    retry = False
        finally:
            self._codex_waking_sessions.discard(sid)
            self._codex_pending.discard(sid)

    async def _run_codex_wake(
        self,
        target: Dict[str, Any],
        count: int = 1,
        priority: str = "next",
    ) -> bool:
        """Send a compact pointer wake to idle Codex; Codex's hook claims full bodies over UDS."""
        assert self.codex_bin is not None
        target_id = target["session_id"]
        target_cwd = target["cwd"]
        wake_signal = proto.format_pointer_wake_signal(count=count, priority=priority)
        clean_env = proto.build_clean_subprocess_env()
        proc: Optional[asyncio.subprocess.Process] = None
        try:
            proc = await asyncio.create_subprocess_exec(
                self.codex_bin,
                "queue",
                "--thread",
                target_id,
                "--message",
                wake_signal,
                "--resume",
                "-C",
                target_cwd,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env=clean_env,
            )
            try:
                await asyncio.wait_for(proc.wait(), timeout=CODEX_WAKE_TIMEOUT_S)
            except asyncio.TimeoutError:
                if proc.returncode is None:
                    try:
                        proc.kill()
                        await proc.wait()
                    except Exception:
                        pass
                _log(
                    "WARN",
                    f"Codex pointer wake timed out after {CODEX_WAKE_TIMEOUT_S}s for thread={target_id}",
                )
                return False

            if proc.returncode == 0:
                _log(
                    "INFO",
                    f"Codex pointer wake succeeded for thread={target_id} (count={count}, priority={priority})",
                )
                return True
            else:
                _log(
                    "WARN",
                    f"Codex pointer wake failed (rc={proc.returncode}) for thread={target_id}",
                )
        except asyncio.CancelledError:
            if proc is not None and proc.returncode is None:
                try:
                    proc.kill()
                    await proc.wait()
                except Exception:
                    pass
            raise
        except Exception as exc:
            _log(
                "WARN",
                f"Codex pointer wake error for thread={target_id}: {exc}",
            )
        return False

    # ------------------------------------------------------------------
    # Native NDJSON Server
    # ------------------------------------------------------------------

    async def _handle_native_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        disconnected_fut: asyncio.Future,
    ) -> None:
        conn_pair = (reader, writer)
        self._active_connections.add(conn_pair)
        sub: Optional[NativeSubscriber] = None
        try:
            cred = self._check_peer_cred(writer)
            if cred is None:
                return
            peer_uid, peer_pid = cred
            conn_bucket = TokenBucket(proto.RATE_LIMIT_BURST, proto.RATE_LIMIT_PER_SEC)
            pid_bucket = self._get_pid_bucket(peer_pid)

            while not self._shutting_down:
                try:
                    line = await reader.readline()
                except ValueError:
                    self._write_native(
                        writer,
                        {
                            "id": None,
                            "ok": False,
                            "code": "E_FRAME_TOO_LARGE",
                            "error": f"Frame exceeds {proto.MAX_FRAME_BYTES} bytes",
                            "retryable": False,
                        },
                    )
                    return
                if not line.endswith(b"\n") or self._shutting_down or writer.is_closing():
                    return
                if sub and (sub.replaced or self.native_subscribers.get(sub.session_id) is not sub):
                    return
                if len(line) > proto.MAX_FRAME_BYTES:
                    self._write_native(
                        writer,
                        {
                            "id": None,
                            "ok": False,
                            "code": "E_FRAME_TOO_LARGE",
                            "error": f"Frame exceeds {proto.MAX_FRAME_BYTES} bytes",
                            "retryable": False,
                        },
                    )
                    return
                stripped = line.strip()
                if not stripped:
                    continue

                try:
                    req = proto.decode_ndjson(stripped)
                except Exception as exc:
                    self._write_native(
                        writer,
                        {
                            "id": None,
                            "ok": False,
                            "code": "E_INVALID_JSON",
                            "error": f"Invalid JSON frame: {exc}",
                            "retryable": False,
                        },
                    )
                    continue

                req_id = req.get("id")
                if not isinstance(req_id, (str, int, float, type(None))) or len(json.dumps(req_id).encode()) > 4096:
                    self._write_native(writer, {"id": None, "ok": False,
                        "code": "E_INVALID_REQUEST", "error": "Request id exceeds 4 KiB"})
                    continue
                if req.get("op") != "rollback_claim":
                    if not (conn_bucket.can_consume() and pid_bucket.can_consume()):
                        self._write_native(writer, {"id": req_id, "ok": False,
                            "code": "E_RATE_LIMITED", "error": "Rate limit exceeded", "retryable": True})
                        continue
                    conn_bucket.consume()
                    pid_bucket.consume()
                op = req.get("op")
                if not isinstance(op, str) or not op:
                    self._write_native(
                        writer,
                        {
                            "id": req_id,
                            "ok": False,
                            "code": "E_INVALID_REQUEST",
                            "error": "Missing 'op' field",
                            "retryable": False,
                        },
                    )
                    continue

                if sub is not None:
                    sub.last_activity_ms = proto.now_ms()
                active_sub_sid = sub.session_id if sub is not None else None
                task = asyncio.current_task() if op == "ask" else None
                if task is not None:
                    self._asking.add(task)

                try:
                    if op == "subscribe":
                        if sub and sub.session_id != str(req.get("session_id") or "").strip():
                            raise IntercomError("E_INVALID_REQUEST", "Use a new connection for another session")
                        new_sub = await self._op_subscribe(
                            req,
                            peer_uid,
                            peer_pid,
                            writer,
                            req_id,
                            active_sub_sid=active_sub_sid,
                        )
                        sub = new_sub
                        continue
                    resp = await self._dispatch_native_rpc(
                        op,
                        req,
                        req_id,
                        peer_uid,
                        peer_pid,
                        writer,
                        disconnected_fut,
                        active_sub_sid=active_sub_sid,
                    )
                    if resp is not None:
                        out = {"id": req_id, "ok": True}
                        out.update(resp)
                        if not self._write_native(writer, out):
                            raise IntercomError("E_FRAME_TOO_LARGE", "RPC response exceeds frame limit")
                        if sub is not None and sub.replaced:
                            return
                except IntercomError as err:
                    out = {"id": req_id, "ok": False}
                    out.update(err.to_dict())
                    if not self._write_native(writer, out):
                        self._write_native(writer, {"id": req_id, "ok": False,
                            "code": "E_FRAME_TOO_LARGE", "error": "Oversized RPC error"})
                except Exception as exc:
                    _log("ERROR", f"Unhandled error in native op={op!r}: {exc}")
                    self._write_native(
                        writer,
                        {
                            "id": req_id,
                            "ok": False,
                            "code": "E_INTERNAL",
                            "error": str(exc),
                            "retryable": False,
                        },
                    )
                finally:
                    if task is not None:
                        self._asking.discard(task)
        finally:
            if sub is not None and not sub.replaced:
                await self._cleanup_native_subscriber(sub)
            self._active_connections.discard(conn_pair)
            try:
                writer.close()
                if not self._shutting_down:
                    await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
            except Exception:
                pass

    def _retire_subscriber(self, sub: NativeSubscriber) -> None:
        sub.replaced = True
        self._write_native(sub.writer, {"event": "replaced", "session_id": sub.session_id})
        # close() flushes buffered data. Bound the lifetime of a stalled former reader.
        sub.writer.close()
        if self.loop and sub.writer.transport:
            self.loop.call_later(0.5, sub.writer.transport.abort)

    async def _cleanup_native_subscriber(self, sub: NativeSubscriber) -> None:
        if self.native_subscribers.get(sub.session_id) is sub:
            self.native_subscribers.pop(sub.session_id, None)
            if self.store is not None and not self._shutting_down:
                try:
                    owner = self.store.get_session(sub.session_id)
                    if (owner and owner["harness"] == "agy" and owner["endpoint_epoch"] == sub.endpoint_epoch
                            and proto.is_pid_alive(sub.peer_pid)):
                        self.store.conn.execute(
                            "UPDATE sessions SET connected=0, delivery_tier='hook' WHERE session_id=?",
                            (sub.session_id,),
                        )
                        self._broadcast_session_event("presence_update", self.store.get_session(sub.session_id))
                        return
                    sess = self.store.mark_disconnected(
                        sub.session_id,
                        keep_status_if_hook=False,
                        expected_epoch=sub.endpoint_epoch,
                    )
                except Exception:
                    sess = None
                if sess is not None:
                    self._fail_pending_asks_for_target(
                        sub.session_id,
                        f"Subscriber session {sub.session_id} disconnected",
                    )
                    self._broadcast_session_event(
                        "session_left", sess, exclude_session_id=sub.session_id
                    )

    async def _dispatch_native_rpc(
        self,
        op: str,
        req: Dict[str, Any],
        req_id: Any,
        peer_uid: int,
        peer_pid: int,
        writer: asyncio.StreamWriter,
        disconnected_fut: asyncio.Future,
        active_sub_sid: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        if req.get("via_mcp") and self.store is not None:
            sid = req.get("from_session" if op in ("ask", "send", "reply", "cancel") else "session_id")
            if isinstance(sid, str) and sid.strip():
                sid = sid.strip()
                session = self.store.get_session(sid)
                if not session and op in ("send", "ask", "reply"):
                    raise IntercomError("E_SESSION_NOT_FOUND", "No return mailbox for this sender. "
                                        "Use the current session banner or run intercom from its shell.")
                if session and session.get("privacy_fence") and not self.store.verify_session_token(
                    sid, req.get("session_token")
                ):
                    resolved = await self._op_resolve_caller({}, peer_uid, peer_pid)
                    if (resolved.get("session") or {}).get("session_id") != sid:
                        raise IntercomError("E_PRIVACY_FENCE", "Fenced MCP access requires a session token")
        if op == "health":
            return self._op_health()
        if op == "resolve_caller":
            return await self._op_resolve_caller(req, peer_uid, peer_pid)
        if op == "register":
            return await self._op_register(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "unregister":
            return await self._op_unregister(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op in ("heartbeat", "presence"):
            return await self._op_presence(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "human_turn":
            return await self._op_human_turn(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "list_peers":
            return await self._op_list_peers(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "find_peer":
            return await self._op_find_peer(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "send":
            return await self._op_send(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "ask":
            return await self._op_ask(
                req,
                peer_uid,
                peer_pid,
                disconnected_fut, writer, req_id,
                active_sub_sid=active_sub_sid,
            )
        if op == "reply":
            return await self._op_reply(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "claim_inbox":
            return await self._op_claim_inbox(
                req,
                req_id,
                peer_uid,
                peer_pid,
                writer,
                active_sub_sid=active_sub_sid,
            )
        if op == "rollback_claim":
            return await self._op_rollback_claim(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "recent_inbox":
            return await self._op_recent_inbox(req, peer_uid, peer_pid, active_sub_sid)
        if op == "peek_inbox":
            return await self._op_peek_inbox(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op in ("approve_held", "reject_held"):
            return await self._op_resolve_held(
                req,
                peer_uid,
                peer_pid,
                approve=(op == "approve_held"),
                active_sub_sid=active_sub_sid,
            )
        if op == "receipt":
            return await self._op_receipt(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "cancel":
            return await self._op_cancel(
                req, peer_uid, peer_pid, active_sub_sid=active_sub_sid
            )
        if op == "doctor":
            return await self._op_doctor()
        raise IntercomError("E_UNKNOWN_OP", f"Unknown RPC op: {op[:128]!r}")

    def _op_health(self) -> Dict[str, Any]:
        return {
            "protocol": proto.PROTOCOL_NAME,
            "version": proto.PROTOCOL_VERSION,
            "pid": os.getpid(),
            "started_at_ms": self.started_at_ms,
            "uptime_ms": proto.now_ms() - self.started_at_ms,
            "db_path": self.db_path,
            "sockets": {
                "native": self.native_socket_path,
            },
        }

    async def _op_resolve_caller(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
    ) -> Dict[str, Any]:
        """Resolve calling session via kernel process-tree ancestry (returns session_token when matched)."""
        assert self.store is not None
        harness_filter = req.get("harness")
        if isinstance(harness_filter, str) and harness_filter.strip():
            harness_filter = harness_filter.strip()
        else:
            harness_filter = None

        anc_depths = await asyncio.to_thread(_collect_ancestor_depths, peer_pid)
        rows = self.store.conn.execute(
            f"""SELECT * FROM sessions WHERE status != 'disconnected' AND peer_uid = ?
                AND pid IN ({','.join('?' for _ in anc_depths)})""",
            (peer_uid, *anc_depths),
        )
        matches: List[Tuple[int, Dict[str, Any]]] = []
        for r in rows:
            spid = int(r["pid"] or 0)
            if spid in anc_depths:
                sess = intercom_store._row_to_session(r, include_token=True)
                if not sess["meta"].get("ephemeral_mcp"):
                    matches.append((anc_depths[spid], sess))

        if not matches:
            return {"session": None}

        # Restrict to the closest registered ancestor PID in the process tree so nested
        # sub-agents never inherit an outer parent's identity.
        min_depth = min(d for d, _ in matches)
        nearest = [s for d, s in matches if d == min_depth]

        # A shared host PID alone cannot identify which sibling owns a token.
        if len(nearest) != 1:
            return {"session": None, "ambiguous": True}
        matched = nearest[0]
        if harness_filter and matched["harness"] != harness_filter:
            return {"session": None}

        out: Dict[str, Any] = {"session": matched}
        if matched.get("session_token"):
            out["session_token"] = matched["session_token"]
        return out

    async def _op_register(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        if not session_id:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        raw_cwd = str(req.get("cwd") or "")
        ws_paths = req.get("workspace_paths")
        existing = self.store.get_session(session_id)
        eff_pid = await self._validate_session_pid(
            req.get("session_pid"),
            peer_uid,
            peer_pid,
            existing=existing,
            session_id=session_id,
        )
        norm_cwd = proto.normalize_path(raw_cwd) or os.getcwd()
        repo_root, git_branch = await asyncio.to_thread(
            proto.resolve_git_info, norm_cwd
        )
        req_policy = req.get("inbound_policy")
        current = self.store.get_session(session_id)
        existing_policy = current["inbound_policy"] if current else "allow"
        if req_policy is not None and str(req_policy) != existing_policy:
            await self._require_owner_only(
                req, session_id, peer_pid, active_sub_sid=active_sub_sid
            )
            eff_policy = str(req_policy)
        else:
            eff_policy = None
        await self._authorize_session_access(
            session_id, peer_uid, peer_pid, session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        scope_arg = (
            req["scope_id"] if "scope_id" in req else intercom_store._UNSET
        )
        # Hook refreshes preserve the current subscriber epoch.
        sess = self.store.register_session(
            session_id=session_id,
            harness=str(req.get("harness") or "other"),
            cwd=raw_cwd,
            pid=eff_pid,
            peer_uid=peer_uid,
            name=req.get("name"),
            model=req.get("model"),
            status=str(req.get("status") or "idle"),
            status_detail=req.get("status_detail"),
            permission_mode=req.get("permission_mode"),
            inbound_policy=eff_policy,
            delivery_tier=str(req.get("delivery_tier") or "hook"),
            workspace_paths=ws_paths,
            scope_id=scope_arg,
            connected=False,
            meta=req.get("meta") if isinstance(req.get("meta"), dict) else None,
            repo_root=repo_root,
            git_branch=git_branch,
        )
        self._check_ask_membership(sess)
        self._sync_subscriber(sess, active_sub_sid)
        if (sess["harness"] == "codex" and current
                and (current["status"] == "disconnected" or current["pid"] != sess["pid"])):
            self.store.conn.execute(
                """UPDATE messages SET wake_dispatched_at_ms=NULL
                   WHERE to_session=? AND state='queued' AND claimed_at_ms IS NULL
                     AND wake_dispatched_at_ms IS NOT NULL""", (session_id,),
            )
        if sess["harness"] == "codex" and sess["status"] == "idle":
            self._resume_codex_mail(session_id)
        event = "session_left" if sess["status"] == "disconnected" else "session_joined"
        self._broadcast_session_event(event, sess, exclude_session_id=session_id)
        out: Dict[str, Any] = {"session": sess}
        if sess.get("session_token"):
            out["session_token"] = sess["session_token"]
        return out

    def _check_ask_membership(self, sess: Dict[str, Any]) -> None:
        if self.store is None:
            return
        sid = sess["session_id"]
        if sess["status"] == "disconnected":
            self._fail_pending_asks_for_target(sid, "Replying session disconnected")
        for mid, pending in list(self.pending_asks.items()):
            if sid not in (pending.from_session, pending.to_session):
                continue
            saved = self.store.conn.execute(
                "SELECT sender_scope, sender_fence FROM messages WHERE message_id=?", (mid,)
            ).fetchone()
            if not saved or saved["sender_scope"] != sess["scope_id"] or saved["sender_fence"] != sess["privacy_fence"]:
                self._fail_pending_ask(mid, "E_ASK_CANCELLED", "Session context changed")

    def _sync_subscriber(self, sess: Dict[str, Any], active_sub_sid: Optional[str]) -> None:
        sid = sess["session_id"]
        sub = self.native_subscribers.get(sid)
        if sub is None:
            return
        if sess["connected"] and sess["endpoint_epoch"] == sub.endpoint_epoch and sess["pid"] == sub.peer_pid:
            sub.privacy_fence = sess.get("privacy_fence")
            sub.scope_id = sess.get("scope_id")
            return
        self.native_subscribers.pop(sid)
        if sid == active_sub_sid:
            sub.replaced = True
        else:
            self._retire_subscriber(sub)

    async def _op_unregister(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        if not session_id:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        await self._authorize_session_access(
            session_id,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        raw_epoch = req.get("endpoint_epoch")
        endpoint_epoch = (
            raw_epoch.strip()
            if isinstance(raw_epoch, str) and raw_epoch.strip()
            else None
        )
        sess = self.store.mark_disconnected(
            session_id,
            keep_status_if_hook=False,
            expected_epoch=endpoint_epoch,
        )
        if sess is None and endpoint_epoch is not None:
            return {"unregistered": False, "stale_epoch": True, "session": None}

        cur_sub = self.native_subscribers.get(session_id)
        if cur_sub is not None and (
            endpoint_epoch is None or cur_sub.endpoint_epoch == endpoint_epoch
        ):
            self.native_subscribers.pop(session_id, None)
            if cur_sub.session_id == active_sub_sid:
                cur_sub.replaced = True
            else:
                self._retire_subscriber(cur_sub)
        self._fail_pending_asks_for_target(
            session_id, f"Target session {session_id} unregistered"
        )
        if sess is not None:
            self._broadcast_session_event("session_left", sess, exclude_session_id=session_id)
        return {"unregistered": True, "session": sess}

    async def _op_presence(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        if not session_id:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        await self._authorize_session_access(
            session_id,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        if req.get("inbound_policy") is not None:
            await self._require_owner_only(
                req, session_id, peer_pid, active_sub_sid=active_sub_sid
            )

        raw_cwd = req.get("cwd")
        repo_root: Any = intercom_store._UNSET
        git_branch: Any = intercom_store._UNSET
        if raw_cwd is not None:
            norm_cwd = proto.normalize_path(str(raw_cwd))
            repo_root, git_branch = await asyncio.to_thread(
                proto.resolve_git_info, norm_cwd
            )
        if raw_cwd is not None or req.get("inbound_policy") is not None:
            await self._authorize_session_access(
                session_id, peer_uid, peer_pid, session_token=req.get("session_token"),
                active_sub_sid=active_sub_sid,
            )
        sess, fired_watches = self.store.update_presence(
            session_id=session_id,
            status=req.get("status"),
            status_detail=req.get("status_detail"),
            name=req.get("name"),
            model=req.get("model"),
            cwd=raw_cwd,
            permission_mode=req.get("permission_mode"),
            inbound_policy=req.get("inbound_policy"),
            delivery_tier=req.get("delivery_tier"),
            meta_patch=req.get("meta") if isinstance(req.get("meta"), dict) else None,
            repo_root=repo_root,
            git_branch=git_branch,
        )
        self._check_ask_membership(sess)
        self._sync_subscriber(sess, active_sub_sid)

        if sess["status"] == "disconnected":
            self._broadcast_session_event("session_left", sess, exclude_session_id=session_id)
        else:
            self._broadcast_session_event(
                "presence_update", sess, exclude_session_id=session_id
            )

        if fired_watches:
            await self._fire_idle_watches(sess, fired_watches)

        # Codex idle drain: trigger one pointer wake for compatible queued non-no_wake messages
        if (
            self.codex_bin
            and sess.get("harness") == "codex"
            and sess.get("status") == "idle"
            and req.get("status") == "idle"
        ):
            self._schedule_codex_wake(session_id)

        return {"session": sess, "idle_notices_fired": len(fired_watches)}

    async def _op_human_turn(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        if not session_id:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        await self._authorize_session_access(
            session_id,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        sess = self.store.mark_human_turn(session_id)
        if sess is None:
            raise IntercomError("E_SESSION_NOT_FOUND", f"Unknown session: {session_id}")
        return {"session": sess}

    async def _op_list_peers(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        raw_sid = req.get("session_id")
        session_id = (
            raw_sid.strip() if isinstance(raw_sid, str) and raw_sid.strip() else None
        )
        repo_only = bool(req.get("repo_only", False))
        caller_cwd = req.get("cwd")
        caller_repo_root: Any = None
        if repo_only and caller_cwd:
            caller_repo_root, _ = await asyncio.to_thread(
                proto.resolve_git_info, proto.normalize_path(str(caller_cwd))
            )
        if session_id:
            await self._authorize_session_access(
                session_id,
                peer_uid,
                peer_pid,
                session_token=req.get("session_token"),
                active_sub_sid=active_sub_sid,
            )
        peers = self.store.list_peers(
            caller_session_id=session_id,
            caller_cwd=caller_cwd,
            include_disconnected=bool(req.get("include_disconnected", False)),
            repo_only=repo_only,
            harness=req.get("harness"),
            scope_id=req.get("scope_id"),
            caller_repo_root=caller_repo_root,
        )
        resp: Dict[str, Any] = {"peers": peers}
        if req.get("formatted"):
            resp["formatted_block"] = proto.format_peer_list(
                peers, self_session_id=session_id
            )
        return resp

    async def _op_find_peer(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        query = str(req.get("query") or "").strip()
        if not query:
            raise IntercomError("E_INVALID_REQUEST", "query is required")
        raw_sid = req.get("session_id")
        session_id = (
            raw_sid.strip() if isinstance(raw_sid, str) and raw_sid.strip() else None
        )
        if session_id:
            await self._authorize_session_access(
                session_id,
                peer_uid,
                peer_pid,
                session_token=req.get("session_token"),
                active_sub_sid=active_sub_sid,
            )
        peer = self.store.resolve_target(
            query=query,
            caller_session_id=session_id,
            caller_cwd=None,
            scope_id=req.get("scope_id"),
            allow_disconnected=bool(req.get("allow_disconnected", True)),
        )
        return {"peer": peer}

    def _resolve_send_target(
        self, req: Dict[str, Any], allow_disconnected: bool = True
    ) -> Dict[str, Any]:
        assert self.store is not None
        raw_to = str(req.get("to") or "").strip()
        raw_session_name = req.get("session_name")
        session_name = (
            raw_session_name.strip()
            if isinstance(raw_session_name, str) and raw_session_name.strip()
            else ""
        )
        if raw_to == "@find":
            if not session_name:
                raise IntercomError(
                    "E_INVALID_REQUEST",
                    "session_name is required when to='@find'",
                )
            query = session_name
        else:
            query = raw_to
        target = self.store.resolve_target(
            query=query,
            caller_session_id=req.get("from_session"),
            caller_cwd=None,
            scope_id=req.get("scope_id"),
            allow_disconnected=allow_disconnected,
        )
        if raw_to != "@find" and session_name:
            actual_name = (target.get("name") or "").strip()
            if actual_name.lower() != session_name.lower():
                raise IntercomError(
                    "E_TARGET_MISMATCH",
                    f"Target {target['session_id']} has name {actual_name!r}, expected {session_name!r}",
                    extra={
                        "target_session": target["session_id"],
                        "actual_name": actual_name,
                        "expected_name": session_name,
                    },
                )
        return target

    async def _op_send(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        from_session = str(req.get("from_session") or "").strip()
        if not from_session:
            raise IntercomError("E_INVALID_REQUEST", "from_session is required")
        await self._authorize_session_access(
            from_session,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        text = req.get("message") if "message" in req else req.get("text")
        expects_reply = bool(req.get("expects_reply", False))
        target = self._resolve_send_target(req, allow_disconnected=not expects_reply or bool(req.get("message_id")))
        enq = self.store.enqueue_message(
            from_session=from_session,
            to_session=target["session_id"],
            text=text,
            summary=req.get("summary"),
            priority=str(req.get("priority") or "next"),
            expects_reply=expects_reply,
            reply_to=req.get("reply_to"),
            no_wake=bool(req.get("no_wake", False)),
            supersedes=req.get("supersedes"),
            message_id=req.get("message_id"),
            hop_chain=req.get("hop_chain"),
            attachments=req.get("attachments"),
            notify_when_idle=bool(req.get("notify_when_idle", False)),
            from_name_fallback=req.get("from_name"),
        )
        msg = enq["message"]
        target_sess = enq["target"]
        replayed = enq["replayed"]
        demoted = enq["demoted"]

        if replayed:
            delivery = msg["state"]
            receipt_status = msg["state"]
        else:
            if msg.get("supersedes") and enq.get("superseded_matched"):
                self._fail_pending_ask(
                    msg["supersedes"],
                    "E_SUPERSEDED",
                    f"Ask {msg['supersedes']} was superseded by {msg['message_id']}",
                )
                self._emit_message_control(
                    target_sess["session_id"],
                    msg,
                    "supersede",
                    message_id=msg["supersedes"],
                    superseded_by=msg["message_id"],
                    sender_fence=msg.get("sender_fence"),
                    sender_scope=msg.get("sender_scope"),
                )
            if await self._resolve_pending_ask(msg):
                delivery = "socket_delivered"
                receipt_status = "acknowledged"
                msg = self.store.get_message(msg["message_id"]) or msg
            else:
                delivery, receipt_status = await self._dispatch_message(
                    msg, target_sess
                )
                msg = self.store.get_message(msg["message_id"]) or msg

        out: Dict[str, Any] = {
            "message_id": msg["message_id"],
            "to_session": target_sess["session_id"],
            "target_name": target_sess.get("name"),
            "target_ref": target_sess.get("ref")
            or proto.session_ref(target_sess["session_id"]),
            "target_harness": target_sess.get("harness"),
            "delivery": delivery,
            "state": msg["state"],
            "receipt_status": receipt_status,
            "replayed": replayed,
        }
        if demoted:
            out["demoted"] = demoted
        return out

    async def _write_answer(self, writer: asyncio.StreamWriter, req_id: Any, result: Dict[str, Any]) -> bool:
        low, high = writer.transport.get_write_buffer_limits()
        try:
            # drain() may otherwise return with the tail of the answer still buffered.
            writer.transport.set_write_buffer_limits(high=0)
            if not self._write_native(writer, {"id": req_id, "ok": True, **result}):
                raise IntercomError("E_FRAME_TOO_LARGE", "Cannot send ask response")
            await asyncio.wait_for(writer.drain(), timeout=5.0)
            return True
        except (OSError, asyncio.TimeoutError, asyncio.CancelledError) as exc:
            writer.transport.abort()
            if isinstance(exc, asyncio.CancelledError):
                raise
            return False
        finally:
            writer.transport.set_write_buffer_limits(high=high, low=low)

    async def _op_ask(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        disconnected_fut: asyncio.Future,
        writer: asyncio.StreamWriter,
        req_id: Any,
        active_sub_sid: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        assert self.store is not None
        assert self.loop is not None
        from_session = str(req.get("from_session") or "").strip()
        if not from_session:
            raise IntercomError("E_INVALID_REQUEST", "from_session is required")
        await self._authorize_session_access(
            from_session,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        text = req.get("message") if "message" in req else req.get("text")
        raw_timeout = req.get("timeout_ms", proto.DEFAULT_ASK_TIMEOUT_MS)
        try:
            timeout_ms = max(1_000, min(int(raw_timeout), proto.MAX_ASK_TIMEOUT_MS))
        except Exception:
            timeout_ms = proto.DEFAULT_ASK_TIMEOUT_MS

        target = self._resolve_send_target(req, allow_disconnected=bool(req.get("message_id")))
        enq = self.store.enqueue_message(
            from_session=from_session,
            to_session=target["session_id"],
            text=text,
            summary=req.get("summary"),
            priority=str(req.get("priority") or "next"),
            expects_reply=True,
            reply_to=req.get("reply_to"),
            no_wake=bool(req.get("no_wake", False)),
            supersedes=req.get("supersedes"),
            message_id=req.get("message_id"),
            hop_chain=req.get("hop_chain"),
            attachments=req.get("attachments"),
            notify_when_idle=bool(req.get("notify_when_idle", False)),
            ask_timeout_ms=timeout_ms,
            from_name_fallback=req.get("from_name"),
        )
        msg = enq["message"]
        target_sess = enq["target"]
        ask_msg_id = msg["message_id"]
        now = proto.now_ms()

        pa: Optional[PendingAsk] = None
        waiter_id: Optional[str] = None
        wait_timeout_ms = timeout_ms

        if enq["replayed"]:
            outcome = {"superseded": "E_SUPERSEDED", "refused": "E_TARGET_REFUSED",
                       "expired": "E_ASK_TIMEOUT", "cancelled": "E_ASK_CANCELLED"}.get(msg["state"])
            if outcome or msg.get("cancel_requested"):
                raise IntercomError(outcome or "E_ASK_CANCELLED", "Ask is no longer open",
                                    extra={"ask_message_id": ask_msg_id})
            existing_pa = self.pending_asks.get(ask_msg_id)
            if existing_pa is not None and existing_pa.has_active_waiters():
                pa = existing_pa
                waiter_id, reply_fut = pa.add_waiter(self.loop)
                wait_timeout_ms = max(0, min(timeout_ms, pa.expires_at_ms - now))
            else:
                edge = self.store.conn.execute(
                    "SELECT * FROM ask_edges WHERE message_id = ?", (ask_msg_id,)
                ).fetchone()
                if edge is not None and edge["status"] == "answered":
                    reply_row = self.store.conn.execute(
                        """
                        SELECT * FROM messages WHERE reply_to=? AND from_session=? AND to_session=?
                          AND sender_scope IS ? AND sender_fence IS ? AND cancel_requested=0
                          AND state IN ('queued','socket_delivered','injected','acknowledged')
                          AND (expires_at_ms>? OR state IN ('injected','acknowledged'))
                          AND created_at_ms>=? ORDER BY created_at_ms DESC LIMIT 1
                        """,
                        (ask_msg_id, target_sess["session_id"], from_session,
                         msg["sender_scope"], msg["sender_fence"], now, msg["created_at_ms"]),
                    ).fetchone()
                    if reply_row is None:
                        raise IntercomError("E_ASK_CANCELLED", "The answer is no longer available")
                    reply = intercom_store._row_to_message(reply_row)
                    result = {"ask_message_id": ask_msg_id, "reply_message": reply,
                              "to_session": target_sess["session_id"], "replayed": True}
                    if reply["state"] == "acknowledged":
                        return result
                    mid = reply["message_id"]
                    reserve = reply["state"] != "injected"
                    if reserve:
                        if reply["claimed_at_ms"] is not None:
                            raise IntercomError("E_ASK_BUSY", "Answer delivery already in progress", retryable=True)
                        self.store.conn.execute(
                            "UPDATE messages SET claimed_by='ask-rpc', claimed_at_ms=? WHERE message_id=?",
                            (now, mid),
                        )
                    try:
                        if await self._write_answer(writer, req_id, result) and self.store:
                            try:
                                self.store.record_receipt(from_session, mid, "acknowledged", detail="ask-replay")
                            except IntercomError:
                                # Cancellation while draining wins. This request already has a response.
                                pass
                    finally:
                        if reserve and self.store:
                            released = self.store.conn.execute(
                                """UPDATE messages SET claimed_by=NULL, claimed_at_ms=NULL
                                   WHERE message_id=? AND claimed_by='ask-rpc'
                                   AND state IN ('queued','socket_delivered')""", (mid,),
                            )
                            if released.rowcount:
                                self._resume_codex_mail(from_session)
                    return None
                if target_sess["status"] == "disconnected":
                    raise IntercomError("E_TARGET_DISCONNECTED", "Replying session disconnected",
                                        extra={"ask_message_id": ask_msg_id})
                if edge is None or edge["status"] == "cancelled":
                    raise IntercomError(
                        "E_ASK_CANCELLED",
                        f"Ask {ask_msg_id} was already cancelled",
                        extra={"ask_message_id": ask_msg_id},
                    )
                if edge["status"] != "open" or int(edge["expires_at_ms"]) <= now:
                    raise IntercomError(
                        "E_ASK_TIMEOUT",
                        f"Ask {ask_msg_id} already expired without a reply",
                        extra={"ask_message_id": ask_msg_id},
                    )
                wait_timeout_ms = min(timeout_ms, int(edge["expires_at_ms"]) - now)
                pa = PendingAsk(
                    ask_message_id=ask_msg_id,
                    from_session=from_session,
                    to_session=target_sess["session_id"],
                    created_at_ms=now,
                    expires_at_ms=int(edge["expires_at_ms"]),
                )
                waiter_id, reply_fut = pa.add_waiter(self.loop)
                self.pending_asks[ask_msg_id] = pa
        else:
            if msg.get("supersedes") and enq.get("superseded_matched"):
                self._fail_pending_ask(
                    msg["supersedes"],
                    "E_SUPERSEDED",
                    f"Ask {msg['supersedes']} was superseded by {ask_msg_id}",
                )
                self._emit_message_control(
                    target_sess["session_id"],
                    msg,
                    "supersede",
                    message_id=msg["supersedes"],
                    superseded_by=ask_msg_id,
                    sender_fence=msg.get("sender_fence"),
                    sender_scope=msg.get("sender_scope"),
                )
            pa = PendingAsk(
                ask_message_id=ask_msg_id,
                from_session=from_session,
                to_session=target_sess["session_id"],
                created_at_ms=now,
                expires_at_ms=msg["created_at_ms"] + timeout_ms,
            )
            waiter_id, reply_fut = pa.add_waiter(self.loop)
            self.pending_asks[ask_msg_id] = pa
            await self._dispatch_message(msg, target_sess)

        assert pa is not None and waiter_id is not None
        try:
            done, _pending = await asyncio.wait(
                {reply_fut, disconnected_fut},
                timeout=wait_timeout_ms / 1000.0,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if reply_fut in done:
                reply_msg = reply_fut.result()
                current = self.store.get_message(reply_msg["message_id"])
                caller = self.store.get_session(from_session)
                if (not current or current["cancel_requested"] or not caller
                        or current["state"] in ("cancelled", "expired", "refused", "superseded")
                        or caller["scope_id"] != current["sender_scope"]
                        or caller["privacy_fence"] != current["sender_fence"]):
                    raise IntercomError("E_ASK_CANCELLED", "Reply no longer available in this session")
                out: Dict[str, Any] = {
                    "ask_message_id": ask_msg_id,
                    "reply_message": reply_msg,
                    "to_session": target_sess["session_id"],
                }
                if enq["replayed"]:
                    out["replayed"] = True
                if disconnected_fut in done:
                    return None
                if not await self._write_answer(writer, req_id, out):
                    return None
                if pa.delivered is not None and not pa.delivered.done():
                    pa.delivered.set_result(True)
                return None
            if disconnected_fut in done:
                self._detach_ask_waiter(ask_msg_id, pa, waiter_id)
                return None

            # Timeout
            self._detach_ask_waiter(ask_msg_id, pa, waiter_id, timed_out=True)
            raise IntercomError(
                "E_ASK_TIMEOUT",
                f"Timed out after {wait_timeout_ms}ms waiting for reply to {ask_msg_id}",
                retryable=pa.has_active_waiters() and pa.expires_at_ms > proto.now_ms(),
                extra={"ask_message_id": ask_msg_id},
            )
        except asyncio.CancelledError:
            self._detach_ask_waiter(ask_msg_id, pa, waiter_id)
            raise
        finally:
            pa.waiters.pop(waiter_id, None)
            if not pa.waiters and pa.delivered is not None and not pa.delivered.done():
                pa.delivered.set_result(False)
            if self.pending_asks.get(ask_msg_id) is pa and not pa.has_active_waiters():
                self.pending_asks.pop(ask_msg_id, None)

    async def _op_reply(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        from_session = str(req.get("from_session") or "").strip()
        if not from_session:
            raise IntercomError("E_INVALID_REQUEST", "from_session is required")
        await self._authorize_session_access(
            from_session,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        text = req.get("message") if "message" in req else req.get("text")
        reply_to = (req.get("reply_to") or "").strip() or None
        raw_to = (req.get("to") or "").strip() or None
        target_session_id: Optional[str] = None

        if reply_to is None and req.get("message_id"):
            prior = self.store.get_message(req["message_id"])
            if prior and prior["from_session"] == from_session:
                reply_to = prior["reply_to"] or prior["late_reply_to"]
                if not raw_to:
                    raw_to = prior["to_session"]

        if reply_to is None:
            open_asks = self.store.get_open_asks_for(from_session)
            if raw_to is not None:
                resolved = self.store.resolve_target(
                    query=raw_to,
                    caller_session_id=from_session,
                    caller_cwd=None,
                    scope_id=req.get("scope_id"),
                    allow_disconnected=True,
                )
                filtered = [
                    a for a in open_asks if a["from_session"] == resolved["session_id"]
                ]
                open_asks = filtered
                target_session_id = resolved["session_id"]

            if len(open_asks) == 1:
                reply_to = open_asks[0]["message_id"]
                target_session_id = open_asks[0]["from_session"]
            elif len(open_asks) > 1:
                raise IntercomError(
                    "E_AMBIGUOUS_REPLY",
                    f"Multiple open asks ({len(open_asks)}) target {from_session}; specify reply_to.",
                    extra={"open_asks": [a["message_id"] for a in open_asks]},
                )
            else:
                raise IntercomError(
                    "E_NO_OPEN_ASK",
                    f"No open ask waiting for a reply from {from_session}.",
                )
        else:
            if raw_to is not None:
                resolved = self.store.resolve_target(
                    query=raw_to,
                    caller_session_id=from_session,
                    caller_cwd=None,
                    scope_id=req.get("scope_id"),
                    allow_disconnected=True,
                )
                target_session_id = resolved["session_id"]
            else:
                orig = self.store.get_message(reply_to)
                if orig is None:
                    raise IntercomError(
                        "E_REPLY_TARGET", f"Cannot find original message {reply_to!r}"
                    )
                target_session_id = orig["from_session"]

        assert target_session_id is not None
        enq = self.store.enqueue_message(
            from_session=from_session,
            to_session=target_session_id,
            text=text,
            summary=req.get("summary"),
            priority=str(req.get("priority") or "next"),
            expects_reply=False,
            reply_to=reply_to,
            no_wake=bool(req.get("no_wake", False)),
            message_id=req.get("message_id"),
            hop_chain=req.get("hop_chain"),
            attachments=req.get("attachments"),
            from_name_fallback=req.get("from_name"),
        )
        msg = enq["message"]
        target_sess = enq["target"]
        replayed = enq["replayed"]
        demoted = enq["demoted"]

        if replayed:
            delivery = msg["state"]
            receipt_status = msg["state"]
        elif await self._resolve_pending_ask(msg):
            delivery = "socket_delivered"
            receipt_status = "acknowledged"
            msg = self.store.get_message(msg["message_id"]) or msg
        else:
            delivery, receipt_status = await self._dispatch_message(msg, target_sess)
            msg = self.store.get_message(msg["message_id"]) or msg

        out: Dict[str, Any] = {
            "message_id": msg["message_id"],
            "to_session": target_sess["session_id"],
            "target_name": target_sess.get("name"),
            "target_ref": target_sess.get("ref")
            or proto.session_ref(target_sess["session_id"]),
            "target_harness": target_sess.get("harness"),
            "reply_to": msg.get("reply_to"),
            "late_reply_to": msg.get("late_reply_to"),
            "delivery": delivery,
            "state": msg["state"],
            "receipt_status": receipt_status,
            "replayed": replayed,
        }
        if demoted:
            out["demoted"] = demoted
        return out

    async def _op_claim_inbox(
        self,
        req: Dict[str, Any],
        req_id: Any,
        peer_uid: int,
        peer_pid: int,
        writer: asyncio.StreamWriter,
        active_sub_sid: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        if not session_id:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        await self._authorize_session_access(
            session_id,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        if writer.is_closing():
            return None

        priorities = req.get("priorities") or ("now", "next", "later")
        claimer = str(req.get("claimer") or "hook")
        max_count = int(req.get("max_count", 10))
        format_mode = str(req.get("format_mode") or "busy")
        message_ids = req.get("message_ids")

        delivery_id = proto.new_id("delivery_")
        msgs = self.store.claim_inbox(
            session_id=session_id,
            priorities=priorities,
            claimer=claimer,
            max_count=max_count,
            message_ids=message_ids,
            max_total_bytes=proto.MAX_CLAIM_RESPONSE_BYTES,
            pending_delivery=delivery_id,
            wake_only=bool(req.get("wake_only")),
        )
        claimed_ids = [m["message_id"] for m in msgs]

        writing = False
        try:
            formatted_block = "\n\n".join(
                proto.format_terminal_message(m) if format_mode == "terminal"
                else proto.format_inbound_message(m, is_busy=format_mode == "busy")
                for m in msgs
            )
            out = {"id": req_id, "ok": True, "messages": msgs, "count": len(msgs),
                   "formatted_block": formatted_block}
            if msgs and format_mode != "terminal":
                out["display_notice"] = proto.delivery_notice(msgs)
            encoded = None
            if sum(len(m["text"].encode()) for m in msgs) <= CLAIM_COMPACT_TEXT_THRESHOLD_BYTES:
                try:
                    encoded = proto.encode_ndjson(out)
                except ValueError:
                    pass
            if encoded is None:
                out["messages"] = [_compact_claimed_message(m) for m in msgs]
                try:
                    encoded = proto.encode_ndjson(out)
                except proto.FrameTooLargeError:
                    out.pop("display_notice", None)
                    encoded = proto.encode_ndjson(out)
            writing = True
            if claimed_ids:
                writer.transport.set_write_buffer_limits(high=0)
            if not self._write_native_bytes(writer, encoded):
                raise ConnectionError("Could not send inbox response")
            await asyncio.wait_for(writer.drain(), timeout=5.0)
            if claimed_ids:
                writer.transport.set_write_buffer_limits()
        except (Exception, asyncio.CancelledError) as exc:
            if writing:
                writer.transport.abort()
            if claimed_ids and self.store is not None:
                rolled_back = self.store.rollback_claim(
                    session_id=session_id, message_ids=claimed_ids,
                    expected_claimer=claimer, detail="claim response failed",
                )
                if rolled_back:
                    self._resume_codex_mail(session_id)
            if isinstance(exc, asyncio.CancelledError):
                raise
            if writing:
                return None
            raise IntercomError("E_FRAME_TOO_LARGE", "Cannot encode inbox response") from exc

        if claimed_ids and self.store:
            self.store.finish_delivery(delivery_id)
            if claimer in ("codex-user-prompt", "codex-post-tool", "codex-stop"):
                # Newer priority mail may have filled the claim triggered by an older pointer.
                self.store.conn.execute(
                    """UPDATE messages SET wake_dispatched_at_ms=NULL
                       WHERE to_session=? AND state='queued' AND claimed_at_ms IS NULL
                         AND wake_dispatched_at_ms IS NOT NULL""", (session_id,),
                )
        for m in msgs:
            self._notify_sender_status(
                m, "injected", detail=claimer, receiver_session_id=session_id
            )
        return None

    async def _op_rollback_claim(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        if not session_id:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        await self._authorize_session_access(
            session_id,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        message_ids = req.get("message_ids")
        if not isinstance(message_ids, list) or len(message_ids) > 100:
            raise IntercomError("E_INVALID_REQUEST", "Expected a list of at most 100 message IDs")
        expected_claimer = req.get("expected_claimer")
        if expected_claimer is not None and not isinstance(expected_claimer, str):
            expected_claimer = str(expected_claimer)
        detail = req.get("detail")
        if detail is not None and not isinstance(detail, str):
            detail = str(detail)
        count = self.store.rollback_claim(
            session_id=session_id,
            message_ids=message_ids,
            expected_claimer=expected_claimer,
            detail=detail,
        )
        if count:
            self._resume_codex_mail(session_id)
        return {"rolled_back": count}

    async def _op_recent_inbox(
        self, req: Dict[str, Any], peer_uid: int, peer_pid: int, active_sub_sid: Optional[str]
    ) -> Dict[str, Any]:
        assert self.store is not None
        sid = str(req.get("session_id") or "").strip()
        if not sid or req.get("via_mcp"):
            raise IntercomError("E_FORBIDDEN", "A local session is required")
        session = self.store.get_session(sid)
        if not session or session["status"] == "disconnected" or session["peer_uid"] != peer_uid:
            raise IntercomError("E_SESSION_NOT_FOUND", "No active session")
        if active_sub_sid != sid and not self.store.verify_session_token(sid, req.get("session_token")):
            pid = int(session["pid"])
            if peer_pid != pid and not await asyncio.to_thread(proto.is_ancestor_pid, pid, peer_pid):
                raise IntercomError("E_FORBIDDEN", "Run this command inside the receiving session")
            current = self.store.get_session(sid)
            if not current or current["endpoint_epoch"] != session["endpoint_epoch"]:
                raise IntercomError("E_FORBIDDEN", "Session changed during lookup")
            if session["privacy_fence"] and self.store.conn.execute(
                "SELECT 1 FROM sessions WHERE pid=? AND session_id!=? AND status!='disconnected'",
                (pid, sid),
            ).fetchone():
                raise IntercomError("E_PRIVACY_FENCE", "A shared private session requires its session token")

        brief = bool(req.get("brief"))
        now = proto.now_ms()
        since = now - (60_000 if brief else proto.MAILBOX_TTL_MS)
        rows = self.store.conn.execute(
            """
            SELECT m.* FROM messages m JOIN sessions s ON s.session_id=m.to_session
            WHERE s.session_id=? AND s.status!='disconnected' AND m.cancel_requested=0
              AND m.state IN ('injected','acknowledged') AND m.pending_delivery IS NULL
              AND m.sender_fence IS s.privacy_fence AND m.sender_scope IS s.scope_id
              AND m.expires_at_ms>? AND m.claimed_at_ms>=MAX(?, s.started_at_ms)
            ORDER BY m.claimed_at_ms DESC, m.rowid DESC LIMIT ?
            """, (sid, now, since, 1 if brief else 10),
        )
        recent: List[Dict[str, Any]] = []
        remaining = proto.MAX_FRAME_BYTES - CLAIM_FRAME_HEADROOM_BYTES
        for row in rows:
            msg = self.store.delivery_message(row)
            if brief:
                return {"notice": proto.delivery_notice([msg])}
            size = len(proto.encode_ndjson(msg))
            if size > remaining:
                break
            remaining -= size
            recent.append(msg)
        return {"notice": ""} if brief else {"messages": recent}

    async def _op_peek_inbox(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = (req.get("session_id") or "").strip() or None
        include_held = bool(req.get("include_held", False))
        max_count = int(req.get("max_count", 20))
        if session_id:
            await self._authorize_session_access(
                session_id,
                peer_uid,
                peer_pid,
                session_token=req.get("session_token"),
                active_sub_sid=active_sub_sid,
            )
            unread = self.store.unread_count(session_id=session_id)
            if req.get("count_only") or unread == 0:
                return {"messages": [], "unread_count": unread}
            wake_only = bool(req.get("wake_only"))
            raw_msgs = self.store.peek_inbox(
                session_id, include_held=include_held and not wake_only,
                max_count=max_count, wake_only=wake_only, priorities=req.get("priorities"),
            )
            visible_msgs: List[Dict[str, Any]] = []
            remaining = proto.MAX_FRAME_BYTES - CLAIM_FRAME_HEADROOM_BYTES
            for m in raw_msgs:
                if m.get("state") == "held":
                    m = proto.format_held_metadata(m)
                size = len(json.dumps(m, ensure_ascii=False, separators=(",", ":")).encode()) + 1
                if size > remaining:
                    if not visible_msgs:
                        raise IntercomError("E_FRAME_TOO_LARGE", "Inbox preview exceeds frame limit")
                    break
                remaining -= size
                visible_msgs.append(m)
            result = {"messages": visible_msgs, "unread_count": unread}
            if wake_only and req.get("wake_source") and len(visible_msgs) == 1:
                source = self.store.conn.execute(
                    "SELECT from_harness, from_session FROM messages WHERE message_id=?",
                    (visible_msgs[0]["message_id"],),
                ).fetchone()
                if source:
                    result["wake_source"] = {
                        "harness": source["from_harness"],
                        "ref": proto.session_ref(source["from_session"]),
                        "expects_reply": self.store.ask_is_open(visible_msgs[0]["message_id"]),
                    }
            return result
        harness = req.get("harness")
        cwd = req.get("cwd")
        if harness and cwd:
            if proto.classify_privacy_fence(str(cwd)) is not None:
                raise IntercomError(
                    "E_PRIVACY_FENCE",
                    "Privacy-fenced session requires ownership proof (session_token or owning process).",
                )
            unread = self.store.unread_count(harness=harness, cwd=cwd)
            return {"messages": [], "unread_count": unread}
        raise IntercomError(
            "E_INVALID_REQUEST", "session_id (or harness and cwd) is required"
        )

    async def _op_resolve_held(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        approve: bool,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        message_id = str(req.get("message_id") or "").strip()
        if not session_id or not message_id:
            raise IntercomError(
                "E_INVALID_REQUEST", "session_id and message_id are required"
            )
        await self._authorize_session_access(
            session_id,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        await self._require_owner_only(
            req, session_id, peer_pid, active_sub_sid=active_sub_sid
        )
        msg = self.store.resolve_held(session_id, message_id, approve=approve)
        if approve:
            target = self.store.get_session(session_id)
            if target is not None:
                delivery, receipt_status = await self._dispatch_message(msg, target)
            else:
                delivery, receipt_status = ("queued", "queued")
            msg = self.store.get_message(message_id) or msg
            msg["expects_reply"] = self.store.ask_is_open(message_id)
            self._notify_sender_status(
                msg,
                receipt_status,
                detail="owner approved",
                receiver_session_id=session_id,
            )
            return {"message": msg, "delivery": delivery, "state": msg["state"]}

        if msg.get("expects_reply"):
            self.store.cancel_ask(msg["from_session"], message_id)
            self._fail_pending_ask(
                message_id, "E_TARGET_REFUSED", "Held message rejected by owner"
            )
        self._notify_sender_status(
            msg, "refused", detail="owner rejected", receiver_session_id=session_id
        )
        return {"message": {"message_id": message_id, "state": msg["state"]}, "state": msg["state"]}

    async def _op_receipt(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        message_id = str(req.get("message_id") or "").strip()
        status = str(req.get("status") or "").strip()
        detail = req.get("detail")
        if not session_id or not message_id or not status:
            raise IntercomError(
                "E_INVALID_REQUEST",
                "session_id, message_id, and status are required",
            )
        await self._authorize_session_access(
            session_id,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        msg = self.store.record_receipt(session_id, message_id, status, detail=detail)
        if msg is None:
            raise IntercomError("E_MESSAGE_NOT_FOUND", f"Unknown message {message_id}")
        if status in ("refused", "cancelled", "expired") and msg.get("expects_reply"):
            code = {"refused": "E_TARGET_REFUSED", "cancelled": "E_ASK_CANCELLED",
                    "expired": "E_ASK_TIMEOUT"}[status]
            self._fail_pending_ask(message_id, code, f"Ask {status} by recipient")
        self._notify_sender_status(
            msg, status, detail=detail, receiver_session_id=session_id
        )
        return {
            "message_id": msg["message_id"],
            "state": msg["state"],
            "status": status,
            "recorded": True,
        }

    async def _op_cancel(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        active_sub_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        assert self.store is not None
        from_session = str(req.get("from_session") or "").strip()
        message_id = str(req.get("message_id") or "").strip()
        if not from_session or not message_id:
            raise IntercomError(
                "E_INVALID_REQUEST", "from_session and message_id are required"
            )
        await self._authorize_session_access(
            from_session,
            peer_uid,
            peer_pid,
            session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        res = self.store.cancel_message(from_session, message_id)
        msg = res["message"]
        self._fail_pending_ask(message_id, "E_ASK_CANCELLED", "Cancelled by sender")
        self._emit_message_control(
            msg["to_session"],
            msg,
            "cancel",
            message_id=message_id,
            detail="cancelled by sender",
            sender_fence=msg.get("sender_fence"),
            sender_scope=msg.get("sender_scope"),
        )
        return {
            "message": msg,
            "cancelled": True,
            "already_injected": res["already_injected"],
        }

    async def _flush_native_subscriber(
        self, sub: NativeSubscriber, sess: Dict[str, Any]
    ) -> None:
        """Flush queued/unclaimed inbox messages in bounded pages with per-message fence checks."""
        if self.store is None:
            return
        session_id = sub.session_id
        # New enqueues go straight to this subscriber while a drained page yields.
        high_water = self.store.conn.execute("SELECT max(rowid) FROM messages").fetchone()[0]
        if high_water is None:
            return
        cursor_prio_rank = -1
        cursor_created_ms = -1
        cursor_rowid = 0

        while not self._shutting_down:
            if self.native_subscribers.get(session_id) is not sub or sub.writer.is_closing():
                return
            cur_sess = self.store.get_session(session_id) or sess
            target_fence = cur_sess.get("privacy_fence")
            target_scope = cur_sess.get("scope_id")
            sub.privacy_fence = target_fence
            sub.scope_id = target_scope
            ts = proto.now_ms()

            rows = self.store.conn.execute(
                """
                SELECT rowid AS delivery_rowid, *,
                  CASE priority WHEN 'now' THEN 0 WHEN 'next' THEN 1 ELSE 2 END AS prio_rank
                FROM messages
                WHERE to_session = ? AND rowid <= ?
                  AND state IN ('queued', 'socket_delivered')
                  AND claimed_at_ms IS NULL
                  AND cancel_requested = 0
                  AND expires_at_ms > ?
                  AND (
                    (CASE priority WHEN 'now' THEN 0 WHEN 'next' THEN 1 ELSE 2 END) > ?
                    OR (
                      (CASE priority WHEN 'now' THEN 0 WHEN 'next' THEN 1 ELSE 2 END) = ?
                      AND (created_at_ms > ? OR (created_at_ms = ? AND rowid > ?))
                    )
                  )
                ORDER BY prio_rank ASC, created_at_ms ASC, rowid ASC
                LIMIT ?
                """,
                (
                    session_id,
                    high_water,
                    ts,
                    cursor_prio_rank,
                    cursor_prio_rank,
                    cursor_created_ms,
                    cursor_created_ms,
                    cursor_rowid,
                    SUBSCRIBER_FLUSH_PAGE_SIZE,
                ),
            )
            page_size = 0
            for row in rows:
                page_size += 1
                if self.native_subscribers.get(session_id) is not sub or sub.writer.is_closing():
                    return
                cursor_prio_rank = int(row["prio_rank"])
                cursor_created_ms = int(row["created_at_ms"])
                cursor_rowid = int(row["delivery_rowid"])
                m = self.store.delivery_message(row)
                m.pop("prio_rank", None)
                m.pop("delivery_rowid", None)

                if not proto.can_communicate_fence(
                    m.get("sender_fence"), target_fence
                ) or (m.get("sender_scope") != target_scope):
                    try:
                        self.store.record_receipt(
                            session_id,
                            m["message_id"],
                            "refused",
                            detail="privacy_fence changed before delivery",
                        )
                    except Exception:
                        pass
                    continue

                pushed = self._write_native(
                    sub.writer,
                    {
                        "event": "deliver",
                        "message": m,
                        "sender": self._sender_native_summary(m),
                    },
                )
                if not pushed:
                    return
                sub.last_activity_ms = proto.now_ms()
                if m["state"] == "queued":
                    self.store.record_receipt(
                        session_id,
                        m["message_id"],
                        "socket_delivered",
                        detail="native-subscribe-flush",
                    )
                    self._notify_sender_status(
                        m,
                        "socket_delivered",
                        detail="native-subscribe-flush",
                        receiver_session_id=session_id,
                    )

                if sub.writer.transport.get_write_buffer_size() >= proto.MAX_FRAME_BYTES:
                    break
            rows.close()
            if not page_size:
                return
            try:
                await asyncio.wait_for(sub.writer.drain(), timeout=2.0)
            except (OSError, asyncio.TimeoutError):
                sub.writer.transport.abort()
                return

    async def _op_subscribe(
        self,
        req: Dict[str, Any],
        peer_uid: int,
        peer_pid: int,
        writer: asyncio.StreamWriter,
        req_id: Any,
        active_sub_sid: Optional[str] = None,
    ) -> NativeSubscriber:
        assert self.store is not None
        session_id = str(req.get("session_id") or "").strip()
        if not session_id:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        if req.get("status") == "disconnected":
            raise IntercomError("E_INVALID_REQUEST", "A live subscriber cannot register as disconnected")
        existing = self.store.get_session(session_id)
        raw_sub_cwd = str(req.get("cwd") or (existing["cwd"] if existing else os.getcwd()))
        eff_pid = await self._validate_session_pid(
            req.get("session_pid"),
            peer_uid,
            peer_pid,
            existing=existing,
            session_id=session_id,
        )

        harness = req.get("harness") or (existing["harness"] if existing else "other")
        cwd = raw_sub_cwd
        norm_cwd = proto.normalize_path(str(cwd)) or os.getcwd()
        repo_root, git_branch = await asyncio.to_thread(
            proto.resolve_git_info, norm_cwd
        )
        scope_id = (
            req["scope_id"]
            if "scope_id" in req
            else intercom_store._UNSET
        )
        delivery_tier = str(req.get("delivery_tier") or "push")
        current = self.store.get_session(session_id)
        existing_policy = current["inbound_policy"] if current else "allow"
        req_policy = req.get("inbound_policy")
        if req_policy is not None and str(req_policy) != existing_policy:
            await self._require_owner_only(
                req, session_id, peer_pid, active_sub_sid=active_sub_sid
            )
            inbound_policy = str(req_policy)
        else:
            inbound_policy = None
        await self._authorize_session_access(
            session_id, peer_uid, peer_pid, session_token=req.get("session_token"),
            active_sub_sid=active_sub_sid,
        )
        current = self.store.get_session(session_id)
        previous = current["status"] if current and current["status"] != "disconnected" else "idle"
        status = str(req.get("status") or previous)
        if current and not req.get("cwd"):
            cwd, repo_root, git_branch = current["cwd"], current["repo_root"], current["git_branch"]

        sess = self.store.register_session(
            session_id=session_id,
            harness=str(harness),
            cwd=str(cwd),
            pid=eff_pid,
            peer_uid=peer_uid,
            name=req.get("name"),
            model=req.get("model"),
            status=status,
            status_detail=req.get("status_detail"),
            permission_mode=req.get("permission_mode"),
            inbound_policy=inbound_policy,
            delivery_tier=delivery_tier,
            workspace_paths=req.get("workspace_paths"),
            scope_id=scope_id,
            connected=True,
            meta=req.get("meta") if isinstance(req.get("meta"), dict) else None,
            repo_root=repo_root,
            git_branch=git_branch,
        )

        self._check_ask_membership(sess)
        prev = self.native_subscribers.get(session_id)
        sub = NativeSubscriber(
            session_id=session_id,
            writer=writer,
            peer_pid=eff_pid,
            peer_uid=peer_uid,
            scope_id=sess.get("scope_id"),
            privacy_fence=sess.get("privacy_fence"),
            endpoint_epoch=sess.get("endpoint_epoch"),
            conn_peer_pid=peer_pid,
        )
        self.native_subscribers[session_id] = sub

        ack: Dict[str, Any] = {"id": req_id, "ok": True, "session": sess}
        if sess.get("session_token"):
            ack["session_token"] = sess["session_token"]
        if prev is not None and prev.writer is not writer:
            self._retire_subscriber(prev)
        if not self._write_native(writer, ack):
            writer.close()
            await self._cleanup_native_subscriber(sub)
            return sub
        self._broadcast_session_event("session_joined", sess, exclude_session_id=session_id)

        # Flush queued/unclaimed inbox messages in bounded pages
        await self._flush_native_subscriber(sub, sess)
        return sub

    @staticmethod
    def _check_sqlite_health(db_path: str) -> Tuple[str, str]:
        conn = sqlite3.connect(db_path, timeout=2.0)
        try:
            conn.execute("PRAGMA query_only=ON")
            row = conn.execute("PRAGMA journal_mode").fetchone()
            journal_mode = str(row[0]).lower() if row else "unknown"
            ic = conn.execute("PRAGMA quick_check(1)").fetchone()
            integrity = str(ic[0]) if ic else "unknown"
            return (journal_mode, integrity)
        finally:
            conn.close()

    async def _op_doctor(self) -> Dict[str, Any]:
        assert self.store is not None
        journal_mode = "unknown"
        integrity = "unknown"
        try:
            journal_mode, integrity = await asyncio.to_thread(
                self._check_sqlite_health, self.db_path
            )
        except Exception as exc:
            integrity = f"error: {exc}"

        def _file_mode(p: Optional[str]) -> Optional[str]:
            if not p or not os.path.exists(p):
                return None
            try:
                return oct(os.stat(p).st_mode & 0o777)
            except OSError:
                return None

        return {
            "health": self._op_health(),
            "db": {
                "path": self.db_path,
                "mode": _file_mode(self.db_path),
                "journal_mode": journal_mode,
                "wal_ok": journal_mode == "wal",
                "integrity": integrity,
            },
            "sockets": {
                "native": {
                    "path": self.native_socket_path,
                    "mode": _file_mode(self.native_socket_path),
                    "dir_mode": _file_mode(os.path.dirname(self.native_socket_path)),
                    "listening": self.native_server is not None,
                },
            },
            "loop_guard": {
                "max_returns_per_peer": self.store.max_peer_turns,
                "peer_quiet_ms": proto.PEER_QUIET_MS,
            },
            "runtime": {
                "native_subscribers": len(self.native_subscribers),
                "pending_asks": len(self.pending_asks),
                "codex_wake_enabled": bool(self.codex_bin),
                "codex_bin_resolved": (
                    shutil.which(self.codex_bin) if self.codex_bin else None
                ),
            },
            "stats": self.store.stats(),
        }


async def _async_main() -> int:
    native_socket = os.environ.get("LLM_INTERCOM_SOCKET", proto.NATIVE_SOCKET_PATH)
    db_path = os.environ.get("LLM_INTERCOM_DB", proto.DB_PATH)
    codex_bin = _parse_codex_bin_env()

    broker = IntercomBroker(
        native_socket_path=native_socket,
        db_path=db_path,
        codex_bin=codex_bin,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, broker.request_shutdown, sig.name)
        except NotImplementedError:
            pass

    started = await broker.start()
    if not started:
        return 0

    try:
        await broker.run_forever()
    finally:
        await broker.shutdown()
    return 0


def main() -> int:
    os.umask(0o077)
    try:
        return asyncio.run(_async_main())
    except KeyboardInterrupt:
        return 0
    except (OSError, RuntimeError, ValueError, sqlite3.Error) as exc:
        _log("ERROR", str(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
