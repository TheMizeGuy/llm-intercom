#!/usr/bin/env python3
"""SQLite WAL storage for LLM Intercom sessions, durable mail and delivery claims."""
from __future__ import annotations

from contextlib import contextmanager
import hmac
import json
import os
import sqlite3
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

if __package__:
    from . import protocol as proto
else:
    import protocol as proto

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sessions (
    session_id TEXT PRIMARY KEY,
    ref TEXT NOT NULL,
    harness TEXT NOT NULL,
    name TEXT,
    cwd TEXT NOT NULL,
    repo_root TEXT,
    git_branch TEXT,
    model TEXT,
    pid INTEGER NOT NULL,
    peer_uid INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'idle',
    status_detail TEXT,
    permission_mode TEXT,
    inbound_policy TEXT NOT NULL DEFAULT 'allow',
    delivery_tier TEXT NOT NULL DEFAULT 'hook',
    privacy_fence TEXT,
    scope_id TEXT,
    endpoint_epoch TEXT NOT NULL,
    connected INTEGER NOT NULL DEFAULT 0,
    started_at_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    disconnected_at_ms INTEGER,
    human_turn_seq INTEGER NOT NULL DEFAULT 0,
    peer_turns_since_human INTEGER NOT NULL DEFAULT 0,
    loop_paused INTEGER NOT NULL DEFAULT 0,
    last_human_turn_ms INTEGER NOT NULL DEFAULT 0,
    workspace_paths_json TEXT NOT NULL DEFAULT '[]',
    session_token TEXT,
    last_claimed_hop_chain_json TEXT NOT NULL DEFAULT '[]',
    meta_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_sessions_status ON sessions(status, scope_id);
CREATE INDEX IF NOT EXISTS idx_sessions_name ON sessions(name COLLATE NOCASE);
CREATE INDEX IF NOT EXISTS idx_sessions_cwd ON sessions(cwd);
CREATE INDEX IF NOT EXISTS idx_sessions_ref ON sessions(ref COLLATE NOCASE);
CREATE INDEX IF NOT EXISTS idx_live_peer_pid ON sessions(peer_uid, pid) WHERE status != 'disconnected';

CREATE TABLE IF NOT EXISTS peer_exchanges (
    sender TEXT NOT NULL,
    peer TEXT NOT NULL,
    turns INTEGER NOT NULL,
    last_receipt INTEGER NOT NULL,
    last_send_ms INTEGER NOT NULL,
    PRIMARY KEY (sender, peer)
);
CREATE INDEX IF NOT EXISTS idx_peer_exchanges_peer ON peer_exchanges(peer);
CREATE TRIGGER IF NOT EXISTS reset_peer_exchanges
AFTER UPDATE OF human_turn_seq, scope_id, privacy_fence ON sessions
WHEN NEW.human_turn_seq != OLD.human_turn_seq OR NEW.scope_id IS NOT OLD.scope_id
     OR NEW.privacy_fence IS NOT OLD.privacy_fence
BEGIN
    DELETE FROM peer_exchanges WHERE sender=OLD.session_id OR peer=OLD.session_id;
    UPDATE sessions SET exchange_reset_receipt=COALESCE((SELECT MAX(id) FROM receipts), 0)
    WHERE session_id=NEW.session_id;
END;
CREATE TRIGGER IF NOT EXISTS forget_peer_exchanges
AFTER DELETE ON sessions
BEGIN
    DELETE FROM peer_exchanges WHERE sender=OLD.session_id OR peer=OLD.session_id;
END;

CREATE TABLE IF NOT EXISTS messages (
    message_id TEXT PRIMARY KEY,
    from_session TEXT NOT NULL,
    from_harness TEXT NOT NULL,
    from_name TEXT,
    from_mode TEXT,
    to_session TEXT NOT NULL,
    priority TEXT NOT NULL DEFAULT 'next',
    summary TEXT,
    text TEXT NOT NULL,
    attachments_json TEXT,
    hop_chain_json TEXT NOT NULL DEFAULT '[]',
    expects_reply INTEGER NOT NULL DEFAULT 0,
    reply_to TEXT,
    late_reply_to TEXT,
    no_wake INTEGER NOT NULL DEFAULT 0,
    supersedes TEXT,
    fingerprint TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued',
    claimed_by TEXT,
    claimed_at_ms INTEGER,
    wake_dispatched_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    delivered_at_ms INTEGER,
    injected_at_ms INTEGER,
    acked_at_ms INTEGER,
    expires_at_ms INTEGER NOT NULL,
    detail TEXT,
    sender_fence TEXT,
    sender_scope TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_messages_inbox
    ON messages(to_session, state, priority, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_messages_from_fp
    ON messages(from_session, to_session, fingerprint, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_messages_recent
    ON messages(to_session, claimed_at_ms) WHERE state IN ('injected','acknowledged');
CREATE INDEX IF NOT EXISTS idx_messages_expires
    ON messages(expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_messages_reply_to
    ON messages(reply_to) WHERE reply_to IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_inbox_order
    ON messages(to_session, CASE priority WHEN 'now' THEN 0 WHEN 'next' THEN 1 ELSE 2 END,
                created_at_ms) WHERE claimed_at_ms IS NULL;

CREATE TABLE IF NOT EXISTS ask_edges (
    message_id TEXT PRIMARY KEY,
    from_session TEXT NOT NULL,
    to_session TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'open'
);

CREATE INDEX IF NOT EXISTS idx_ask_edges_pair
    ON ask_edges(from_session, to_session, status);
CREATE INDEX IF NOT EXISTS idx_open_asks_target
    ON ask_edges(to_session, created_at_ms) WHERE status = 'open';
CREATE TRIGGER IF NOT EXISTS close_undeliverable_ask
AFTER UPDATE OF state ON messages
WHEN NEW.expects_reply AND NEW.state IN ('cancelled','refused','superseded','expired')
BEGIN
    UPDATE ask_edges SET status=CASE WHEN NEW.state='expired' THEN 'expired' ELSE 'cancelled' END
    WHERE message_id=NEW.message_id AND status='open';
END;

CREATE TABLE IF NOT EXISTS idle_watches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    watcher_session TEXT NOT NULL,
    target_session TEXT NOT NULL,
    orig_msg_id TEXT,
    created_at_ms INTEGER NOT NULL,
    fired_at_ms INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_idle_watches_unique
    ON idle_watches(watcher_session, target_session, COALESCE(orig_msg_id, ''));
CREATE INDEX IF NOT EXISTS idx_idle_watches_target
    ON idle_watches(target_session) WHERE fired_at_ms IS NULL;

CREATE TABLE IF NOT EXISTS receipts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_receipts_msg ON receipts(message_id, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_receipts_time ON receipts(created_at_ms);
CREATE INDEX IF NOT EXISTS idx_delivery_receipts ON receipts(session_id, id)
    WHERE status IN ('injected','acknowledged');
"""

_MIGRATION_COLUMNS = (
    ("exchange_reset_receipt", "INTEGER NOT NULL DEFAULT 0"),
    ("workspace_paths_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("session_token", "TEXT"),
    ("last_claimed_hop_chain_json", "TEXT NOT NULL DEFAULT '[]'"),
)

_MSG_MIGRATION_COLUMNS = (
    ("sender_fence", "TEXT"),
    ("sender_scope", "TEXT"),
    ("cancel_requested", "INTEGER NOT NULL DEFAULT 0"),
    ("claim_batch", "INTEGER"),
    ("claim_turn", "INTEGER"),
    ("pending_delivery", "TEXT"),
)


class IntercomError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        retryable: bool = False,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable
        self.extra = extra or {}

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "code": self.code,
            "error": self.message,
            "retryable": self.retryable,
        }
        out.update(self.extra)
        return out


def _row_to_session(row: sqlite3.Row, include_token: bool = False) -> Dict[str, Any]:
    d = dict(row)
    try:
        d["meta"] = json.loads(d.pop("meta_json") or "{}")
    except Exception:
        d["meta"] = {}
    try:
        d["workspace_paths"] = json.loads(d.pop("workspace_paths_json", "[]") or "[]")
    except Exception:
        d["workspace_paths"] = []
    try:
        d["last_claimed_hop_chain"] = json.loads(
            d.pop("last_claimed_hop_chain_json", "[]") or "[]"
        )
    except Exception:
        d["last_claimed_hop_chain"] = []
    tok = d.pop("session_token", None)
    if include_token and tok:
        d["session_token"] = tok
    d.pop("exchange_reset_receipt", None)
    d["connected"] = bool(d.get("connected"))
    d["loop_paused"] = bool(d.get("loop_paused"))
    return d


def _row_to_message(row: sqlite3.Row) -> Dict[str, Any]:
    d = dict(row)
    d.pop("claim_batch", None)
    d.pop("claim_turn", None)
    d.pop("pending_delivery", None)
    try:
        d["hop_chain"] = json.loads(d.pop("hop_chain_json") or "[]")
    except Exception:
        d["hop_chain"] = []
    raw_att = d.pop("attachments_json", None)
    if raw_att:
        try:
            d["attachments"] = json.loads(raw_att)
        except Exception:
            d["attachments"] = None
    else:
        d["attachments"] = None
    d["expects_reply"] = bool(d.get("expects_reply"))
    d["no_wake"] = bool(d.get("no_wake"))
    return d


def _validate_identifier(value: str) -> None:
    if not isinstance(value, str) or len(value.encode("utf-8")) > 1024 or any(ord(c) < 32 for c in value):
        raise IntercomError("E_INVALID_REQUEST", "Identifiers must fit 1024 UTF-8 bytes without control characters")


def _wire_size(value: Any) -> int:
    try:
        raw = json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        return len(raw.encode("utf-8"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise IntercomError("E_INVALID_REQUEST", "Message is not valid UTF-8 JSON") from exc


def _check_provenance(message: sqlite3.Row, fence: Optional[str], scope: Optional[str]) -> None:
    if not proto.can_communicate_fence(message["sender_fence"], fence):
        raise IntercomError("E_PRIVACY_FENCE", "Message belongs to a different privacy fence")
    if message["sender_scope"] != scope:
        raise IntercomError("E_TARGET_NOT_FOUND", "Message belongs to a different scope")


def _sentinel_unset() -> Any:
    return _UNSET


_UNSET = object()


class IntercomStore:
    def __init__(
        self,
        db_path: str = proto.DB_PATH,
        max_peer_turns: int = proto.MAX_PEER_TURNS_WITHOUT_HUMAN,
    ) -> None:
        self.db_path = db_path
        self.max_peer_turns = max(1, int(max_peer_turns))
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            proto.ensure_private_dir(parent)
        self.conn = sqlite3.connect(
            db_path, timeout=5.0, isolation_level=None, check_same_thread=False
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA_SQL)
        self._run_migrations()
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_claim_history ON messages(to_session, claim_turn, abs(claim_batch) DESC) "
            "WHERE claim_batch IS NOT NULL"
        )
        # Older brokers persisted a session-wide pause, even across restarts.
        self.conn.execute("UPDATE sessions SET loop_paused=0 WHERE loop_paused!=0")
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pending_delivery ON messages(pending_delivery) "
            "WHERE pending_delivery IS NOT NULL"
        )
        for suffix in ("", "-wal", "-shm"):
            p = db_path + suffix
            if os.path.exists(p):
                try:
                    os.chmod(p, 0o600)
                except OSError:
                    pass

    def _run_migrations(self) -> None:
        def missing_columns() -> Iterator[Tuple[str, str, str]]:
            for table, fields in (("sessions", _MIGRATION_COLUMNS), ("messages", _MSG_MIGRATION_COLUMNS)):
                present = {r["name"] for r in self.conn.execute(f"PRAGMA table_info({table})")}
                for name, decl in fields:
                    if name not in present:
                        yield table, name, decl

        if not any(missing_columns()):
            return
        self._begin()
        try:
            # Another opener may have migrated the database while this one waited.
            for table, name, decl in missing_columns():
                self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
            self._commit()
        except Exception:
            self._rollback()
            raise

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass

    def _begin(self) -> None:
        self.conn.execute("BEGIN IMMEDIATE")

    def _commit(self) -> None:
        self.conn.execute("COMMIT")

    def _rollback(self) -> None:
        try:
            self.conn.execute("ROLLBACK")
        except Exception:
            pass

    def verify_session_token(self, session_id: str, token: Optional[str]) -> bool:
        if not session_id or not token:
            return False
        row = self.conn.execute(
            "SELECT session_token FROM sessions WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not row or not row["session_token"]:
            return False
        return hmac.compare_digest(str(row["session_token"]), str(token))

    # ------------------------------------------------------------------
    # Sessions
    # ------------------------------------------------------------------

    def register_session(
        self,
        session_id: str,
        harness: str,
        cwd: str,
        pid: int,
        peer_uid: int,
        name: Optional[str] = None,
        model: Optional[str] = None,
        status: str = "idle",
        status_detail: Optional[str] = None,
        permission_mode: Optional[str] = None,
        inbound_policy: Optional[str] = None,
        delivery_tier: str = "hook",
        workspace_paths: Optional[Sequence[str]] = None,
        scope_id: Any = _UNSET,
        connected: bool = False,
        meta: Optional[Dict[str, Any]] = None,
        is_pid_alive_fn: Callable[[int], bool] = proto.is_pid_alive,
        allow_same_pid_takeover: bool = True,
        repo_root: Any = _UNSET,
        git_branch: Any = _UNSET,
    ) -> Dict[str, Any]:
        _validate_identifier(session_id)
        sid = (session_id or "").strip()
        if not sid:
            raise IntercomError("E_INVALID_REQUEST", "session_id is required")
        harness = harness if harness in proto.VALID_HARNESSES else "other"
        status = status if status in proto.VALID_STATUSES else "idle"
        if inbound_policy is not None and inbound_policy not in proto.VALID_INBOUND_POLICIES:
            raise IntercomError("E_INVALID_REQUEST", "Invalid inbound policy")
        delivery_tier = (
            delivery_tier if delivery_tier in proto.VALID_DELIVERY_TIERS else "hook"
        )
        norm_cwd = proto.normalize_path(cwd) or os.getcwd()
        if repo_root is _UNSET or git_branch is _UNSET:
            r_root, r_branch = proto.resolve_git_info(norm_cwd)
            if repo_root is _UNSET:
                repo_root = r_root
            if git_branch is _UNSET:
                git_branch = r_branch
        norm_ws = [
            proto.normalize_path(p)
            for p in (workspace_paths or [])
            if isinstance(p, str) and p.strip()
        ]
        caller_fence = proto.classify_privacy_fence(norm_cwd, norm_ws)
        ref = proto.session_ref(sid)
        epoch = proto.new_id("ep_")

        self._begin()
        try:
            ts = proto.now_ms()
            existing = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (sid,)
            ).fetchone()
            if existing is not None:
                prev_pid = int(existing["pid"])
                prev_connected = bool(existing["connected"])
                prev_fence = existing["privacy_fence"]
                if (
                    prev_pid != pid
                    and existing["status"] != "disconnected"
                    and prev_connected
                    and is_pid_alive_fn(prev_pid)
                ):
                    holder: Dict[str, Any] = {"pid": prev_pid, "harness": existing["harness"]}
                    if proto.can_communicate_fence(caller_fence, prev_fence):
                        holder["cwd"] = existing["cwd"]
                        holder["name"] = existing["name"]
                    raise IntercomError(
                        "E_SESSION_HELD",
                        f"Session {sid} is currently held by a live process",
                        extra={"holder": holder},
                    )
                if (
                    not allow_same_pid_takeover
                    and prev_connected
                    and is_pid_alive_fn(prev_pid)
                ):
                    holder = {"pid": prev_pid}
                    if proto.can_communicate_fence(caller_fence, prev_fence):
                        holder["cwd"] = existing["cwd"]
                    raise IntercomError(
                        "E_SESSION_HELD",
                        f"Session {sid} is already held",
                        extra={"holder": holder},
                    )

                existing_ws: List[str] = []
                try:
                    existing_ws = json.loads(existing["workspace_paths_json"] or "[]")
                except Exception:
                    existing_ws = []
                merged_ws = sorted(set(existing_ws).union(norm_ws))
                ws_fence = proto.classify_privacy_fence(norm_cwd, merged_ws)
                # Sticky one-way fence latch: never clears an existing fence
                eff_fence = proto.merge_privacy_fences(prev_fence, ws_fence)

                existing_meta: Dict[str, Any] = {}
                try:
                    existing_meta = json.loads(existing["meta_json"] or "{}")
                except Exception:
                    existing_meta = {}
                if meta:
                    existing_meta.update(meta)

                eff_name = name if name is not None else existing["name"]
                if not eff_name:
                    eff_name = proto.default_session_name(norm_cwd, repo_root, git_branch)
                eff_model = model if model is not None else existing["model"]
                eff_perm = (
                    permission_mode
                    if permission_mode is not None
                    else existing["permission_mode"]
                )
                eff_policy = inbound_policy or existing["inbound_policy"]
                # The owner gate reads this column, so a registered agent cannot relabel itself.
                eff_harness = harness if existing["harness"] == "other" else existing["harness"]
                eff_tier = delivery_tier
                if (
                    prev_connected and existing["delivery_tier"] == "push"
                    and not connected
                    and delivery_tier == "hook"
                ):
                    eff_tier = "push"
                eff_scope = existing["scope_id"] if scope_id is _UNSET else scope_id
                eff_connected = int(status != "disconnected" and (connected or (prev_connected and prev_pid == pid)))
                # Only rotate endpoint_epoch when establishing a new connected endpoint
                # or replacing a disconnected session; ordinary hook refreshes keep epoch
                # intact so subscriber disconnect cleanup still matches.
                eff_epoch = (
                    epoch
                    if (connected or not prev_connected or existing["status"] == "disconnected")
                    else existing["endpoint_epoch"]
                )
                eff_token = (
                    proto.new_session_token()
                    if prev_pid != pid
                    else (existing["session_token"] or proto.new_session_token())
                )
                self.conn.execute(
                    """
                    UPDATE sessions SET
                        ref=?, harness=?, name=?, cwd=?, repo_root=?, git_branch=?,
                        model=?, pid=?, peer_uid=?, status=?, status_detail=?,
                        permission_mode=?, inbound_policy=?, delivery_tier=?,
                        privacy_fence=?, scope_id=?, endpoint_epoch=?, last_claimed_hop_chain_json=?,
                        connected=?, last_seen_ms=?, disconnected_at_ms=?,
                        workspace_paths_json=?, session_token=?, meta_json=?
                    WHERE session_id=?
                    """,
                    (
                        ref,
                        eff_harness,
                        eff_name,
                        norm_cwd,
                        repo_root,
                        git_branch,
                        eff_model,
                        pid,
                        peer_uid,
                        status,
                        status_detail,
                        eff_perm,
                        eff_policy,
                        eff_tier,
                        eff_fence,
                        eff_scope,
                        eff_epoch,
                        existing["last_claimed_hop_chain_json"]
                        if (prev_fence, existing["scope_id"]) == (eff_fence, eff_scope) else "[]",
                        eff_connected,
                        # A bridge that reconnects to an idle session is not activity.
                        existing["last_seen_ms"] if connected and prev_pid == pid and
                        status == existing["status"] == "idle" else ts,
                        ts if status == "disconnected" else None,
                        json.dumps(merged_ws, separators=(",", ":")),
                        eff_token,
                        json.dumps(existing_meta, separators=(",", ":")),
                        sid,
                    ),
                )
            else:
                eff_scope = None if scope_id is _UNSET else scope_id
                eff_token = proto.new_session_token()
                eff_name = name if (name is not None and name.strip()) else proto.default_session_name(
                    norm_cwd, repo_root, git_branch
                )
                self.conn.execute(
                    """
                    INSERT INTO sessions (
                        session_id, ref, harness, name, cwd, repo_root, git_branch,
                        model, pid, peer_uid, status, status_detail, permission_mode,
                        inbound_policy, delivery_tier, privacy_fence, scope_id,
                        endpoint_epoch, connected, started_at_ms, last_seen_ms, disconnected_at_ms,
                        workspace_paths_json, session_token, meta_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        sid,
                        ref,
                        harness,
                        eff_name,
                        norm_cwd,
                        repo_root,
                        git_branch,
                        model,
                        pid,
                        peer_uid,
                        status,
                        status_detail,
                        permission_mode,
                        inbound_policy or "allow",
                        delivery_tier,
                        caller_fence,
                        eff_scope,
                        epoch,
                        1 if connected else 0,
                        ts,
                        ts,
                        ts if status == "disconnected" else None,
                        json.dumps(sorted(set(norm_ws)), separators=(",", ":")),
                        eff_token,
                        json.dumps(meta or {}, separators=(",", ":")),
                    ),
                )
            row = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (sid,)
            ).fetchone()
            self._commit()
            return _row_to_session(row, include_token=True)
        except Exception:
            self._rollback()
            raise

    def get_session(
        self, session_id: str, include_token: bool = False
    ) -> Optional[Dict[str, Any]]:
        row = self.conn.execute(
            "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
        ).fetchone()
        return _row_to_session(row, include_token=include_token) if row else None

    def mark_disconnected(
        self,
        session_id: str,
        keep_status_if_hook: bool = False,
        expected_epoch: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        self._begin()
        try:
            ts = proto.now_ms()
            row = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if not row:
                self._commit()
                return None
            if expected_epoch and row["endpoint_epoch"] != expected_epoch:
                # Stale subscriber unregister must not tear down a replacement session
                self._commit()
                return None
            if keep_status_if_hook and row["delivery_tier"] in ("hook", "daemon-wake"):
                self.conn.execute(
                    "UPDATE sessions SET connected=0, last_seen_ms=? WHERE session_id=?",
                    (ts, session_id),
                )
            else:
                self.conn.execute(
                    """
                    UPDATE sessions
                    SET connected=0, status='disconnected', disconnected_at_ms=?, last_seen_ms=?
                    WHERE session_id=?
                    """,
                    (ts, ts, session_id),
                )
            updated = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            self._commit()
            return _row_to_session(updated)
        except Exception:
            self._rollback()
            raise

    def update_presence(
        self,
        session_id: str,
        status: Optional[str] = None,
        status_detail: Optional[str] = None,
        name: Optional[str] = None,
        model: Optional[str] = None,
        cwd: Optional[str] = None,
        permission_mode: Optional[str] = None,
        inbound_policy: Optional[str] = None,
        delivery_tier: Optional[str] = None,
        connected: Optional[bool] = None,
        meta_patch: Optional[Dict[str, Any]] = None,
        repo_root: Any = _UNSET,
        git_branch: Any = _UNSET,
        fence_paths: Sequence[str] = (),
    ) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        """Update session fields and pop any idle_watches if transitioning to idle.

        `fence_paths` are folders a subagent works in: with `cwd` they add their fences and are not stored.
        """
        norm_cwd = proto.normalize_path(cwd) if cwd is not None else None
        if norm_cwd is not None and (repo_root is _UNSET or git_branch is _UNSET):
            r_root, r_branch = proto.resolve_git_info(norm_cwd)
            if repo_root is _UNSET:
                repo_root = r_root
            if git_branch is _UNSET:
                git_branch = r_branch

        self._begin()
        try:
            ts = proto.now_ms()
            row = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if not row:
                raise IntercomError("E_SESSION_NOT_FOUND", f"Unknown session: {session_id}")
            # A new title alone is not activity, and the peer list shows this column as an age.
            only_meta = meta_patch and all(v is None for v in (
                status, status_detail, name, model, cwd, permission_mode, inbound_policy, delivery_tier, connected))
            sets: List[str] = ["last_seen_ms = ?"]
            params: List[Any] = [row["last_seen_ms"] if only_meta else ts]

            if status is not None and status in proto.VALID_STATUSES:
                sets.append("status = ?")
                params.append(status)
                if status != "disconnected":
                    sets.append("disconnected_at_ms = NULL")
                else:
                    sets.extend(["disconnected_at_ms = ?", "connected = 0"])
                    params.append(ts)
            if status_detail is not None:
                sets.append("status_detail = ?")
                params.append(status_detail)
            if name is not None:
                sets.append("name = ?")
                params.append(name.strip() or None)
            if model is not None:
                sets.append("model = ?")
                params.append(model)
            if norm_cwd is not None:
                existing_ws: List[str] = []
                try:
                    existing_ws = json.loads(row["workspace_paths_json"] or "[]")
                except Exception:
                    existing_ws = []
                new_fence = proto.classify_privacy_fence(norm_cwd, [*existing_ws, *fence_paths])
                # Sticky one-way fence latch: never clear an existing fence
                eff_fence = proto.merge_privacy_fences(row["privacy_fence"], new_fence)
                if eff_fence != row["privacy_fence"]:
                    sets.append("last_claimed_hop_chain_json = '[]'")
                sets.extend(["cwd = ?", "repo_root = ?", "git_branch = ?", "privacy_fence = ?"])
                params.extend([norm_cwd, repo_root, git_branch, eff_fence])
            if permission_mode is not None:
                sets.append("permission_mode = ?")
                params.append(permission_mode)
            if inbound_policy is not None and inbound_policy in proto.VALID_INBOUND_POLICIES:
                sets.append("inbound_policy = ?")
                params.append(inbound_policy)
            if delivery_tier is not None and delivery_tier in proto.VALID_DELIVERY_TIERS:
                sets.append("delivery_tier = ?")
                params.append(delivery_tier)
            if connected is not None:
                sets.append("connected = ?")
                params.append(1 if connected else 0)
            if meta_patch:
                try:
                    m = json.loads(row["meta_json"] or "{}")
                except Exception:
                    m = {}
                m.update(meta_patch)
                sets.append("meta_json = ?")
                params.append(json.dumps(m, separators=(",", ":")))

            params.append(session_id)
            self.conn.execute(
                f"UPDATE sessions SET {', '.join(sets)} WHERE session_id = ?", params
            )

            updated = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            fired_watches: List[Dict[str, Any]] = []
            if status == "idle":
                wrows = self.conn.execute(
                    """
                    SELECT w.* FROM idle_watches w
                    JOIN messages m ON m.message_id = w.orig_msg_id
                    JOIN sessions s ON s.session_id = w.target_session
                    JOIN sessions watcher ON watcher.session_id = w.watcher_session
                    WHERE w.target_session = ? AND w.fired_at_ms IS NULL
                      AND m.state NOT IN ('held','cancelled','superseded','expired','refused')
                      AND (m.state IN ('injected','acknowledged') OR m.expires_at_ms > ?) AND m.cancel_requested = 0
                      AND m.sender_fence IS s.privacy_fence AND m.sender_scope IS s.scope_id
                      AND m.sender_fence IS watcher.privacy_fence AND m.sender_scope IS watcher.scope_id
                    """,
                    (session_id, ts),
                ).fetchall()
                for watch in wrows:
                    # Commit each notice with its watch so a restart cannot lose the handoff.
                    try:
                        notice = self.enqueue_message(
                            from_session=session_id, to_session=watch["watcher_session"],
                            text=proto.format_idle_notice(
                                session_id, updated["name"], updated["harness"], watch["orig_msg_id"]
                            ),
                            summary=f"Peer {updated['name'] or session_id[:12]} is now idle",
                            priority="later", hop_chain=[], bypass_loop_breaker=True,
                        )
                    except IntercomError as exc:
                        if exc.code not in ("E_TARGET_REFUSED", "E_TARGET_DISCONNECTED"):
                            raise
                        notice = None
                    self.conn.execute("UPDATE idle_watches SET fired_at_ms=? WHERE id=?", (ts, watch["id"]))
                    if notice:
                        fired_watches.append(dict(watch, notice=notice))
            self._commit()
            return (_row_to_session(updated), fired_watches)
        except Exception:
            self._rollback()
            raise

    def mark_human_turn(self, session_id: str) -> Optional[Dict[str, Any]]:
        self._begin()
        try:
            ts = proto.now_ms()
            row = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if not row:
                self._commit()
                return None
            self.conn.execute(
                """
                UPDATE sessions
                SET human_turn_seq = human_turn_seq + 1,
                    peer_turns_since_human = 0,
                    loop_paused = 0,
                    last_claimed_hop_chain_json = '[]',
                    last_human_turn_ms = ?,
                    last_seen_ms = ?
                WHERE session_id = ?
                """,
                (ts, ts, session_id),
            )
            updated = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            self._commit()
            return _row_to_session(updated)
        except Exception:
            self._rollback()
            raise

    def list_peers(
        self,
        caller_session_id: Optional[str] = None,
        caller_cwd: Optional[str] = None,
        include_disconnected: bool = False,
        repo_only: bool = False,
        harness: Optional[str] = None,
        scope_id: Optional[str] = None,
        caller_repo_root: Any = _UNSET,
        show_titles: bool = False,
    ) -> List[Dict[str, Any]]:
        caller = self.get_session(caller_session_id) if caller_session_id else None
        caller_fence = caller["privacy_fence"] if caller else None
        eff_scope = caller["scope_id"] if caller else scope_id
        caller_repo = caller["repo_root"] if caller else None
        if not caller_repo and caller_repo_root is not _UNSET:
            caller_repo = caller_repo_root
        elif not caller_repo and caller_cwd:
            caller_repo, _ = proto.resolve_git_info(caller_cwd)

        # A one-shot run stays registered (the owner gate and reply routing need its row) but has no next turn.
        clauses: List[str] = ["json_extract(meta_json, '$.headless') IS NULL",
                              "NOT (harness = 'cli' AND status = 'disconnected')"]
        params: List[Any] = []
        if not include_disconnected:
            clauses.append("status != 'disconnected'")
        if eff_scope is None:
            clauses.append("scope_id IS NULL")
        else:
            clauses.append("scope_id = ?")
            params.append(eff_scope)
        if caller_fence is None:
            clauses.append("privacy_fence IS NULL")
        else:
            clauses.append("privacy_fence = ?")
            params.append(caller_fence)
        if harness:
            clauses.append("harness = ?")
            params.append(harness)
        if repo_only and not caller_repo:
            return []
        if repo_only:
            clauses.append("repo_root = ?")
            params.append(caller_repo)

        rows = self.conn.execute(
            f"SELECT * FROM sessions WHERE {' AND '.join(clauses)} "
            "ORDER BY status = 'disconnected', last_seen_ms DESC", params
        ).fetchall()
        peers = [_row_to_session(r) for r in rows]
        if not show_titles:
            for peer in peers:
                peer["meta"].pop("title", None)
        return peers

    def resolve_target(
        self,
        query: str,
        caller_session_id: Optional[str] = None,
        caller_cwd: Optional[str] = None,
        scope_id: Optional[str] = None,
        allow_disconnected: bool = True,
        show_titles: bool = False,
    ) -> Dict[str, Any]:
        q = (query or "").strip()
        if not q:
            raise IntercomError("E_INVALID_REQUEST", "Target 'to' is required")

        caller = self.get_session(caller_session_id) if caller_session_id else None
        caller_fence = caller["privacy_fence"] if caller else None
        eff_scope = caller["scope_id"] if caller else scope_id

        # 1. Exact session_id match
        direct = self.conn.execute(
            "SELECT * FROM sessions WHERE session_id = ?", (q,)
        ).fetchone()
        if direct:
            sess = _row_to_session(direct)
            if not proto.can_communicate_fence(caller_fence, sess["privacy_fence"]):
                raise IntercomError(
                    "E_PRIVACY_FENCE",
                    "Cross-session messaging is blocked across privacy fence boundaries.",
                )
            if sess["scope_id"] != eff_scope:
                raise IntercomError("E_TARGET_NOT_FOUND", f"No peer matching {q!r} in scope")
            if not allow_disconnected and sess["status"] == "disconnected":
                raise IntercomError(
                    "E_TARGET_DISCONNECTED", f"Target session {q} is disconnected"
                )
            return sess

        ref_token = None
        if q.endswith("]") and "[" in q:
            idx = q.rfind("[")
            cand_ref = q[idx + 1 : -1].strip().lower()
            if len(cand_ref) == 6 and all(c in "0123456789abcdef" for c in cand_ref):
                ref_token = cand_ref

        harness_filter = None
        q_rem = q
        if ":" in q and not ref_token:
            h_cand, rest = q.split(":", 1)
            if h_cand.lower() in proto.VALID_HARNESSES and rest.strip():
                harness_filter = h_cand.lower()
                q_rem = rest.strip()

        def pick_unique(matches: List[Dict[str, Any]], label: str) -> Optional[Dict[str, Any]]:
            if not matches:
                return None
            live = [m for m in matches if m["status"] != "disconnected"]
            cand = live if live else matches
            if len(cand) == 1:
                return cand[0]
            choices = []
            for m in cand[:6]:
                meta = m.get("meta")
                title = show_titles and (meta if meta is not None else json.loads(m["meta_json"] or "{}")).get("title")
                choices.append(f"{m.get('name') or m['session_id'][:12]} [{m['ref']}] ({m['harness']})"
                               + (f" {str(title)[:60]!r}" if title else ""))
            if len(cand) > 6:
                choices.append(f"+{len(cand) - 6} more")
            raise IntercomError(
                "E_AMBIGUOUS_TARGET",
                f"Ambiguous target {label!r}; matches: {', '.join(choices)}. Disambiguate using 'name [ref]'.",
                extra={"matches": choices},
            )

        ql = q_rem.lower()
        if not ref_token and len(ql) == 6 and all(c in "0123456789abcdef" for c in ql):
            ref_token = ql
        if ref_token:
            rows = self.conn.execute(
                """
                SELECT * FROM sessions
                WHERE ref=? COLLATE NOCASE AND privacy_fence IS ? AND scope_id IS ?
                  AND session_id IS NOT ? AND (? OR status!='disconnected')
                  AND (? IS NULL OR harness=?)
                ORDER BY last_seen_ms DESC
                """,
                (ref_token, caller_fence, eff_scope, caller_session_id,
                 allow_disconnected, harness_filter, harness_filter),
            )
            hit = pick_unique([_row_to_session(row) for row in rows], q)
            if hit:
                return hit

        # Preserve Unicode case matching without decoding every peer's workspace and metadata.
        candidates = self.conn.execute(
            """
            SELECT session_id, name, harness, status, ref, meta_json FROM sessions
            WHERE privacy_fence IS ? AND scope_id IS ? AND session_id IS NOT ?
              AND json_extract(meta_json, '$.headless') IS NULL
              AND (? OR status!='disconnected') AND (? IS NULL OR harness=?)
            ORDER BY last_seen_ms DESC
            """,
            (caller_fence, eff_scope, caller_session_id, allow_disconnected, harness_filter, harness_filter),
        )
        filtered = [dict(row) for row in candidates]
        hit = pick_unique([p for p in filtered if (p["name"] or "").lower() == ql], q)
        if not hit:
            hit = pick_unique([p for p in filtered if p["session_id"].lower().startswith(ql)], q)
        if not hit:
            hit = pick_unique([p for p in filtered if (p["name"] or "").lower().startswith(ql)], q)
        if not hit and not harness_filter and ql in proto.VALID_HARNESSES:
            hit = pick_unique(
                [p for p in filtered if p["harness"] == ql and p["status"] != "disconnected"], q
            )
        if hit:
            session = self.get_session(hit["session_id"])
            if session and session["privacy_fence"] == caller_fence and session["scope_id"] == eff_scope:
                return session

        raise IntercomError("E_TARGET_NOT_FOUND", f"No peer matching {q!r}")

    # ------------------------------------------------------------------
    # Messages, Guards, Delivery Claims & Rollbacks
    # ------------------------------------------------------------------

    @contextmanager
    def _enqueue_transaction(self) -> Iterator[None]:
        if self.conn.in_transaction:
            self.conn.execute("SAVEPOINT enqueue")
            try:
                yield
            except Exception:
                self.conn.execute("ROLLBACK TO enqueue")
                raise
            finally:
                self.conn.execute("RELEASE enqueue")
            return
        self._begin()
        try:
            yield
            self._commit()
        except Exception:
            self._rollback()
            raise

    def _record_exchange(
        self, sender: sqlite3.Row, peer: sqlite3.Row, ts: int, receipt_id: int,
        answering: bool, watches_idle: bool,
    ) -> None:
        sid, dest = sender["session_id"], peer["session_id"]
        since = max(sender["started_at_ms"], peer["started_at_ms"])
        previous = self.conn.execute(
            "SELECT turns, last_receipt FROM peer_exchanges WHERE sender=? AND peer=? AND last_send_ms>?",
            (sid, dest, ts - proto.PEER_QUIET_MS),
        ).fetchone()
        turns, after = previous if previous else (0, 0)
        after = max(after, sender["exchange_reset_receipt"], peer["exchange_reset_receipt"])
        if turns >= self.max_peer_turns and not answering:
            raise IntercomError(
                "E_LOOP_PAUSED",
                f"Paused after {self.max_peer_turns} autonomous returns to {peer['ref']}. "
                "A human prompt in either session or 30 minutes of quiet resumes this exchange. "
                "Other peers and answers to open questions remain available.",
            )

        # Receipt IDs order same-millisecond sends. An ask answer can arrive by direct ACK
        # without an inbox claim. Count a new delivery once, even across a burst of sends.
        received = self.conn.execute(
            """
            SELECT 1 FROM receipts r JOIN messages m ON m.message_id=r.message_id
            WHERE r.id>? AND r.created_at_ms>=? AND r.created_at_ms>? AND r.session_id=?
              AND r.status IN ('injected','acknowledged') AND m.from_session=? AND m.to_session=?
              AND m.sender_fence IS ? AND m.sender_scope IS ?
              AND m.state IN ('injected','acknowledged') AND m.pending_delivery IS NULL
              AND (r.status='injected' OR (r.status='acknowledged' AND m.injected_at_ms IS NULL))
              AND (m.hop_chain_json!='[]' OR ?)
            LIMIT 1
            """,
            (after, since, ts - proto.PEER_QUIET_MS, sid, dest, sid, sender["privacy_fence"], sender["scope_id"], watches_idle),
        ).fetchone()
        self.conn.execute(
            """INSERT OR REPLACE INTO peer_exchanges(sender, peer, turns, last_receipt, last_send_ms)
               VALUES (?, ?, ?, ?, ?)""",
            (sid, dest, turns + int(received is not None), receipt_id, ts),
        )

    def delivery_message(self, row: sqlite3.Row) -> Dict[str, Any]:
        msg = _row_to_message(row)
        if msg["expects_reply"]:
            msg["expects_reply"] = self.ask_is_open(msg["message_id"])
            if not msg["expects_reply"]:
                msg["ask_expired"] = self.ask_is_open(msg["message_id"], lapsed=True)
        return msg

    def ask_is_open(self, message_id: str, lapsed: bool = False) -> bool:
        """True while the asker waits; with `lapsed`, True once it stopped waiting without withdrawing."""
        state = "(a.status='expired' OR (a.status='open' AND a.expires_at_ms<=?))" if lapsed else (
            "a.status='open' AND a.expires_at_ms>?")
        return self.conn.execute(
            f"""SELECT 1 FROM ask_edges a JOIN messages m ON a.message_id=m.message_id
               JOIN sessions s ON s.session_id=a.from_session
               JOIN sessions t ON t.session_id=a.to_session
               WHERE a.message_id=? AND {state}
                 AND m.sender_fence IS s.privacy_fence AND m.sender_scope IS s.scope_id
                 AND m.sender_fence IS t.privacy_fence AND m.sender_scope IS t.scope_id""",
            (message_id, proto.now_ms()),
        ).fetchone() is not None

    def _inherited_chain(self, sender: Dict[str, Any], dest: str) -> List[str]:
        chain = sender["last_claimed_hop_chain"]
        if not chain or chain[-1] == dest:
            return []
        if len(chain) == 1:
            return list(chain)

        # One claim may combine direct requests with relays from other peers.
        rows = self.conn.execute(
            """SELECT claim_batch, hop_chain_json FROM messages
               WHERE to_session=? AND claim_turn=? AND claim_batch IS NOT NULL
                 AND claimed_at_ms>=? AND sender_fence IS ? AND sender_scope IS ?
                 AND hop_chain_json!='[]'
               ORDER BY abs(claim_batch) DESC LIMIT 50""",
            (sender["session_id"], sender["human_turn_seq"], sender["started_at_ms"],
             sender["privacy_fence"], sender["scope_id"]),
        ).fetchall()
        for row in rows:
            if row["claim_batch"] != rows[0]["claim_batch"]:
                break
            path = json.loads(row["hop_chain_json"])
            if path[-1] == dest:
                return []
            if dest in path:
                chain = path
        return list(chain)

    def enqueue_message(
        self,
        from_session: str,
        to_session: str,
        text: str,
        summary: Optional[str] = None,
        priority: str = "next",
        expects_reply: bool = False,
        reply_to: Optional[str] = None,
        no_wake: bool = False,
        supersedes: Optional[str] = None,
        message_id: Optional[str] = None,
        hop_chain: Optional[Sequence[str]] = None,
        attachments: Optional[Any] = None,
        notify_when_idle: bool = False,
        ask_timeout_ms: int = proto.DEFAULT_ASK_TIMEOUT_MS,
        from_name_fallback: Optional[str] = None,
        bypass_loop_breaker: bool = False,
    ) -> Dict[str, Any]:
        if not isinstance(text, str) or not text.strip():
            raise IntercomError("E_INVALID_REQUEST", "Message text must be non-empty")
        if len(text) > proto.MAX_TEXT_CHARS or len(text.encode("utf-8", "replace")) > proto.MAX_TEXT_BYTES:
            raise IntercomError(
                "E_PAYLOAD_TOO_LARGE",
                f"Message exceeds {proto.MAX_TEXT_BYTES} UTF-8 bytes",
            )
        if priority not in proto.VALID_PRIORITIES:
            raise IntercomError(
                "E_INVALID_REQUEST",
                f"Invalid priority {priority!r}; expected now, next, or later",
            )
        if from_session == to_session:
            raise IntercomError("E_SELF_SEND", "Cannot send an intercom message to yourself")

        for key in (from_session, to_session, message_id, reply_to, supersedes):
            if key is not None:
                _validate_identifier(key)
        msg_id = (message_id or "").strip() or proto.new_id("msg_")
        fp = proto.message_fingerprint(
            to_session=to_session,
            text=text,
            summary=summary,
            priority=priority,
            reply_to=reply_to,
            expects_reply=expects_reply,
            no_wake=no_wake,
            supersedes=supersedes,
            attachments=attachments,
            notify_when_idle=notify_when_idle,
            hop_chain=hop_chain,
        )

        with self._enqueue_transaction():
            ts = proto.now_ms()
            sender_row = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (from_session,)
            ).fetchone()
            target_row = self.conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (to_session,)
            ).fetchone()
            if not target_row:
                raise IntercomError("E_TARGET_NOT_FOUND", f"Unknown target session {to_session}")

            if not sender_row:
                raise IntercomError(
                    "E_SESSION_NOT_FOUND",
                    "Sender has no return mailbox. Register this session before sending. No message was sent.",
                )
            sender = _row_to_session(sender_row)
            target = _row_to_session(target_row)

            sender_fence = sender["privacy_fence"]
            if not proto.can_communicate_fence(sender_fence, target["privacy_fence"]):
                raise IntercomError(
                    "E_PRIVACY_FENCE",
                    "Cross-session messaging is blocked across privacy fence boundaries.",
                )

            if sender["scope_id"] != target["scope_id"]:
                raise IntercomError(
                    "E_TARGET_NOT_FOUND",
                    f"Target session {to_session} is not in caller's scope",
                )

            sender_scope = sender["scope_id"]
            # 1. Idempotency check on (from_session, message_id)
            existing_msg = self.conn.execute(
                "SELECT * FROM messages WHERE message_id = ?", (msg_id,)
            ).fetchone()
            if existing_msg is not None:
                if (
                    existing_msg["from_session"] == from_session
                    and existing_msg["fingerprint"] == fp
                ):
                    _check_provenance(existing_msg, sender_fence, sender_scope)
                    return {
                        "message": _row_to_message(existing_msg),
                        "target": target,
                        "replayed": True,
                        "demoted": "late_reply" if existing_msg["late_reply_to"] else None,
                        "superseded_matched": None,
                    }
                raise IntercomError(
                    "E_MESSAGE_ID_REUSE",
                    f"message_id {msg_id!r} was already used with a different payload",
                )
            # A later reply can outlive its original ask across the retention cutoff.
            if message_id and self.conn.execute(
                "SELECT 1 FROM messages WHERE reply_to = ? LIMIT 1", (msg_id,)
            ).fetchone():
                raise IntercomError("E_MESSAGE_ID_REUSE", "Message ID still has a retained reply")
            if target["harness"] == "cli" and target["status"] == "disconnected":
                raise IntercomError(
                    "E_TARGET_DISCONNECTED",
                    "Not sent: that was a one-off command-line sender. Its mailbox is closed and nobody can read a reply.",
                )

            # 2. Verify whether reply_to matches a REAL open ask_edge BEFORE policy / loop checks
            effective_reply_to = reply_to
            late_reply_to: Optional[str] = None
            demoted: Optional[str] = None
            is_valid_open_reply = False

            if effective_reply_to:
                edge = self.conn.execute(
                    """
                    SELECT m.from_session, m.to_session, m.state, m.sender_fence, m.sender_scope,
                           a.status, a.expires_at_ms
                    FROM messages m LEFT JOIN ask_edges a ON a.message_id = m.message_id
                    WHERE m.message_id = ?
                    """,
                    (effective_reply_to,),
                ).fetchone()
                if edge:
                    if edge["to_session"] != from_session or edge["from_session"] != to_session:
                        raise IntercomError("E_REPLY_TARGET", "Reply must reverse the original endpoints")
                    _check_provenance(edge, sender_fence, sender_scope)
                    if edge["state"] == "held":
                        raise IntercomError("E_INVALID_STATE", "Cannot reply before owner approval")
                if (
                    edge
                    and edge["state"] in ("queued", "socket_delivered", "injected", "acknowledged")
                    and edge["status"] == "open"
                    and int(edge["expires_at_ms"]) > ts
                ):
                    is_valid_open_reply = True
                elif not edge or edge["status"]:
                    # A known message that never asked for a reply keeps its plain reply_to link.
                    late_reply_to = effective_reply_to
                    effective_reply_to = None
                    demoted = "late_reply"

            # 3. Inbound policy check on target (valid replies to target's own open ask bypass refuse/hold)
            if target["inbound_policy"] == "refuse" and not is_valid_open_reply:
                raise IntercomError(
                    "E_TARGET_REFUSED",
                    f"Target session {target.get('name') or to_session} refuses inbound cross-session messages.",
                )

            if expects_reply:
                if target["status"] == "disconnected":
                    raise IntercomError(
                        "E_TARGET_DISCONNECTED",
                        "Cannot ask a disconnected session; use send to queue in mailbox.",
                    )
                cycle = self.conn.execute(
                    """
                    WITH RECURSIVE waiting_for(sid) AS (
                        VALUES (?)
                        UNION
                        SELECT a.to_session FROM waiting_for w
                        JOIN ask_edges a ON a.from_session=w.sid
                        JOIN messages m ON m.message_id=a.message_id
                        JOIN sessions s ON s.session_id=a.from_session
                        JOIN sessions t ON t.session_id=a.to_session
                        WHERE a.status='open' AND a.expires_at_ms>?
                          AND m.state IN ('held','queued','socket_delivered','injected','acknowledged')
                          AND m.sender_fence IS ? AND m.sender_scope IS ?
                          AND s.privacy_fence IS m.sender_fence AND s.scope_id IS m.sender_scope
                          AND t.privacy_fence IS m.sender_fence AND t.scope_id IS m.sender_scope
                    )
                    SELECT 1 FROM waiting_for WHERE sid=? LIMIT 1
                    """,
                    (to_session, ts, sender_fence, sender_scope, from_session),
                ).fetchone()
                if cycle and from_session != to_session:
                    raise IntercomError(
                        "E_MUTUAL_ASK",
                        "This question would create a cycle of waiting sessions. "
                        "Answer outstanding questions or send a message without waiting.",
                    )

            chain = [str(x).strip() for x in (hop_chain or ()) if x and str(x).strip()]
            if not chain and not is_valid_open_reply and not bypass_loop_breaker:
                chain = self._inherited_chain(sender, to_session)
            # Only broker-generated idle notices have no relay path.
            if not bypass_loop_breaker and (not chain or chain[-1] != from_session):
                chain.append(from_session)
            # An inherited path is only a guess from the last mail read. It counts toward the depth
            # limit, which stops a real ring, but cannot refuse a peer the sender may simply know.
            if hop_chain and to_session in chain:
                raise IntercomError(
                    "E_HOP_CYCLE", "Not sent: the supplied hop_chain already includes this peer (hop-chain cycle)."
                )
            if len(chain) > proto.MAX_HOP_DEPTH:
                raise IntercomError(
                    "E_HOP_DEPTH",
                    f"Not sent: this message was relayed through {proto.MAX_HOP_DEPTH} sessions with no human turn. "
                    "A human prompt in this session clears it.",
                )

            # Duplicate suppression (consecutive identical message within 10s)
            dup = self.conn.execute(
                """
                SELECT message_id FROM messages
                WHERE from_session = ? AND to_session = ? AND fingerprint = ?
                  AND created_at_ms >= ? AND state NOT IN ('cancelled', 'refused', 'expired','superseded')
                  AND sender_fence IS ? AND sender_scope IS ?
                LIMIT 1
                """,
                (from_session, to_session, fp, ts - proto.DUPLICATE_WINDOW_MS, sender_fence, sender_scope),
            ).fetchone()
            if dup is not None:
                raise IntercomError(
                    "E_DUPLICATE_SUPPRESSED",
                    f"Duplicate message to {to_session} suppressed within {proto.DUPLICATE_WINDOW_MS}ms (original: {dup['message_id']}).",
                )

            if is_valid_open_reply and effective_reply_to:
                self.conn.execute(
                    "UPDATE ask_edges SET status = 'answered' WHERE message_id = ?",
                    (effective_reply_to,),
                )

            # Supersedes handling (only same sender -> target; settle open ask_edges transactionally)
            superseded_matched = False
            if supersedes:
                cur_sup = self.conn.execute(
                    """
                    UPDATE messages
                    SET state = 'superseded', detail = ?
                    WHERE message_id = ? AND from_session = ? AND to_session = ?
                      AND sender_fence IS ? AND sender_scope IS ?
                      AND state IN ('queued', 'held', 'socket_delivered')
                    """,
                    (f"superseded by {msg_id}", supersedes, from_session, to_session, sender_fence, sender_scope),
                )
                superseded_matched = cur_sup.rowcount > 0
                if superseded_matched:
                    self._add_receipt(supersedes, to_session, "superseded", f"superseded by {msg_id}", ts)

            # Initial state (valid open-ask replies bypass hold so ask() doesn't hang)
            init_state = (
                "held"
                if (target["inbound_policy"] == "hold" and not is_valid_open_reply)
                else "queued"
            )
            from_harness = sender["harness"]
            from_name = (
                sender["name"]
                or from_name_fallback
                or from_session[:12]
            )
            from_mode = sender["permission_mode"] or "unknown"

            self.conn.execute(
                """
                INSERT INTO messages (
                    message_id, from_session, from_harness, from_name, from_mode,
                    to_session, priority, summary, text, attachments_json,
                    hop_chain_json, expects_reply, reply_to, late_reply_to,
                    no_wake, supersedes, fingerprint, state, created_at_ms,
                    expires_at_ms, sender_fence, sender_scope
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    msg_id,
                    from_session,
                    from_harness,
                    from_name,
                    from_mode,
                    to_session,
                    priority,
                    summary,
                    text,
                    json.dumps(attachments) if attachments is not None else None,
                    json.dumps(chain),
                    1 if expects_reply else 0,
                    effective_reply_to,
                    late_reply_to,
                    1 if no_wake else 0,
                    supersedes,
                    fp,
                    init_state,
                    ts,
                    ts + proto.MAILBOX_TTL_MS,
                    sender_fence,
                    sender_scope,
                ),
            )
            initial = self.conn.execute(
                "INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms) VALUES (?, ?, ?, ?, ?)",
                (msg_id, to_session, init_state, None, ts),
            )
            if not bypass_loop_breaker and init_state != "held":
                self._record_exchange(
                    sender_row, target_row, ts, initial.lastrowid, is_valid_open_reply and not expects_reply, notify_when_idle,
                )

            if expects_reply:
                clamped_timeout = max(1_000, min(int(ask_timeout_ms), proto.MAX_ASK_TIMEOUT_MS))
                self.conn.execute(
                    """
                    INSERT OR REPLACE INTO ask_edges (message_id, from_session, to_session, created_at_ms, expires_at_ms, status)
                    VALUES (?, ?, ?, ?, ?, 'open')
                    """,
                    (msg_id, from_session, to_session, ts, ts + clamped_timeout),
                )

            if notify_when_idle:
                self.conn.execute(
                    """
                    INSERT OR IGNORE INTO idle_watches (watcher_session, target_session, orig_msg_id, created_at_ms)
                    VALUES (?, ?, ?, ?)
                    """,
                    (from_session, to_session, msg_id, ts),
                )

            msg_row = self.conn.execute(
                "SELECT * FROM messages WHERE message_id = ?", (msg_id,)
            ).fetchone()
            msg = _row_to_message(msg_row)
            size = _wire_size(msg)
            if size > proto.MAX_CLAIM_RESPONSE_BYTES or any(
                len(str(msg[k])) > 4096 for k in ("from_name", "from_mode", "from_harness")
            ):
                # Very large escaped bodies still fit when the duplicate body is omitted.
                compact_size = size - _wire_size(msg["text"]) + _wire_size(proto.format_inbound_message(msg))
                push_size = size + _wire_size({
                    "name": msg["from_name"], "mode": msg["from_mode"], "harness": msg["from_harness"]
                })
                if max(push_size, compact_size) > proto.MAX_FRAME_BYTES - 8192:
                    raise IntercomError("E_PAYLOAD_TOO_LARGE", "Encoded message exceeds delivery limit")
            return {
                "message": msg,
                "target": target,
                "replayed": False,
                "demoted": demoted,
                "superseded_matched": superseded_matched if supersedes else None,
            }

    def _add_receipt(self, message_id: str, session_id: str, status: str, detail: Optional[str], ts: int) -> None:
        self.conn.execute(
            "INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms) VALUES (?, ?, ?, ?, ?)",
            (message_id, session_id, status, detail, ts),
        )

    def earlier_unread(self, message: Dict[str, Any]) -> Optional[Dict[str, int]]:
        """Mail from this sender to this peer that has waited over ten minutes, or expired unread today."""
        ts = proto.now_ms()
        row = self.conn.execute(
            """SELECT COUNT(*) AS n, SUM(state!='expired') AS waiting,
                      MIN(CASE WHEN state!='expired' THEN created_at_ms END) AS oldest FROM messages
               WHERE to_session=? AND from_session=? AND message_id!=? AND cancel_requested=0
                 AND sender_fence IS ? AND sender_scope IS ? AND created_at_ms<=?
                 AND hop_chain_json!='[]'  -- the broker's own idle notices have no path
                 AND (state IN ('queued','socket_delivered') OR (state='expired' AND expires_at_ms>?))""",
            (message["to_session"], message["from_session"], message["message_id"], message["sender_fence"],
             message["sender_scope"], ts - 600_000, ts - proto.MAILBOX_TTL_MS),
        ).fetchone()
        if not row["n"]:
            return None
        return {"count": int(row["waiting"]), "oldest_ms": row["oldest"], "expired": int(row["n"] - row["waiting"])}

    def claim_inbox(
        self,
        session_id: str,
        priorities: Sequence[str] = ("now", "next", "later"),
        claimer: str = "hook",
        max_count: int = 10,
        message_ids: Optional[Sequence[str]] = None,
        mark_peer_turn: bool = True,
        max_total_bytes: int = proto.MAX_CLAIM_RESPONSE_BYTES,
        pending_delivery: Optional[str] = None,
        wake_only: bool = False,
        include_quiet: bool = False,
    ) -> List[Dict[str, Any]]:
        """Claim the eligible prefix in priority order within the wire budget."""
        prios = [p for p in priorities if p in proto.VALID_PRIORITIES]
        if not prios:
            raise IntercomError("E_INVALID_REQUEST", "No valid priorities supplied")
        params: List[Any] = [session_id, proto.now_ms(), *prios]
        chosen = f"priority IN ({','.join('?' for _ in prios)})"
        if include_quiet:
            chosen = f"({chosen} OR no_wake=1)"
        where = f"""
            to_session = ? AND state IN ('queued', 'socket_delivered')
            AND claimed_at_ms IS NULL AND cancel_requested = 0
            AND expires_at_ms > ? AND {chosen}
        """
        if wake_only:
            where += " AND no_wake=0"
        if message_ids is not None:
            ids = [str(m) for m in message_ids if m]
            where += f" AND message_id IN ({','.join('?' for _ in ids)})" if ids else " AND 0"
            params.extend(ids)
        # Empty hooks need no writer lock. Positive probes are rechecked under BEGIN IMMEDIATE.
        probe = self.conn.execute(
            f"SELECT EXISTS(SELECT 1 FROM messages WHERE {where}) FROM sessions WHERE session_id=?",
            [*params, session_id],
        ).fetchone()
        if probe is None:
            raise IntercomError("E_SESSION_NOT_FOUND", "Unknown inbox")
        if not probe[0]:
            return []
        self._begin()
        try:
            ts = proto.now_ms()
            params[1] = ts
            sess = self.conn.execute(
                "SELECT privacy_fence, scope_id, human_turn_seq FROM sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if not sess:
                raise IntercomError("E_SESSION_NOT_FOUND", "Unknown inbox")
            # Refuse stale mail before LIMIT so it cannot obscure eligible rows.
            self.conn.execute(
                f"""
                INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms)
                SELECT message_id, to_session, 'refused', 'privacy_fence changed before delivery', ? FROM messages
                WHERE {where} AND (sender_fence IS NOT ? OR sender_scope IS NOT ?)
                """,
                [ts, *params, sess["privacy_fence"], sess["scope_id"]],
            )
            self.conn.execute(
                f"""
                UPDATE messages SET state='refused', detail='privacy_fence changed before delivery'
                WHERE {where} AND (sender_fence IS NOT ? OR sender_scope IS NOT ?)
                """,
                [*params, sess["privacy_fence"], sess["scope_id"]],
            )
            rows = self.conn.execute(
                f"""
                SELECT * FROM messages WHERE {where}
                ORDER BY CASE priority WHEN 'now' THEN 0 WHEN 'next' THEN 1 ELSE 2 END,
                         created_at_ms, rowid
                LIMIT ?
                """,
                [*params, max(1, min(int(max_count), 50))],
            )
            selected: List[Dict[str, Any]] = []
            budget_used = 4096
            latest_chain: List[str] = []
            for row in rows:
                msg = self.delivery_message(row)
                msg.update(state="injected", claimed_by=claimer, claimed_at_ms=ts, injected_at_ms=ts)
                # Account for JSON escapes and all metadata, including attachments.
                cost = _wire_size(msg) + _wire_size(proto.format_inbound_message(msg)) + 64
                if selected and budget_used + cost > max_total_bytes:
                    break
                selected.append(msg)
                budget_used += cost
                if len(msg["hop_chain"]) >= len(latest_chain):
                    latest_chain = msg["hop_chain"]
            rows.close()
            if not selected:
                self._commit()
                return []

            # Receipt IDs order same-millisecond batches. Negative IDs don't count as turns.
            batch = None
            for msg in selected:
                receipt = self.conn.execute(
                    "INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms) VALUES (?, ?, 'injected', ?, ?)",
                    (msg["message_id"], session_id, claimer, ts),
                )
                if batch is None:
                    batch = receipt.lastrowid
            self.conn.execute(
                f"""
                UPDATE messages SET state='injected', claimed_by=?, claimed_at_ms=?, injected_at_ms=?,
                                    claim_batch=?, claim_turn=?, pending_delivery=?
                WHERE message_id IN ({','.join('?' for _ in selected)})
                """,
                [claimer, ts, ts, batch if mark_peer_turn else -batch, sess["human_turn_seq"], pending_delivery,
                 *(m["message_id"] for m in selected)],
            )
            self.conn.execute(
                """
                UPDATE sessions
                SET peer_turns_since_human = peer_turns_since_human + ?,
                    last_claimed_hop_chain_json = COALESCE(?, last_claimed_hop_chain_json), last_seen_ms = ?
                WHERE session_id = ?
                """,
                (int(mark_peer_turn), json.dumps(latest_chain) if latest_chain else None, ts, session_id),
            )
            self._commit()
            return selected
        except Exception:
            self._rollback()
            raise

    def finish_delivery(self, delivery_id: str) -> None:
        self.conn.execute("UPDATE messages SET pending_delivery=NULL WHERE pending_delivery=?", (delivery_id,))

    def refresh_privacy_fences(self) -> None:
        """Apply new privacy roots before serving or resuming persisted sessions."""
        self._begin()
        try:
            rows = self.conn.execute(
                "SELECT session_id, cwd, workspace_paths_json, privacy_fence FROM sessions"
            ).fetchall()
            for row in rows:
                paths = json.loads(row["workspace_paths_json"])
                current = proto.classify_privacy_fence(row["cwd"], paths)
                fence = proto.merge_privacy_fences(row["privacy_fence"], current)
                if fence != row["privacy_fence"]:
                    self.conn.execute(
                        "UPDATE sessions SET privacy_fence=?, last_claimed_hop_chain_json='[]' "
                        "WHERE session_id=?",
                        (fence, row["session_id"]),
                    )
                    self.conn.execute(
                        "UPDATE ask_edges SET status='cancelled' WHERE status='open' "
                        "AND (from_session=? OR to_session=?)",
                        (row["session_id"], row["session_id"]),
                    )
            self._commit()
        except Exception:
            self._rollback()
            raise

    def recover_deliveries(self) -> None:
        # Only the broker that owns the startup lock may reclaim unfinished writes.
        batches = self.conn.execute(
            """SELECT pending_delivery, to_session, claimed_by FROM messages
               WHERE pending_delivery IS NOT NULL GROUP BY pending_delivery"""
        ).fetchall()
        for batch in batches:
            delivery_id = batch["pending_delivery"]
            ids = [r[0] for r in self.conn.execute(
                "SELECT message_id FROM messages WHERE pending_delivery=?", (delivery_id,)
            )]
            self.rollback_claim(batch["to_session"], ids, batch["claimed_by"], "broker interrupted during delivery")
            self.finish_delivery(delivery_id)

    def rollback_claim(
        self,
        session_id: str,
        message_ids: Sequence[str],
        expected_claimer: Optional[str] = None,
        detail: Optional[str] = None,
    ) -> int:
        """Roll back failed wake/submit claims back to `queued`, honoring cancel_requested."""
        ids = [str(m) for m in message_ids if m]
        if not ids:
            return 0
        self._begin()
        try:
            ts = proto.now_ms()
            id_ph = ",".join("?" for _ in ids)
            base_params: List[Any] = [session_id, *ids]
            extra = " AND state = 'injected'"
            if expected_claimer == "ask-rpc":
                # An answer the asker's harness dropped goes back to its inbox as ordinary mail.
                extra = " AND state IN ('injected','acknowledged')"
            if expected_claimer:
                extra += " AND claimed_by = ?"
                base_params.append(expected_claimer)

            rows = self.conn.execute(
                f"""
                SELECT message_id, cancel_requested, claim_batch, claim_turn, claimed_at_ms, expires_at_ms
                FROM messages WHERE to_session = ? AND message_id IN ({id_ph}){extra}
                """,
                base_params,
            ).fetchall()
            if not rows:
                self._commit()
                return 0
            self.conn.execute(
                f"""
                UPDATE messages
                SET state = CASE WHEN cancel_requested THEN 'cancelled'
                                 WHEN EXISTS (SELECT 1 FROM messages n WHERE n.supersedes=messages.message_id
                                              AND n.from_session=messages.from_session AND n.to_session=messages.to_session
                                              AND n.sender_fence IS messages.sender_fence
                                              AND n.sender_scope IS messages.sender_scope
                                              AND n.state NOT IN ('held','cancelled','refused','expired')) THEN 'superseded'
                                 WHEN expires_at_ms<=? THEN 'expired' ELSE 'queued' END,
                    detail = CASE WHEN cancel_requested THEN 'cancelled before delivery completed'
                                  WHEN expires_at_ms<=? THEN 'ttl expired' ELSE ? END,
                    claimed_by=NULL, claimed_at_ms=NULL, injected_at_ms=NULL, acked_at_ms=NULL,
                    wake_dispatched_at_ms=NULL, claim_batch=NULL, claim_turn=NULL, pending_delivery=NULL
                WHERE to_session = ? AND message_id IN ({id_ph}){extra}
                """,
                [ts, ts, detail or "claim rolled back", *base_params],
            )
            self.conn.executemany(
                """
                INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms)
                SELECT message_id, to_session, state, detail, ? FROM messages WHERE message_id=?
                """,
                [(ts, r["message_id"]) for r in rows],
            )
            sess = self.conn.execute(
                "SELECT human_turn_seq, started_at_ms, privacy_fence, scope_id FROM sessions WHERE session_id=?",
                (session_id,),
            ).fetchone()
            batches = {
                r["claim_batch"] for r in rows
                if sess and r["claim_turn"] == sess["human_turn_seq"]
                and r["claimed_at_ms"] >= sess["started_at_ms"] and r["claim_batch"] is not None
            }
            if batches:
                # Undo a peer turn only after its last claimed message rolls back.
                remaining = self.conn.execute(
                    """
                    SELECT claim_batch, hop_chain_json, sender_scope, sender_fence FROM messages
                    WHERE to_session=? AND claim_turn=? AND claimed_at_ms>=? AND claim_batch IS NOT NULL
                    ORDER BY abs(claim_batch) DESC,
                             CASE priority WHEN 'now' THEN 0 WHEN 'next' THEN 1 ELSE 2 END DESC,
                             created_at_ms DESC, rowid DESC
                    """,
                    (session_id, sess["human_turn_seq"], sess["started_at_ms"]),
                ).fetchall()
                batches.difference_update(r["claim_batch"] for r in remaining)
                visible = [r for r in remaining if r["sender_fence"] == sess["privacy_fence"]
                           and r["sender_scope"] == sess["scope_id"] and r["hop_chain_json"] != "[]"]
                chain = max((r["hop_chain_json"] for r in visible
                             if r["claim_batch"] == visible[0]["claim_batch"]),
                            key=lambda value: len(json.loads(value)), default="[]")
                self.conn.execute(
                    """
                    UPDATE sessions SET peer_turns_since_human = MAX(0, peer_turns_since_human - ?),
                                        last_claimed_hop_chain_json = ?
                    WHERE session_id = ?
                    """,
                    (sum(batch > 0 for batch in batches), chain, session_id),
                )
            requeued = self.conn.execute(
                f"SELECT COUNT(*) FROM messages WHERE to_session=? AND state='queued' AND message_id IN ({id_ph})",
                [session_id, *(r["message_id"] for r in rows), *([""] * (len(ids) - len(rows)))],
            ).fetchone()[0]
            self._commit()
            return int(requeued)
        except Exception:
            self._rollback()
            raise

    def peek_inbox(
        self,
        session_id: str,
        include_held: bool = False,
        max_count: int = 20,
        queued_only: bool = False,
        wake_only: bool = False,
        priorities: Optional[Sequence[str]] = None,
        undispatched_only: bool = False,
    ) -> List[Dict[str, Any]]:
        states = ["queued"]
        if not queued_only:
            states.append("socket_delivered")
            if include_held and not wake_only:
                states.append("held")
        filters = ""
        params: List[Any] = [session_id, *states, proto.now_ms()]
        if priorities is not None:
            prios = [p for p in priorities if p in proto.VALID_PRIORITIES]
            if not prios:
                return []
            filters = f" AND m.priority IN ({','.join('?' for _ in prios)})"
            params.extend(prios)
        if wake_only:
            filters += " AND m.no_wake = 0"
        if undispatched_only:
            filters += " AND m.wake_dispatched_at_ms IS NULL"
        rows = self.conn.execute(
            f"""
            SELECT {'m.message_id, m.priority' if wake_only else 'm.*'}
            FROM messages m JOIN sessions s ON s.session_id = m.to_session
            WHERE m.to_session = ? AND m.state IN ({','.join('?' for _ in states)})
              AND m.claimed_at_ms IS NULL AND m.cancel_requested = 0 AND m.expires_at_ms > ?
              AND m.sender_fence IS s.privacy_fence AND m.sender_scope IS s.scope_id
              {filters}
            ORDER BY CASE m.priority WHEN 'now' THEN 0 WHEN 'next' THEN 1 ELSE 2 END,
                     m.created_at_ms, m.rowid
            LIMIT ?
            """,
            [*params, max(1, min(int(max_count), 100))],
        )
        if wake_only:
            return [dict(r) for r in rows]
        page = []
        body_bytes = 0
        for row in rows:
            if row["state"] == "held":
                msg = proto.format_held_metadata(dict(row))
            else:
                msg = self.delivery_message(row)
            # Stop fetching large rows once even their bodies exceed the frame budget.
            body_bytes += len(msg["text"].encode("utf-8"))
            if msg.get("attachments") is not None:
                body_bytes += _wire_size(msg["attachments"])
            if page and body_bytes >= proto.MAX_FRAME_BYTES:
                break
            page.append(msg)
        return page

    def unread_count(
        self,
        session_id: Optional[str] = None,
        harness: Optional[str] = None,
        cwd: Optional[str] = None,
    ) -> int:
        if session_id:
            where = "m.to_session = ?"
            params = (session_id,)
        elif harness and cwd:
            where = """
                s.harness = ? AND LOWER(s.cwd) = LOWER(?) AND s.status != 'disconnected'
                AND s.privacy_fence IS NULL AND s.scope_id IS NULL
            """
            params = (harness, proto.normalize_path(cwd))
        else:
            return 0
        row = self.conn.execute(
            f"""
            SELECT COUNT(*) AS n FROM messages m JOIN sessions s ON s.session_id = m.to_session
            WHERE {where} AND m.state IN ('queued', 'socket_delivered', 'held')
              AND m.claimed_at_ms IS NULL AND m.cancel_requested = 0 AND m.expires_at_ms > ?
              AND m.sender_fence IS s.privacy_fence AND m.sender_scope IS s.scope_id
            """,
            (*params, proto.now_ms()),
        ).fetchone()
        return int(row["n"])

    def record_receipt(
        self,
        session_id: str,
        message_id: str,
        status: str,
        detail: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        if status not in proto.VALID_RECEIPT_STATUSES:
            raise IntercomError("E_INVALID_REQUEST", f"Invalid receipt status {status!r}")
        self._begin()
        try:
            ts = proto.now_ms()
            row = self.conn.execute(
                """
                SELECT m.to_session, m.state, m.expires_at_ms,
                       m.sender_fence, m.sender_scope, s.privacy_fence AS target_fence,
                       s.scope_id AS target_scope
                FROM messages m JOIN sessions s ON s.session_id = m.to_session
                WHERE m.message_id = ?
                """,
                (message_id,),
            ).fetchone()
            if not row:
                self._commit()
                return None
            if row["to_session"] != session_id:
                raise IntercomError(
                    "E_FORBIDDEN",
                    "Only the target session may record receipts for this message",
                )
            cur = row["state"]
            if cur == "held":
                raise IntercomError(
                    "E_FORBIDDEN",
                    "Cannot record a delivery receipt on a held message pending owner approval",
                )
            if status != "refused":
                _check_provenance(row, row["target_fence"], row["target_scope"])
            if cur in ("queued", "socket_delivered") and row["expires_at_ms"] <= ts and status != "expired":
                self.conn.execute(
                    "UPDATE messages SET state='expired', detail='ttl expired' WHERE message_id=?", (message_id,)
                )
                self.conn.execute(
                    "INSERT INTO receipts(message_id, session_id, status, detail, created_at_ms) "
                    "VALUES (?, ?, 'expired', 'ttl expired', ?)", (message_id, session_id, ts),
                )
                self._commit()
                raise IntercomError("E_INVALID_STATE", "Message has expired")
            if status == cur and cur != "queued":
                message = self.get_message(message_id)
                self._commit()
                return message
            if (
                cur in ("cancelled", "refused", "superseded", "expired", "acknowledged")
                or status in ("held", "superseded", "cancellation_requested")
                or (cur == "injected" and status in ("socket_delivered", "receiver_received", "queued"))
            ):
                raise IntercomError("E_INVALID_STATE", f"Cannot record {status} after {cur}")
            if status in ("socket_delivered", "receiver_received", "queued") and cur in ("queued", "socket_delivered"):
                self.conn.execute(
                    "UPDATE messages SET state='socket_delivered', delivered_at_ms=?, detail=COALESCE(?, detail) WHERE message_id=?",
                    (ts, detail, message_id),
                )
            elif status == "injected" and cur in ("queued", "socket_delivered"):
                self.conn.execute(
                    "UPDATE messages SET state='injected', claimed_by=COALESCE(claimed_by, ?), claimed_at_ms=COALESCE(claimed_at_ms, ?), injected_at_ms=?, detail=COALESCE(?, detail) WHERE message_id=?",
                    ("receipt", ts, ts, detail, message_id),
                )
            elif status == "acknowledged":
                self.conn.execute(
                    "UPDATE messages SET state='acknowledged', claimed_by=COALESCE(claimed_by, ?), claimed_at_ms=COALESCE(claimed_at_ms, ?), acked_at_ms=?, detail=COALESCE(?, detail) WHERE message_id=?",
                    ("receipt", ts, ts, detail, message_id),
                )
            elif status in ("expired", "cancelled", "refused"):
                self.conn.execute(
                    "UPDATE messages SET state=?, detail=COALESCE(?, detail) WHERE message_id=?",
                    (status, detail, message_id),
                )
            self.conn.execute(
                "INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms) VALUES (?, ?, ?, ?, ?)",
                (message_id, session_id, status, detail, ts),
            )
            updated = self.conn.execute(
                "SELECT * FROM messages WHERE message_id = ?", (message_id,)
            ).fetchone()
            self._commit()
            return _row_to_message(updated)
        except Exception:
            self._rollback()
            raise

    def resolve_held(self, session_id: str, message_id: str, approve: bool) -> Dict[str, Any]:
        self._begin()
        try:
            ts = proto.now_ms()
            row = self.conn.execute(
                "SELECT * FROM messages WHERE message_id = ? AND to_session = ?",
                (message_id, session_id),
            ).fetchone()
            if not row:
                raise IntercomError("E_MESSAGE_NOT_FOUND", f"No held message {message_id}")
            if row["state"] != "held":
                raise IntercomError(
                    "E_INVALID_STATE",
                    f"Message {message_id} is in state {row['state']!r}, not 'held'",
                )
            target = self.get_session(session_id)
            if target is None:
                raise IntercomError("E_SESSION_NOT_FOUND", "Unknown recipient")
            _check_provenance(row, target["privacy_fence"], target["scope_id"])
            if row["expires_at_ms"] <= ts:
                self.conn.execute(
                    "UPDATE messages SET state='expired', detail='ttl expired' WHERE message_id=?",
                    (message_id,),
                )
                self._add_receipt(message_id, session_id, "expired", "ttl expired", ts)
                self._commit()
                raise IntercomError("E_INVALID_STATE", "Held message has expired")
            new_state = "queued" if approve else "refused"
            self.conn.execute(
                "UPDATE messages SET state = ?, detail = ? WHERE message_id = ?",
                (new_state, "owner approved" if approve else "owner rejected", message_id),
            )
            self.conn.execute(
                "INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms) VALUES (?, ?, ?, ?, ?)",
                (message_id, session_id, new_state, "owner decision", ts),
            )
            if not approve:
                self._commit()
                return {
                    "message_id": message_id,
                    "from_session": row["from_session"],
                    "to_session": row["to_session"],
                    "sender_fence": row["sender_fence"],
                    "sender_scope": row["sender_scope"],
                    "expects_reply": bool(row["expects_reply"]),
                    "state": new_state,
                }
            updated = self.conn.execute(
                "SELECT * FROM messages WHERE message_id = ?", (message_id,)
            ).fetchone()
            self._commit()
            return self.delivery_message(updated)
        except Exception:
            self._rollback()
            raise

    def cancel_message(self, from_session: str, message_id: str) -> Dict[str, Any]:
        self._begin()
        try:
            ts = proto.now_ms()
            row = self.conn.execute(
                "SELECT * FROM messages WHERE message_id = ?", (message_id,)
            ).fetchone()
            if not row:
                raise IntercomError("E_MESSAGE_NOT_FOUND", f"Unknown message {message_id}")
            if row["from_session"] != from_session:
                raise IntercomError("E_FORBIDDEN", "Only the sender may cancel a message")
            sender = self.get_session(from_session)
            _check_provenance(
                row, sender["privacy_fence"] if sender else None, sender["scope_id"] if sender else None
            )
            already_injected = row["state"] in ("injected", "acknowledged")
            if row["cancel_requested"] or row["state"] == "cancelled":
                self._commit()
                return {"message": _row_to_message(row), "already_injected": already_injected}
            if row["state"] in ("superseded", "expired", "refused"):
                raise IntercomError("E_INVALID_STATE", "Message is already closed")
            if already_injected:
                self.conn.execute(
                    "UPDATE messages SET cancel_requested=1, detail='cancellation requested by sender' WHERE message_id=?",
                    (message_id,),
                )
            else:
                self.conn.execute(
                    "UPDATE messages SET state='cancelled', cancel_requested=1, detail='cancelled by sender' WHERE message_id=?",
                    (message_id,),
                )
            self.conn.execute(
                "UPDATE ask_edges SET status='cancelled' WHERE message_id=? AND status='open'",
                (message_id,),
            )
            self.conn.execute(
                "INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms) VALUES (?, ?, ?, ?, ?)",
                (
                    message_id,
                    row["to_session"],
                    "cancellation_requested" if already_injected else "cancelled",
                    "cancelled by sender",
                    ts,
                ),
            )
            updated = self.conn.execute(
                "SELECT * FROM messages WHERE message_id = ?", (message_id,)
            ).fetchone()
            self._commit()
            return {
                "message": _row_to_message(updated),
                "already_injected": already_injected,
            }
        except Exception:
            self._rollback()
            raise

    def cancel_ask(self, from_session: str, message_id: str) -> None:
        self._begin()
        try:
            self.conn.execute(
                "UPDATE ask_edges SET status='cancelled' WHERE message_id=? AND from_session=? AND status='open'",
                (message_id, from_session),
            )
            self._commit()
        except Exception:
            self._rollback()
            raise

    def get_open_asks_for(self, to_session: str) -> List[Dict[str, Any]]:
        ts = proto.now_ms()
        rows = self.conn.execute(
            """
            SELECT a.*, m.from_name, m.from_harness, m.summary
            FROM ask_edges a
            JOIN messages m ON m.message_id = a.message_id
            JOIN sessions sender ON sender.session_id = a.from_session
            JOIN sessions recipient ON recipient.session_id = a.to_session
            WHERE a.to_session = ? AND a.status = 'open' AND a.expires_at_ms > ?
              AND m.state IN ('queued','socket_delivered','injected','acknowledged')
              AND m.sender_fence IS sender.privacy_fence AND m.sender_scope IS sender.scope_id
              AND m.sender_fence IS recipient.privacy_fence AND m.sender_scope IS recipient.scope_id
            ORDER BY a.created_at_ms ASC
            """,
            (to_session, ts),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_message(self, message_id: str) -> Optional[Dict[str, Any]]:
        row = self.conn.execute(
            "SELECT * FROM messages WHERE message_id = ?", (message_id,)
        ).fetchone()
        return _row_to_message(row) if row else None

    def reap_stale(
        self,
        is_pid_alive_fn: Callable[[int], bool] = proto.is_pid_alive,
        stale_hook_ms: int = 3_600_000,
    ) -> Dict[str, Any]:
        """Reap dead-PID sessions, expire old messages/asks, stop `later` mail waiting, and prune 7d-old history."""
        reaped_sessions_list: List[Dict[str, Any]] = []
        expired_messages = 0
        expired_asks = 0
        pruned_rows = 0
        self._begin()
        try:
            ts = proto.now_ms()
            active_rows = self.conn.execute(
                "SELECT * FROM sessions WHERE status != 'disconnected'"
            ).fetchall()
            for r in active_rows:
                pid = int(r["pid"])
                dead = not is_pid_alive_fn(pid)
                stale_unconnected = (
                    not r["connected"]
                    and (
                        (r["delivery_tier"] == "hook" and (ts - int(r["last_seen_ms"])) > stale_hook_ms)
                        or (r["delivery_tier"] == "daemon-wake" and (ts - int(r["last_seen_ms"])) > proto.MAILBOX_TTL_MS)
                    )
                )
                if dead or stale_unconnected:
                    self.conn.execute(
                        """
                        UPDATE sessions
                        SET status='disconnected', connected=0, disconnected_at_ms=?
                        WHERE session_id=?
                        """,
                        (ts, r["session_id"]),
                    )
                    sess_dict = _row_to_session(r)
                    sess_dict["status"] = "disconnected"
                    sess_dict["connected"] = False
                    reaped_sessions_list.append(sess_dict)

            self.conn.execute(
                """
                INSERT INTO receipts (message_id, session_id, status, detail, created_at_ms)
                SELECT message_id, to_session, 'expired', 'ttl expired', ? FROM messages
                WHERE state IN ('queued', 'held', 'socket_delivered') AND expires_at_ms <= ?
                """,
                (ts, ts),
            )
            cur_m = self.conn.execute(
                """
                UPDATE messages SET state='expired', detail='ttl expired'
                WHERE state IN ('queued', 'held', 'socket_delivered') AND expires_at_ms <= ?
                """,
                (ts,),
            )
            expired_messages = cur_m.rowcount

            self.conn.execute(
                """
                UPDATE messages SET priority='next'
                WHERE priority='later' AND state IN ('queued', 'socket_delivered')
                  AND claimed_at_ms IS NULL AND created_at_ms <= ?
                """,
                (ts - proto.LATER_WAIT_MS,),
            )

            cur_a = self.conn.execute(
                "UPDATE ask_edges SET status='expired' WHERE status='open' AND expires_at_ms <= ?",
                (ts,),
            )
            expired_asks = cur_a.rowcount

            # Prune old disconnected sessions (> 24h) without pending mail
            self.conn.execute(
                """
                DELETE FROM sessions
                WHERE status = 'disconnected'
                  AND COALESCE(disconnected_at_ms, last_seen_ms) < ?
                  AND session_id NOT IN (
                      SELECT DISTINCT to_session FROM messages WHERE state IN ('queued', 'held', 'socket_delivered')
                  )
                """,
                (ts - proto.MAILBOX_TTL_MS,),
            )

            self.conn.execute("DELETE FROM peer_exchanges WHERE last_send_ms<=?", (ts - proto.PEER_QUIET_MS,))
            prune_cutoff = ts - proto.PRUNE_RETENTION_MS
            for sql in (
                "DELETE FROM receipts WHERE created_at_ms < ?",
                "DELETE FROM ask_edges WHERE status != 'open' AND created_at_ms < ?",
                "DELETE FROM idle_watches WHERE COALESCE(fired_at_ms, created_at_ms) < ?",
                "DELETE FROM messages WHERE state IN ('injected','acknowledged','expired','cancelled','superseded','refused') AND created_at_ms < ?",
            ):
                pruned_rows += self.conn.execute(sql, (prune_cutoff,)).rowcount

            self._commit()
        except Exception:
            self._rollback()
            raise
        return {
            "reaped_sessions": len(reaped_sessions_list),
            "reaped_session_records": reaped_sessions_list,
            "expired_messages": expired_messages,
            "expired_asks": expired_asks,
            "pruned_rows": pruned_rows,
        }

    def stats(self) -> Dict[str, Any]:
        ts = proto.now_ms()
        active = self.conn.execute(
            "SELECT harness, COUNT(*) AS n FROM sessions WHERE status != 'disconnected' GROUP BY harness"
        ).fetchall()
        queued = self.conn.execute(
            "SELECT COUNT(*) AS n FROM messages WHERE state IN ('queued', 'held', 'socket_delivered') AND claimed_at_ms IS NULL AND expires_at_ms > ?",
            (ts,),
        ).fetchone()["n"]
        open_asks = self.conn.execute(
            "SELECT COUNT(*) AS n FROM ask_edges WHERE status='open' AND expires_at_ms > ?",
            (ts,),
        ).fetchone()["n"]
        total_msgs = self.conn.execute("SELECT COUNT(*) AS n FROM messages").fetchone()["n"]
        return {
            "active_by_harness": {r["harness"]: int(r["n"]) for r in active},
            "active_total": sum(int(r["n"]) for r in active),
            "queued_messages": int(queued),
            "open_asks": int(open_asks),
            "total_messages": int(total_msgs),
        }
