#!/usr/bin/env python3
"""Command-line interface for LLM Intercom."""
from __future__ import annotations

import argparse
import errno
import fcntl
import json
import math
import os
import re
import secrets
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

if __name__ == "__main__":
    sys.dont_write_bytecode = True

_SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
if __package__:
    from . import client as intercom_client, protocol as proto
else:
    sys.path.insert(0, _SCRIPT_DIR)
    import client as intercom_client
    import protocol as proto

# (harness, variable with the shell's own session, variable with its main session when that is a subagent)
_HARNESS_ENV_KEYS = (
    ("agy", "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_ROOT_CONVERSATION_ID"),
    ("codex", "CODEX_THREAD_ID", "CODEX_SESSION_ID"),
)


def _client(args: argparse.Namespace, **kwargs: Any) -> intercom_client.IntercomClient:
    return intercom_client.IntercomClient(socket_path=args.socket, via_cli=True, **kwargs)


def _env(key: str) -> str:
    return os.environ.get(key, "").strip()


def _short_path(path: str) -> str:
    if not path:
        return ""
    home = proto.HOME
    if path == home:
        return "~"
    if path.startswith(home + os.sep):
        return "~" + path[len(home) :]
    return path


def _truncate(text: str, max_len: int) -> str:
    if len(text) <= max_len:
        return text
    return text[: max(1, max_len - 1)] + "…"


def _format_uptime(uptime_ms: Optional[int]) -> str:
    if uptime_ms is None:
        return "-"
    secs = max(0, int(uptime_ms) // 1000)
    days, rem = divmod(secs, 86400)
    hours, rem = divmod(rem, 3600)
    mins, s = divmod(rem, 60)
    parts: List[str] = []
    if days:
        parts.append(f"{days}d")
    if hours or days:
        parts.append(f"{hours}h")
    if mins or hours or days:
        parts.append(f"{mins}m")
    parts.append(f"{s}s")
    return "".join(parts)


def _read_message_text(words: Sequence[str]) -> str:
    if list(words) == ["-"] or (not words and not sys.stdin.isatty()):
        raw = sys.stdin.read()
        if raw.endswith("\n"):
            raw = raw[:-1]
        text = raw
    else:
        text = " ".join(words)
    if not text.strip():
        raise SystemExit("Error: message text is required (pass arguments or pipe via stdin).")
    return text


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False))


def _resolve_session_token(args: argparse.Namespace) -> Optional[str]:
    raw = getattr(args, "token", None)
    if raw is not None and str(raw).strip():
        return str(raw).strip()
    env_tok = (os.environ.get("LLM_INTERCOM_SESSION_TOKEN") or "").strip()
    return env_tok or None


def _calling_session(cli: intercom_client.IntercomClient, named: bool = False) -> Tuple[str, Optional[str]]:
    """The session this shell speaks for and its token, or ("", None) in a plain terminal.

    A harness names its session in every shell it starts, and whatever is started there inherits the name.
    So a name counts only for the harness that owns this process, or when no session does. A subagent's
    shell speaks for its main session, because only that inbox is ever read. `named` asks for the shell's
    own name instead, for commands that take mail or change a session.
    """
    if _env("LLM_INTERCOM_SESSION_ID"):
        return _env("LLM_INTERCOM_SESSION_ID"), None
    caller = cli.call("resolve_caller")
    if caller.get("unverified"):
        raise intercom_client.IntercomClientError(
            "E_CALLER_UNVERIFIED", "Could not check which session this shell belongs to. Try again in a few seconds."
        )
    found = caller.get("session") or {}
    owner = found.get("harness") or caller.get("harness")
    for harness, own_key, main_key in _HARNESS_ENV_KEYS:
        if _env(own_key) and owner in (None, harness):
            sid = _env(own_key) if named else _env(main_key) or _env(own_key)
            return sid, caller.get("session_token") if sid == found.get("session_id") else None
    if named:
        return "", None
    if caller.get("ambiguous"):
        raise intercom_client.IntercomClientError(
            "E_AMBIGUOUS_CALLER", "Several sessions share this process. Name yours with --from (or --session)."
        )
    return str(found.get("session_id") or ""), caller.get("session_token")


def _resolve_sender_session(
    cli: intercom_client.IntercomClient,
    explicit_from: Optional[str],
    explicit_token: Optional[str] = None,
) -> Tuple[str, Optional[str], bool]:
    """Return (session_id, session_token, is_ephemeral). Registers ephemeral CLI session if needed."""
    sid = (explicit_from or "").strip()
    if not sid:
        sid, proven = _calling_session(cli)
        explicit_token = explicit_token or proven
    if sid:
        # A long-running thread may predate installation of the SessionStart hook.
        if _env("CODEX_THREAD_ID") and sid == (_env("CODEX_SESSION_ID") or _env("CODEX_THREAD_ID")):
            try:
                known = cli.find_peer(sid, session_id=sid, session_token=explicit_token)["peer"]
            except intercom_client.IntercomClientError as exc:
                if exc.code not in ("E_TARGET_NOT_FOUND", "E_SESSION_NOT_FOUND"):
                    raise
                known = None
            if not known or known["status"] == "disconnected":
                owner = proto.find_ancestor_pid(["codex", "codex-cli"])
                if os.path.basename(proto.get_process_comm(owner)).lower().startswith("codex"):
                    session = cli.register(
                        session_id=sid, harness="codex", cwd=os.getcwd(), session_pid=owner,
                        status="busy", delivery_tier="daemon-wake", session_token=explicit_token,
                    )
                    return sid, session.get("session_token") or explicit_token, False
        return sid, explicit_token, False
    ephemeral_sid = f"cli-{os.getpid()}-{secrets.token_hex(4)}"
    reg = cli.register(
        session_id=ephemeral_sid,
        harness="cli",
        cwd=os.getcwd(),
        name=f"cli-{os.getpid()}",
        status="busy",
        delivery_tier="cli",
        session_pid=os.getpid(),
    )
    sess = reg.get("session") if isinstance(reg.get("session"), dict) else {}
    ephemeral_tok = sess.get("session_token") or explicit_token
    return (ephemeral_sid, str(ephemeral_tok) if ephemeral_tok else None, True)


def _cleanup_ephemeral(
    cli: intercom_client.IntercomClient,
    session_id: str,
    is_ephemeral: bool,
    session_token: Optional[str] = None,
) -> None:
    if not is_ephemeral:
        return
    try:
        cli.unregister(session_id, session_token=session_token)
    except Exception:
        pass


def _render_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    rows = [[" ".join(proto.terminal_text(cell).split()) for cell in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            if i < len(widths):
                widths[i] = max(widths[i], len(cell))
    lines: List[str] = []
    header_line = "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers)).rstrip()
    lines.append(header_line)
    for row in rows:
        parts = [
            (row[i] if i < len(row) else "").ljust(widths[i])
            for i in range(len(headers))
        ]
        lines.append("  ".join(parts).rstrip())
    return "\n".join(lines)


def _peer_location(peer: Dict[str, Any]) -> str:
    repo = peer.get("repo_root") or ""
    repo_label = os.path.basename(repo.rstrip("/")) if repo else ""
    branch = peer.get("git_branch") or ""
    cwd = peer.get("cwd") or ""
    if repo_label and branch:
        return f"{repo_label}@{branch}"
    return repo_label or _short_path(cwd) or "-"


def _cmd_list(args: argparse.Namespace) -> int:
    cli = _client(args)
    # List what `send` from this shell can reach, not what an outsider sees.
    eff_sid, proven = (args.session, None) if args.session else _calling_session(cli)
    token = _resolve_session_token(args) or proven
    cwd = os.getcwd()
    payload: Dict[str, Any] = {
        "include_disconnected": bool(args.all),
        "repo_only": bool(args.repo),
        "formatted": bool(args.xml),
    }
    if eff_sid:
        payload["session_id"] = eff_sid
    if token:
        payload["session_token"] = token
    if proto.classify_privacy_fence(cwd) is None:
        payload["cwd"] = cwd
    if args.harness:
        payload["harness"] = args.harness

    resp = cli.list_peers(**payload)
    peers = [p for p in resp.get("peers") or [] if not eff_sid or p.get("session_id") != eff_sid]

    if args.json:
        _print_json(resp)
        return 0
    if args.xml:
        block = resp.get("formatted_block") or proto.format_peer_list(
            peers, self_session_id=eff_sid
        )
        print(block)
        return 0

    if not peers:
        print("(no sessions)" if args.all else "(no active sessions)")
        return 0

    rows: List[List[str]] = []
    for p in peers:
        sid = str(p.get("session_id") or "")
        name = str(p.get("name") or sid[:12])
        ref = str(p.get("ref") or proto.session_ref(sid))
        harness = str(p.get("harness") or "other")
        status = str(p.get("status") or "idle")
        detail = str(p.get("status_detail") or "").strip()
        status_str = f"{status}:{_truncate(detail, 28)}" if detail else status
        tier = str(p.get("delivery_tier") or "hook")
        model = str(p.get("model") or "-")
        loc = _peer_location(p)
        title = _truncate(str((p.get("meta") or {}).get("title") or ""), 60)
        rows.append([f"{name} [{ref}]", harness, status_str, tier, model, "" if loc == name else loc, title])

    headers = ("NAME [REF]", "HARNESS", "STATUS", "TIER", "MODEL", "LOCATION", "TITLE")
    used = [i for i in range(len(headers)) if any(row[i] for row in rows)]

    def table() -> str:
        return _render_table([headers[i] for i in used], [[row[i] for i in used] for row in rows])

    for name in ("TIER", "MODEL", "LOCATION"):
        if not sys.stdout.isatty() or max(map(len, table().splitlines())) <= shutil.get_terminal_size().columns:
            break
        used = [i for i in used if headers[i] != name]
    print(table())
    return 0


def _print_delivery(resp: Dict[str, Any], priority: str, no_wake: bool = False) -> None:
    for line in proto.describe_delivery(resp, priority, no_wake):
        print(f"  {line}")


def _cmd_send(args: argparse.Namespace) -> int:
    text = _read_message_text(args.message)
    cli = _client(args)
    token = _resolve_session_token(args)
    from_sid, eff_token, is_ephemeral = _resolve_sender_session(
        cli, args.from_session, token
    )
    args.one_off = is_ephemeral
    extra: Dict[str, Any] = {}
    if eff_token:
        extra["session_token"] = eff_token
    try:
        resp = cli.send(
            from_session=from_sid,
            to=args.to,
            message=text,
            summary=args.summary,
            priority=args.priority,
            notify_when_idle=bool(args.notify_when_idle),
            no_wake=bool(args.no_wake),
            reply_to=args.reply_to,
            supersedes=args.supersedes,
            message_id=args.message_id,
            **extra,
        )
    finally:
        _cleanup_ephemeral(cli, from_sid, is_ephemeral, session_token=eff_token)

    if args.json:
        _print_json(resp)
        return 0

    msg_id = resp.get("message_id") or "?"
    target = resp.get("to_session") or args.to
    state = resp.get("state") or "queued"
    delivery = resp.get("delivery") or resp.get("receipt_status") or state
    demoted = resp.get("demoted")
    extra = f" [demoted={demoted}]" if demoted else ""
    print(f"Sent {msg_id} -> {target} (state={state}, delivery={delivery}){extra}")
    _print_delivery(resp, args.priority, bool(args.no_wake))
    return 0


def _cmd_ask(args: argparse.Namespace) -> int:
    text = _read_message_text(args.message)
    if not math.isfinite(args.timeout):
        raise intercom_client.IntercomClientError("E_INVALID_REQUEST", "Timeout must be finite")
    timeout_s = min(max(1.0, args.timeout), proto.MAX_ASK_TIMEOUT_MS / 1000.0)
    timeout_ms = int(timeout_s * 1000)
    cli = _client(args)
    token = _resolve_session_token(args)
    from_sid, eff_token, is_ephemeral = _resolve_sender_session(
        cli, args.from_session, token
    )
    args.one_off = is_ephemeral
    extra: Dict[str, Any] = {}
    if eff_token:
        extra["session_token"] = eff_token
    if args.message_id:
        extra["message_id"] = args.message_id
    try:
        resp = cli.ask(
            from_session=from_sid,
            to=args.to,
            message=text,
            timeout_ms=timeout_ms,
            priority=args.priority,
            summary=args.summary,
            **extra,
        )
    finally:
        _cleanup_ephemeral(cli, from_sid, is_ephemeral, session_token=eff_token)

    if args.json:
        _print_json(resp)
        return 0

    reply = resp.get("reply_message") or resp.get("reply")
    if isinstance(reply, dict):
        print(proto.format_terminal_message(reply))
    elif isinstance(reply, str):
        print(proto.terminal_text(reply))
    elif "reply_text" in resp:
        print(proto.terminal_text(resp["reply_text"]))
    else:
        _print_json(resp)
    return 0


def _cmd_reply(args: argparse.Namespace) -> int:
    text = _read_message_text(args.message)
    cli = _client(args)
    token = _resolve_session_token(args)
    from_sid, eff_token, is_ephemeral = _resolve_sender_session(
        cli, args.from_session, token
    )
    args.one_off = is_ephemeral
    try:
        resp = cli.reply(
            from_session=from_sid,
            message=text,
            reply_to=args.to,
            to=args.peer,
            message_id=args.message_id,
            summary=args.summary,
            priority=args.priority,
            session_token=eff_token,
        )
    finally:
        _cleanup_ephemeral(cli, from_sid, is_ephemeral, session_token=eff_token)

    if args.json:
        _print_json(resp)
        return 0

    msg_id = resp.get("message_id") or "?"
    target = resp.get("to_session") or args.peer or "?"
    state = resp.get("state") or "queued"
    demoted = resp.get("demoted")
    extra = f" [demoted={demoted}]" if demoted else ""
    print(f"Replied {msg_id} -> {target} (state={state}){extra}")
    _print_delivery(resp, args.priority)
    return 0


def _parse_priorities(raw: Optional[str]) -> List[str]:
    if not raw:
        return ["now", "next", "later"]
    out: List[str] = []
    for part in raw.split(","):
        p = part.strip().lower()
        if not p:
            continue
        if p not in proto.VALID_PRIORITIES:
            raise SystemExit(
                f"Error: invalid priority {p!r}; expected comma-separated subset of now,next,later."
            )
        if p not in out:
            out.append(p)
    return out or ["now", "next", "later"]


def _cmd_inbox(args: argparse.Namespace) -> int:
    sid, proven = (args.session, None) if args.session else _calling_session(
        _client(args, auto_start=False), named=args.claim)
    if not sid:
        raise SystemExit(
            "Error: session ID required (pass --session SID or set LLM_INTERCOM_SESSION_ID)."
        )
    token = _resolve_session_token(args) or proven
    if args.recent:
        if args.claim or args.include_held or args.priorities:
            raise SystemExit("--recent shows delivered messages only")
        cli = _client(args, auto_start=False, timeout=0.2 if args.brief else 2.0)
        recent = cli.call("recent_inbox", {"session_id": sid, "session_token": token, "brief": args.brief})
        if args.json:
            _print_json(recent)
        elif args.brief:
            print(recent.get("notice") or "")
        else:
            rows = recent.get("messages") or []
            print("\n\n".join(proto.format_terminal_message(m) for m in rows) or "(no recent messages)")
        return 0
    if args.brief:
        raise SystemExit("--brief requires --recent")
    prios = _parse_priorities(args.priorities)
    cli = _client(args)

    if args.claim:
        claimer = proto.new_id("cli-")
        resp = cli.claim_inbox(
            session_id=sid,
            priorities=prios,
            claimer=claimer,
            format_mode="idle" if args.json else "terminal",
            session_token=token,
        )
        msgs = resp.get("messages") or []
        delivered = False
        try:
            if args.json:
                _print_json(resp)
            elif not msgs:
                print("(inbox empty)")
            else:
                print(resp.get("formatted_block") or "\n\n".join(
                    proto.format_terminal_message(m) for m in msgs
                ))
            sys.stdout.flush()
            delivered = True
        finally:
            if msgs and not delivered:
                cli.rollback_claim(
                    session_id=sid,
                    message_ids=[m["message_id"] for m in msgs],
                    expected_claimer=claimer,
                    detail="CLI output failed",
                    session_token=token,
                )
        return 0

    resp = cli.peek_inbox(
        session_id=sid,
        include_held=bool(args.include_held),
        session_token=token,
        priorities=prios if args.priorities else None,
    )
    msgs = resp.get("messages") or []
    if args.priorities:
        prio_set = set(prios)
        msgs = [m for m in msgs if (m.get("priority") or "next") in prio_set]
        resp = dict(resp)
        resp["messages"] = msgs

    if args.json:
        _print_json(resp)
        return 0
    if not msgs:
        print("(inbox empty)")
        return 0

    print("\n\n".join(proto.format_terminal_message(m) for m in msgs))
    return 0


def _cmd_approve_reject(args: argparse.Namespace, approve: bool) -> int:
    cli = _client(args)
    sid = args.session or _calling_session(cli, named=True)[0]
    if not sid:
        raise SystemExit(
            "Error: --session SID is required (or set LLM_INTERCOM_SESSION_ID)."
        )
    token = _resolve_session_token(args)
    op = "approve_held" if approve else "reject_held"
    payload: Dict[str, Any] = {"session_id": sid, "message_id": args.id}
    if token:
        payload["session_token"] = token
    resp = cli.call(op, payload)
    if args.json:
        _print_json(resp)
        return 0
    verb = "Approved" if approve else "Rejected"
    print(f"{verb} held message {args.id} for session {sid}")
    return 0


def _cmd_cancel(args: argparse.Namespace) -> int:
    cli = _client(args)
    sid, proven = (args.from_session, None) if args.from_session else _calling_session(cli)
    token = _resolve_session_token(args) or proven
    if not sid:
        raise SystemExit(
            "Error: --from SID is required (or set LLM_INTERCOM_SESSION_ID)."
        )
    resp = cli.cancel(from_session=sid, message_id=args.id, session_token=token)
    if args.json:
        _print_json(resp)
        return 0
    if resp.get("already_injected"):
        print(f"Cancellation requested for already-injected message {args.id}")
    else:
        print(f"Cancelled message {args.id}")
    return 0


def _cmd_rename(args: argparse.Namespace) -> int:
    cli = _client(args)
    sid = args.session or _calling_session(cli, named=True)[0]
    if not sid:
        raise SystemExit(
            "Error: --session SID is required (or set LLM_INTERCOM_SESSION_ID)."
        )
    token = _resolve_session_token(args)
    updates: Dict[str, Any] = {}
    if args.name is not None:
        updates["name"] = args.name
    if args.policy is not None:
        updates["inbound_policy"] = args.policy
    if args.status is not None:
        updates["status"] = args.status
    if args.detail is not None:
        updates["status_detail"] = args.detail
    if not updates:
        raise SystemExit(
            "Error: specify at least one of --name, --policy, --status, or --detail."
        )
    if token:
        updates["session_token"] = token
    resp = cli.presence(sid, **updates)
    if args.json:
        _print_json(resp)
        return 0
    sess = resp.get("session") or {}
    name = sess.get("name") or sid[:12]
    ref = sess.get("ref") or proto.session_ref(sid)
    status = sess.get("status") or "idle"
    policy = sess.get("inbound_policy") or "allow"
    detail = sess.get("status_detail") or ""
    extra = f" detail={detail!r}" if detail else ""
    print(f"Updated {name} [{ref}] (status={status}, policy={policy}{extra})")
    return 0


def _extract_stats(doc: Dict[str, Any]) -> Dict[str, Any]:
    if isinstance(doc.get("stats"), dict):
        return doc["stats"]
    return doc


def _cmd_status(args: argparse.Namespace) -> int:
    health = intercom_client.probe_broker(socket_path=args.socket, timeout=0.5)
    if health is None:
        out = {"running": False, "socket": args.socket}
        if args.json:
            _print_json(out)
        else:
            print(f"Broker: stopped ({args.socket})")
        return 1

    cli = _client(args, timeout=2.0, auto_start=False)
    doc: Dict[str, Any] = {}
    try:
        doc = cli.doctor()
    except Exception:
        doc = {}

    stats = _extract_stats(doc)
    active_by_harness = stats.get("active_by_harness") or {}
    active_total = stats.get("active_total")
    queued = stats.get("queued_messages")
    open_asks = stats.get("open_asks")

    if active_total is None:
        try:
            cwd = os.getcwd()
            lp_kwargs: Dict[str, Any] = {}
            if proto.classify_privacy_fence(cwd) is None:
                lp_kwargs["cwd"] = cwd
            peers = (cli.list_peers(**lp_kwargs) or {}).get("peers") or []
            active_total = len(peers)
            counts: Dict[str, int] = {}
            for p in peers:
                h = str(p.get("harness") or "other")
                counts[h] = counts.get(h, 0) + 1
            active_by_harness = counts
        except Exception:
            active_total = 0

    out = {
        "running": True,
        "health": health,
        "active_total": active_total,
        "active_by_harness": active_by_harness,
        "queued_messages": queued if queued is not None else 0,
        "open_asks": open_asks if open_asks is not None else 0,
    }
    if args.json:
        _print_json(out)
        return 0

    pid = health.get("pid", "?")
    uptime = _format_uptime(health.get("uptime_ms"))
    by_h = (
        ", ".join(f"{k}={v}" for k, v in sorted(active_by_harness.items()))
        if active_by_harness
        else "none"
    )
    print(f"Broker:   running (pid={pid}, uptime={uptime})")
    print(f"Socket:   {args.socket}")
    print(f"Sessions: {active_total} active ({by_h})")
    print(f"Messages: {out['queued_messages']} queued, {out['open_asks']} open asks")
    return 0


def _check_path_mode(path: str, expected_mode: int, expect_socket: bool = False) -> Dict[str, Any]:
    if not os.path.exists(path):
        return {"path": path, "exists": False, "ok": False, "detail": "missing"}
    try:
        st = os.stat(path)
    except OSError as exc:
        return {"path": path, "exists": False, "ok": False, "detail": str(exc)}
    mode = stat.S_IMODE(st.st_mode)
    is_sock = stat.S_ISSOCK(st.st_mode)
    expected_type = is_sock if expect_socket else stat.S_ISDIR(st.st_mode)
    ok = mode == expected_mode and expected_type and st.st_uid == os.getuid()
    detail_parts = [f"mode={oct(mode)}"]
    if not expected_type:
        detail_parts.append("expected socket" if expect_socket else "expected directory")
    if st.st_uid != os.getuid():
        detail_parts.append("unexpected owner")
    if mode != expected_mode:
        detail_parts.append(f"expected {oct(expected_mode)}")
    return {
        "path": path,
        "exists": True,
        "mode": oct(mode),
        "is_socket": is_sock,
        "ok": ok,
        "detail": ", ".join(detail_parts),
    }


def _cmd_doctor(args: argparse.Namespace) -> int:
    health = intercom_client.probe_broker(socket_path=args.socket, timeout=0.5)
    broker_doc: Optional[Dict[str, Any]] = None
    broker_err: Optional[str] = None
    if health is not None:
        cli = _client(args, timeout=3.0, auto_start=False)
        try:
            broker_doc = cli.doctor()
        except Exception as exc:
            broker_err = str(exc)

    state_dir = os.path.dirname(os.path.abspath(args.socket))
    state_dir_check = _check_path_mode(state_dir, 0o700, expect_socket=False)
    native_sock_check = _check_path_mode(args.socket, 0o600, expect_socket=True)

    cli_on_path = shutil.which("intercom")
    cli_real = os.path.realpath(__file__)
    install_path = os.path.join(proto.HOME, ".local", "bin", "intercom")
    cli_check = {
        "script": cli_real,
        "executable": os.access(cli_real, os.X_OK),
        "which_intercom": cli_on_path,
        "installed": os.path.realpath(install_path) == cli_real and os.access(install_path, os.X_OK),
        "on_path": bool(cli_on_path and os.path.realpath(cli_on_path) == cli_real),
        "ok": os.access(cli_real, os.R_OK) and sys.version_info >= (3, 10),
    }
    ps_path = shutil.which("ps")
    config_error = None
    try:
        proto.validate_privacy_config()
    except (OSError, ValueError) as exc:
        config_error = str(exc)

    db_info = (broker_doc or {}).get("db") or {}
    db_ok = bool(db_info.get("wal_ok") and db_info.get("integrity") == "ok")
    overall_ok = bool(
        health is not None
        and broker_err is None
        and db_ok
        and state_dir_check["ok"]
        and native_sock_check["ok"]
        and cli_check["ok"]
        and config_error is None
        and ps_path is not None
    )
    report: Dict[str, Any] = {
        "ok": overall_ok,
        "broker_running": health is not None,
        "broker_health": health,
        "broker_doctor": broker_doc,
        "broker_error": broker_err,
        "checks": {
            "state_dir": state_dir_check,
            "native_socket": native_sock_check,
            "cli": cli_check,
            "privacy_config": {"ok": config_error is None, "error": config_error},
            "ps": {"ok": ps_path is not None, "path": ps_path},
        },
        "python": sys.version.split()[0],
        "broker_log": os.path.join(state_dir, "broker.log"),
    }

    if args.json:
        _print_json(report)
        return 0 if overall_ok else 1

    def _tag(ok: bool, warn: bool = False) -> str:
        if ok:
            return "[OK]  "
        return "[WARN]" if warn else "[FAIL]"

    print(
        f"{_tag(health is not None and broker_err is None)} broker: "
        + (
            f"running (pid={health.get('pid')}, uptime={_format_uptime(health.get('uptime_ms'))})"
            if health is not None
            else "stopped"
        )
        + (f" ({broker_err})" if broker_err else "")
    )
    print(f"{_tag(state_dir_check['ok'])} state dir: {state_dir_check['path']} ({state_dir_check['detail']})")
    print(f"{_tag(native_sock_check['ok'])} native socket: {native_sock_check['path']} ({native_sock_check['detail']})")
    print(f"{_tag(cli_check['ok'])} CLI: {cli_real} (Python {report['python']})")
    if cli_check["on_path"]:
        print(f"       PATH: {cli_on_path}")
    elif cli_on_path:
        print(f"[WARN] PATH resolves to another intercom: {cli_on_path}")
    elif cli_check["installed"]:
        print("[WARN] Add ~/.local/bin to PATH to run intercom by name.")
    else:
        print("       Running from source. No installation required.")
    print(f"{_tag(config_error is None)} privacy configuration: {config_error or 'valid'}")
    print(f"{_tag(ps_path is not None)} ps: {ps_path or 'not found. Intercom needs it to tell sessions apart.'}")
    if health is None:
        print(f"       Run 'intercom broker start' or start the broker from source. Log: {report['broker_log']}")
    if broker_doc:
        stats = _extract_stats(broker_doc)
        if "active_total" in stats or "queued_messages" in stats:
            print(
                f"       stats: active={stats.get('active_total', '?')}, "
                f"queued={stats.get('queued_messages', '?')}, "
                f"open_asks={stats.get('open_asks', '?')}"
            )
        if "wal_ok" in db_info:
            wal_ok = bool(db_info["wal_ok"])
            integ = db_info.get("integrity")
            integ_str = f", integrity={integ}" if integ is not None else ""
            print(f"{_tag(db_ok)} sqlite WAL: wal_ok={wal_ok}{integ_str}")
    return 0 if overall_ok else 1


def _is_process_stopped(pid: int) -> bool:
    if not proto.is_pid_alive(pid):
        return True
    try:
        r = subprocess.run(
            ["ps", "-o", "state=", "-p", str(int(pid))],
            capture_output=True,
            text=True,
            timeout=1.5,
        )
        if r.returncode != 0:
            return True
        st = r.stdout.strip()
        return (not st) or st.startswith("Z")
    except Exception:
        return False


def _verify_broker_pid(pid: int, socket_path: str) -> bool:
    """Require the kernel socket owner to match the broker reporting its PID."""
    if not proto.is_pid_alive(pid):
        return False
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(1.0)
            peer.connect(socket_path)
            if proto.get_peer_cred(peer) != (os.getuid(), pid):
                return False
        r = subprocess.run(
            ["ps", "-ww", "-o", "args=", "-p", str(pid)],
            capture_output=True, text=True, timeout=1.5,
        )
        cmdline = r.stdout.strip()
        return r.returncode == 0 and cmdline.endswith(("/broker.py", " broker.py", " -m intercom.broker"))
    except Exception:
        return False


def _cmd_broker(args: argparse.Namespace) -> int:
    action = args.broker_action
    if action == "status":
        health = intercom_client.probe_broker(socket_path=args.socket, timeout=0.5)
        if args.json:
            _print_json({"running": health is not None, "health": health, "socket": args.socket})
        elif health is not None:
            print(
                f"Broker running (pid={health.get('pid')}, "
                f"uptime={_format_uptime(health.get('uptime_ms'))}, socket={args.socket})"
            )
        else:
            print(f"Broker stopped ({args.socket})")
        return 0 if health is not None else 1

    if action == "start":
        existing = intercom_client.probe_broker(socket_path=args.socket, timeout=0.4)
        if existing is not None:
            if args.json:
                _print_json({"ok": True, "already_running": True, "health": existing})
            else:
                print(f"Broker already running (pid={existing.get('pid')})")
            return 0
        proto.validate_privacy_config()
        ok = intercom_client.ensure_broker_running(socket_path=args.socket, timeout=5.0)
        health = intercom_client.probe_broker(socket_path=args.socket, timeout=0.5) if ok else None
        startup_log = os.path.join(os.path.dirname(args.socket), "broker.log")
        if args.json:
            report = {"ok": bool(health), "already_running": False, "health": health}
            if not health:
                report["error"] = f"Broker startup failed. See {startup_log}"
            _print_json(report)
        elif health is not None:
            print(f"Broker started (pid={health.get('pid')}, socket={args.socket})")
        else:
            print(f"Error: failed to start broker at {args.socket}. See {startup_log}", file=sys.stderr)
        return 0 if health is not None else 1

    if action == "stop":
        health = intercom_client.probe_broker(socket_path=args.socket, timeout=0.5)
        pid = health.get("pid") if health else None
        if not health and os.path.exists(args.socket):
            msg = "Broker did not answer. Refusing to signal a process without live identity checks."
            if args.json:
                _print_json({"ok": False, "error": msg})
            else:
                print(msg, file=sys.stderr)
            return 1
        if not isinstance(pid, int) or not proto.is_pid_alive(pid):
            if args.json:
                _print_json({"ok": True, "stopped": False, "detail": "not running"})
            else:
                print("Broker is not running.")
            return 0
        if not _verify_broker_pid(pid, args.socket):
            msg = f"Refusing to signal pid {pid}: cannot verify ownership of this broker socket."
            if args.json:
                _print_json({"ok": False, "error": msg})
            else:
                print(f"Error: {msg}", file=sys.stderr)
            return 1
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not _is_process_stopped(pid):
            time.sleep(0.1)
        stopped = _is_process_stopped(pid)
        if args.json:
            _print_json({"ok": stopped, "pid": pid, "stopped": stopped})
        elif stopped:
            print(f"Broker stopped (pid={pid})")
        else:
            print(f"Warning: broker pid {pid} still alive after SIGTERM", file=sys.stderr)
        return 0 if stopped else 1

    raise SystemExit(f"Unknown broker action: {action}")


_SAFE_CONV_RE = re.compile(r"[^A-Za-z0-9._-]")


def _safe_conv_id(conv_id: str) -> str:
    cleaned = _SAFE_CONV_RE.sub("_", (conv_id or "").strip())
    return cleaned[:120] or "unknown"


def _relay_pid_path(socket_path: str, conv_id: str) -> str:
    relays_dir = os.path.join(os.path.dirname(os.path.abspath(socket_path)), "relays")
    return os.path.join(relays_dir, f"agy-{_safe_conv_id(conv_id)}.pid")


def _probe_relay_lock(pid_path: str) -> Tuple[bool, Optional[int]]:
    """Return (is_locked, pid_or_none) via non-blocking flock probe."""
    if not os.path.isfile(pid_path):
        return (False, None)
    fd = -1
    pid: Optional[int] = None
    try:
        fd = os.open(pid_path, os.O_RDONLY)
        try:
            raw = os.read(fd, 64).decode("ascii", "ignore").strip().splitlines()
            if raw and raw[0].strip().isdigit():
                pid = int(raw[0].strip())
        except OSError:
            pass
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                return (True, pid)
            return (False, pid)
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        return (False, pid)
    except OSError:
        return (False, None)
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def _verify_relay_pid(pid: int, conv_id: str) -> bool:
    try:
        out = subprocess.run(
            ["ps", "-ww", "-o", "args=", "-p", str(pid)],
            capture_output=True,
            text=True,
            timeout=2.0,
        )
        cmdline = out.stdout or ""
    except Exception:
        return False
    return ("agy_wake_relay.py" in cmdline) and (conv_id in cmdline)


def _cmd_relay(args: argparse.Namespace) -> int:
    action = args.relay_action
    conv_id = (
        (args.session or "").strip()
        or (os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    )
    if not conv_id:
        msg = "conversation ID is required (pass --session or run inside an Antigravity session)"
        if args.json:
            _print_json({"ok": False, "code": "E_INVALID_REQUEST", "error": msg})
        else:
            print(f"Error: {msg}", file=sys.stderr)
        return 1

    root_id = (os.environ.get("ANTIGRAVITY_ROOT_CONVERSATION_ID") or "").strip()
    if not args.session and root_id and root_id != conv_id:
        msg = "refusing to start push relay for non-root Antigravity subagent conversation"
        if args.json:
            _print_json({"ok": False, "code": "E_SUBAGENT_SESSION", "error": msg})
        else:
            print(f"Error: {msg}", file=sys.stderr)
        return 1

    pid_path = _relay_pid_path(args.socket, conv_id)
    locked, pid = _probe_relay_lock(pid_path)

    if action == "status":
        if args.json:
            _print_json(
                {
                    "ok": True,
                    "session_id": conv_id,
                    "running": locked,
                    "pid": pid if locked else None,
                    "pid_file": pid_path,
                }
            )
        else:
            if locked:
                print(f"Antigravity wake relay running (session={conv_id}, pid={pid}, tier=push)")
            else:
                print(f"Antigravity wake relay is not running for session={conv_id}.")
        return 0 if locked else 1

    if action == "stop":
        if not locked or not pid or not proto.is_pid_alive(pid):
            if args.json:
                _print_json({"ok": True, "session_id": conv_id, "stopped": False, "detail": "not running"})
            else:
                print(f"Antigravity wake relay is not running for session={conv_id}.")
            return 0
        if not _verify_relay_pid(pid, conv_id):
            msg = f"Refusing to signal pid {pid}: command line does not match agy_wake_relay.py for {conv_id}"
            if args.json:
                _print_json({"ok": False, "error": msg})
            else:
                print(f"Error: {msg}", file=sys.stderr)
            return 1
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline and not _is_process_stopped(pid):
            time.sleep(0.05)
        stopped = _is_process_stopped(pid)
        if args.json:
            _print_json({"ok": stopped, "session_id": conv_id, "pid": pid, "stopped": stopped})
        elif stopped:
            print(f"Antigravity wake relay stopped (session={conv_id}, pid={pid})")
        else:
            print(f"Warning: relay pid {pid} still alive after SIGTERM", file=sys.stderr)
        return 0 if stopped else 1

    if action == "start":
        if locked:
            if args.json:
                _print_json(
                    {
                        "ok": True,
                        "already_running": True,
                        "session_id": conv_id,
                        "pid": pid,
                        "delivery_tier": "push",
                    }
                )
            else:
                print(f"Antigravity wake relay already running (session={conv_id}, pid={pid}, tier=push)")
            return 0

        ls_addr = (os.environ.get("ANTIGRAVITY_LS_ADDRESS") or "").strip()
        csrf = (os.environ.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
        if not (ls_addr and csrf):
            msg = (
                "ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN are required in env "
                "(run this command inside an Antigravity shell command)"
            )
            if args.json:
                _print_json({"ok": False, "code": "E_MISSING_LS_ENV", "error": msg})
            else:
                print(f"Error: {msg}", file=sys.stderr)
            return 1

        relay_script = os.path.join(_SCRIPT_DIR, "agy_wake_relay.py")
        if not os.path.isfile(relay_script):
            msg = f"agy_wake_relay.py not found at {relay_script}"
            if args.json:
                _print_json({"ok": False, "code": "E_NOT_FOUND", "error": msg})
            else:
                print(f"Error: {msg}", file=sys.stderr)
            return 1

        cwd = proto.normalize_path(args.cwd or os.getcwd()) or os.getcwd()
        parent_pid = (
            int(args.parent_pid)
            if args.parent_pid and int(args.parent_pid) > 1
            else proto.find_ancestor_pid(["agy", "antigravity", "language_server", "electron"])
        )
        initial_status = getattr(args, "status", None) or "busy"
        cmd: List[str] = [
            sys.executable,
            "-B",
            relay_script,
            "--session-id",
            conv_id,
            "--cwd",
            cwd,
            "--parent-pid",
            str(parent_pid),
            "--socket",
            args.socket,
            "--initial-status",
            initial_status,
        ]
        relay_env = proto.build_clean_subprocess_env()
        relay_env.update({
            "ANTIGRAVITY_LS_ADDRESS": ls_addr,
            "ANTIGRAVITY_CSRF_TOKEN": csrf,
            "ANTIGRAVITY_AGENTAPI_EXE": os.environ.get("ANTIGRAVITY_AGENTAPI_EXE", ""),
        })
        session_token = _resolve_session_token(args)
        if session_token:
            relay_env["LLM_INTERCOM_SESSION_TOKEN"] = session_token

        try:
            subprocess.Popen(
                cmd,
                env=relay_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                start_new_session=True,
            )
        except OSError as exc:
            msg = f"failed to spawn agy_wake_relay.py: {exc}"
            if args.json:
                _print_json({"ok": False, "code": "E_SPAWN_FAILED", "error": msg})
            else:
                print(f"Error: {msg}", file=sys.stderr)
            return 1

        deadline = time.monotonic() + 2.5
        started_pid: Optional[int] = None
        while time.monotonic() < deadline:
            now_locked, now_pid = _probe_relay_lock(pid_path)
            if now_locked and now_pid:
                started_pid = now_pid
                break
            time.sleep(0.05)

        ok = started_pid is not None
        if args.json:
            _print_json(
                {
                    "ok": ok,
                    "already_running": False,
                    "session_id": conv_id,
                    "pid": started_pid,
                    "parent_pid": parent_pid,
                    "delivery_tier": "push" if ok else "hook",
                }
            )
        elif ok:
            print(
                f"Antigravity wake relay started (session={conv_id}, pid={started_pid}, "
                f"parent_pid={parent_pid}, tier=push)"
            )
        else:
            print(f"Error: relay did not acquire lock at {pid_path} within 2.5s", file=sys.stderr)
        return 0 if ok else 1

    raise SystemExit(f"Unknown relay action: {action}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="intercom",
        description="LLM Intercom connects local Claude Code, Codex and Antigravity sessions.",
        epilog=(
            "Examples:\n"
            "  intercom list\n"
            "  intercom send --to TARGET 'Can you check the build?'\n"
            "  intercom ask --to TARGET --timeout 30 'Ready?'\n"
            "  intercom inbox --session SESSION_ID --recent\n"
            "  intercom broker stop\n\n"
            "Messaging commands start the broker automatically. Status and doctor only inspect it."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version="%(prog)s 0.1.1")
    parser.add_argument(
        "--socket",
        default=proto.NATIVE_SOCKET_PATH,
        help="Unix socket path (default from LLM_INTERCOM_SOCKET or ~/.local/state/llm-intercom/broker.sock).",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="Use LLM_INTERCOM_SESSION_TOKEN to keep private session credentials out of command history.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    _token_help = "Prefer LLM_INTERCOM_SESSION_TOKEN to keep credentials out of command history."

    # list
    p_list = sub.add_parser("list", help="List peer sessions.")
    p_list.add_argument("--all", action="store_true", help="Include disconnected sessions.")
    p_list.add_argument("--repo", action="store_true", help="Only show sessions in current git repo.")
    p_list.add_argument("--harness", help="Filter by harness (claude, codex, agy).")
    p_list.add_argument("--session", help="Caller session ID (defaults to harness env).")
    p_list.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_list.add_argument("--json", action="store_true", help="Output JSON.")
    p_list.add_argument("--xml", action="store_true", help="Output <other-sessions> XML block.")
    p_list.set_defaults(func=_cmd_list)

    # send
    p_send = sub.add_parser("send", help="Send an asynchronous message to a peer session.")
    p_send.add_argument("--to", required=True, help="Target session (name, name [ref], ref, harness:name, or session_id).")
    p_send.add_argument("--from", dest="from_session", help="Sender session ID.")
    p_send.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_send.add_argument("--priority", choices=("now", "next", "later"), default="next", help="Delivery priority.")
    p_send.add_argument("--summary", help="Short one-line summary.")
    p_send.add_argument("--notify-when-idle", action="store_true", help="Request idle notice when target becomes idle.")
    p_send.add_argument("--no-wake", action="store_true", help="Queue without triggering an idle wake.")
    p_send.add_argument("--reply-to", help="Original message ID being replied to.")
    p_send.add_argument("--supersedes", help="Earlier message ID to supersede.")
    p_send.add_argument("--message-id", help="Explicit idempotency message ID.")
    p_send.add_argument("--json", action="store_true", help="Output JSON.")
    p_send.add_argument("message", nargs="*", help="Message body (or '-' / piped stdin).")
    p_send.set_defaults(func=_cmd_send)

    # ask
    p_ask = sub.add_parser("ask", help="Send a message and wait for the peer's reply.")
    p_ask.add_argument("--to", required=True, help="Target session.")
    p_ask.add_argument("--from", dest="from_session", help="Sender session ID.")
    p_ask.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_ask.add_argument("--timeout", type=float, default=120.0, help="Reply timeout in seconds (default: 120).")
    p_ask.add_argument("--priority", choices=("now", "next", "later"), default="next", help="Delivery priority.")
    p_ask.add_argument("--summary", help="Short one-line summary.")
    p_ask.add_argument("--message-id", help="Idempotency key for retries from the same sender session.")
    p_ask.add_argument("--json", action="store_true", help="Output JSON.")
    p_ask.add_argument("message", nargs="*", help="Question body (or '-' / piped stdin).")
    p_ask.set_defaults(func=_cmd_ask)

    # reply
    p_reply = sub.add_parser("reply", help="Reply to an open ask or peer message.")
    p_reply.add_argument("--to", help="Message ID to reply to.")
    p_reply.add_argument("--peer", help="Target peer session.")
    p_reply.add_argument("--from", dest="from_session", help="Sender session ID.")
    p_reply.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_reply.add_argument("--priority", choices=("now", "next", "later"), default="next", help="Delivery priority.")
    p_reply.add_argument("--summary", help="Short one-line summary.")
    p_reply.add_argument("--message-id", help="Reuse to retry the same reply from this session.")
    p_reply.add_argument("--json", action="store_true", help="Output JSON.")
    p_reply.add_argument("message", nargs="*", help="Reply body (or '-' / piped stdin).")
    p_reply.set_defaults(func=_cmd_reply)

    # inbox
    p_inbox = sub.add_parser("inbox", help="Inspect or claim pending inbox messages.")
    p_inbox.add_argument("--session", help="Session ID (defaults to harness env).")
    p_inbox.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_inbox.add_argument("--recent", action="store_true", help="Read up to 10 recent deliveries without claiming mail.")
    p_inbox.add_argument("--brief", action="store_true", help="Preview the last minute's newest delivery with --recent.")
    p_inbox.add_argument("--claim", action="store_true", help="Atomically claim and format pending messages.")
    p_inbox.add_argument("--priorities", help="Comma-separated priorities (e.g. now,next,later).")
    p_inbox.add_argument("--include-held", action="store_true", help="Include messages held by inbound_policy=hold.")
    p_inbox.add_argument("--json", action="store_true", help="Output JSON.")
    p_inbox.set_defaults(func=_cmd_inbox)

    # approve
    p_approve = sub.add_parser("approve", help="Approve a held inbound message.")
    p_approve.add_argument("--session", help="Target session ID (defaults to harness env).")
    p_approve.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_approve.add_argument("--id", required=True, help="Message ID to approve.")
    p_approve.add_argument("--json", action="store_true", help="Output JSON.")
    p_approve.set_defaults(func=lambda a: _cmd_approve_reject(a, True))

    # reject
    p_reject = sub.add_parser("reject", help="Reject a held inbound message.")
    p_reject.add_argument("--session", help="Target session ID (defaults to harness env).")
    p_reject.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_reject.add_argument("--id", required=True, help="Message ID to reject.")
    p_reject.add_argument("--json", action="store_true", help="Output JSON.")
    p_reject.set_defaults(func=lambda a: _cmd_approve_reject(a, False))

    # cancel
    p_cancel = sub.add_parser("cancel", help="Cancel an outbound message.")
    p_cancel.add_argument("--id", required=True, help="Message ID to cancel.")
    p_cancel.add_argument("--from", dest="from_session", help="Sender session ID (defaults to harness env).")
    p_cancel.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_cancel.add_argument("--json", action="store_true", help="Output JSON.")
    p_cancel.set_defaults(func=_cmd_cancel)

    # rename
    p_rename = sub.add_parser("rename", help="Update session name, inbound policy, or status.")
    p_rename.add_argument("--session", help="Session ID (defaults to harness env).")
    p_rename.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_rename.add_argument("--name", help="New human-readable session name.")
    p_rename.add_argument("--policy", choices=("allow", "hold", "refuse"), help="Inbound message policy.")
    p_rename.add_argument("--status", choices=("idle", "busy"), help="Session status.")
    p_rename.add_argument("--detail", help="Status detail text.")
    p_rename.add_argument("--json", action="store_true", help="Output JSON.")
    p_rename.set_defaults(func=_cmd_rename)

    # status
    p_status = sub.add_parser("status", help="Show broker health, active sessions, and queue depth.")
    p_status.add_argument("--json", action="store_true", help="Output JSON.")
    p_status.set_defaults(func=_cmd_status)

    # doctor
    p_doctor = sub.add_parser("doctor", help="Run broker and local environment diagnostics.")
    p_doctor.add_argument("--json", action="store_true", help="Output JSON.")
    p_doctor.set_defaults(func=_cmd_doctor)

    # broker
    p_broker = sub.add_parser("broker", help="Start, stop or inspect the local broker.")
    p_broker.add_argument("broker_action", choices=("start", "stop", "status"), help="Broker lifecycle action.")
    p_broker.add_argument("--json", action="store_true", help="Output JSON.")
    p_broker.set_defaults(func=_cmd_broker)

    # relay
    p_relay = sub.add_parser(
        "relay",
        help="Manage the session-owned Antigravity idle push-wake relay.",
    )
    p_relay.add_argument("relay_action", choices=("start", "stop", "status"), help="Relay lifecycle action.")
    p_relay.add_argument("--session", help="Antigravity conversation ID (defaults to ANTIGRAVITY_CONVERSATION_ID).")
    p_relay.add_argument("--cwd", help="Session working directory (defaults to current directory).")
    p_relay.add_argument("--parent-pid", type=int, help="Owning agy PID to monitor (auto-detected if omitted).")
    p_relay.add_argument("--status", choices=("idle", "busy"), default="busy", help="Initial presence status on subscribe (default: busy).")
    p_relay.add_argument("--token", default=argparse.SUPPRESS, help=_token_help)
    p_relay.add_argument("--json", action="store_true", help="Output JSON.")
    p_relay.set_defaults(func=_cmd_relay)

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    args.socket = os.path.abspath(os.path.expanduser(args.socket))
    want_json = bool(getattr(args, "json", False))
    if getattr(args, "message_id", "") is None:
        args.message_id = proto.new_id("msg_")
    try:
        return int(args.func(args))
    except intercom_client.IntercomClientError as exc:
        if want_json:
            _print_json({"ok": False, "code": exc.code, "error": exc.message, "payload": exc.payload})
        else:
            safe = "".join(c if c.isprintable() else " " for c in exc.message)
            print(f"Error [{exc.code}]: {proto.sanitize_attr(safe, None)}", file=sys.stderr)
        return 1
    except intercom_client.BrokerUnavailableError as exc:
        text = str(exc)
        if hasattr(args, "one_off") and not isinstance(
            exc.__cause__, (ConnectionRefusedError, FileNotFoundError)
        ):
            text += ". It may have been delivered."
            if not args.one_off:  # a one-off sender gets a new ID on every run
                text += f" To retry, repeat it with --message-id {args.message_id}"
        if want_json:
            _print_json({"ok": False, "code": "E_BROKER_UNAVAILABLE", "error": text})
        else:
            print(f"Error [E_BROKER_UNAVAILABLE]: {text}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    except BrokenPipeError:
        return 1
    except (OSError, ValueError) as exc:
        if want_json:
            _print_json({"ok": False, "code": "E_LOCAL", "error": str(exc)})
        else:
            print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
