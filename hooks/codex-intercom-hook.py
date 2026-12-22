#!/usr/bin/env python3
"""Codex CLI hook for llm-intercom.

Handles all four Codex CLI hook events via `payload.get("hook_event_name")`
or `--event <Name>` override:
  - SessionStart: register Codex session (`daemon-wake`) and inject session banner.
  - UserPromptSubmit: reset loop-breaker on human prompts, mark `busy`
    (registering transparently on resumed threads), and drain queued messages.
    A pointer wake whose mail was already read is blocked, so it costs no turn.
  - PostToolUse: mark `busy`, then atomically claim `now`/`next` peer messages.
  - Stop: unless `stop_hook_active`, drain `now`/`next`/`later` via a flat
    `{"decision": "block", "reason": ..., "systemMessage": ...}` response while
    staying `busy`; only mark `idle` when actually returning `{}`.
In a subagent every event returns `{}`; only the root's privacy fence is latched.

Deliveries use `systemMessage` for the human preview and a separate untrusted
frame for model context. Errors fail open with `{}` and exit 0.
"""
from __future__ import annotations

from contextlib import ExitStack
import json
import os
import sys
from typing import Any, Dict, Optional

_EVENT_ALIASES = {
    "sessionstart": "SessionStart",
    "session_start": "SessionStart",
    "userpromptsubmit": "UserPromptSubmit",
    "user_prompt_submit": "UserPromptSubmit",
    "posttooluse": "PostToolUse",
    "post_tool_use": "PostToolUse",
    "stop": "Stop",
}


def _parse_event_arg(argv: list[str]) -> Optional[str]:
    i = 1
    n = len(argv)
    while i < n:
        arg = argv[i]
        if arg == "--event" and i + 1 < n:
            return argv[i + 1]
        if arg.startswith("--event="):
            return arg.split("=", 1)[1]
        i += 1
    return None


def _normalize_event(raw: Any) -> str:
    if not isinstance(raw, str):
        return ""
    s = raw.strip()
    if s in ("SessionStart", "UserPromptSubmit", "PostToolUse", "Stop"):
        return s
    return _EVENT_ALIASES.get(s.lower(), "")


def _resolve_socket_path() -> str:
    env_sock = (os.environ.get("LLM_INTERCOM_SOCKET") or "").strip()
    return os.path.expanduser(env_sock or "~/.local/state/llm-intercom/broker.sock")


def _auto_start_disabled() -> bool:
    raw = (os.environ.get("LLM_INTERCOM_NO_AUTO_START") or "").strip().lower()
    return raw in ("1", "true", "yes")


def _load_intercom():
    runtime = (os.environ.get("LLM_INTERCOM_HOME") or "").strip()
    intercom_dir = os.path.expanduser(runtime or "~/.local/share/llm-intercom/intercom")
    if intercom_dir not in sys.path:
        sys.path.insert(0, intercom_dir)
    import client as iclient  # type: ignore
    import protocol as proto  # type: ignore

    return proto, iclient


def _extract_session_id(payload: Dict[str, Any]) -> str:
    for key in ("session_id", "thread_id"):
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    if "session_id" in payload or "thread_id" in payload:
        return ""
    env_val = (os.environ.get("CODEX_THREAD_ID") or "").strip()
    return env_val


def _extract_cwd(payload: Dict[str, Any]) -> str:
    val = payload.get("cwd")
    if isinstance(val, str) and val.strip():
        return val.strip()
    try:
        return os.getcwd()
    except OSError:
        return os.path.expanduser("~")


def _handle_session_start(payload: Dict[str, Any], sid: str, cwd: str) -> Dict[str, Any]:
    sock_path = _resolve_socket_path()
    allow_auto = not _auto_start_disabled()
    if not allow_auto and not os.path.exists(sock_path):
        return {}

    proto, iclient = _load_intercom()
    codex_pid = proto.find_ancestor_pid(["codex", "codex-cli"])
    client = iclient.IntercomClient(
        socket_path=sock_path,
        timeout=0.8,
        auto_start=allow_auto,
    )
    reg_kwargs: Dict[str, Any] = {
        "session_id": sid,
        "harness": "codex",
        "delivery_tier": "daemon-wake",
        # Codex compacts only inside a running turn.
        "status": "busy" if payload.get("source") == "compact" else "idle",
        "session_pid": codex_pid,
        "cwd": cwd,
    }
    model = payload.get("model")
    if isinstance(model, str) and model.strip():
        reg_kwargs["model"] = model.strip()
    perm = payload.get("permission_mode")
    if isinstance(perm, str) and perm.strip():
        reg_kwargs["permission_mode"] = perm.strip()

    try:
        resp = client.register(**reg_kwargs)
    except iclient.IntercomClientError as exc:
        if exc.code != "E_PRIVACY_FENCE":
            raise
        return {"hookSpecificOutput": {
            "hookEventName": "SessionStart",
            "additionalContext": "[intercom] Private session offline. Resume with its original owner or bound session token.",
        }}
    sess = resp.get("session") if isinstance(resp, dict) else None
    ref = (
        sess.get("ref")
        if isinstance(sess, dict) and isinstance(sess.get("ref"), str) and sess.get("ref")
        else proto.session_ref(sid)
    )
    fence = (
        sess.get("privacy_fence")
        if isinstance(sess, dict)
        and isinstance(sess.get("privacy_fence"), str)
        and sess.get("privacy_fence")
        else ""
    )
    token = (
        sess.get("session_token")
        if isinstance(sess, dict)
        and isinstance(sess.get("session_token"), str)
        and sess.get("session_token")
        else ""
    )
    fence_part = f" fence={fence} token={token}" if fence and token else ""
    ctx = (
        f"[intercom] session={sid} ref={ref} harness=codex tier=daemon-wake{fence_part} "
        f'(pass from_session="{sid}" to intercom MCP tools)'
    )
    return {
        "hookSpecificOutput": {
            "hookEventName": "SessionStart",
            "additionalContext": ctx,
        }
    }


def _claim(
    client: Any, sid: str, claimer: str, on_failure: Optional[ExitStack],
    priorities: tuple[str, ...] = ("now", "next", "later"), mode: str = "busy", wake_only: bool = False,
) -> tuple[str, str]:
    if on_failure is not None and mode == "idle":
        on_failure.callback(client.presence, sid, status="idle")
    claimed = client.claim_inbox(
        sid, priorities=priorities, claimer=claimer, format_mode=mode, wake_only=wake_only,
    )
    msgs = claimed.get("messages")
    if not msgs:
        return "", ""
    if on_failure is not None:
        on_failure.callback(
            client.rollback_claim, sid, [m["message_id"] for m in msgs],
            expected_claimer=claimer, detail="hook output failed",
        )
    formatted = claimed.get("formatted_block")
    if not isinstance(formatted, str) or not formatted.strip():
        proto, _ = _load_intercom()
        formatted = "\n\n".join(proto.format_inbound_message(m, is_busy=mode == "busy") for m in msgs)
    if not formatted.strip():
        raise ValueError("empty intercom delivery")
    notice = claimed.get("display_notice")
    if not notice:
        proto, _ = _load_intercom()
        notice = proto.delivery_notice(msgs)
    return formatted, notice


def _handle_user_prompt_submit(
    payload: Dict[str, Any], sid: str, cwd: str, on_failure: Optional[ExitStack]
) -> Dict[str, Any]:
    sock_path = _resolve_socket_path()
    allow_auto = not _auto_start_disabled() and not (os.environ.get("LLM_INTERCOM_SOCKET") or "").strip()
    if not allow_auto and not os.path.exists(sock_path):
        return {}

    proto, iclient = _load_intercom()
    raw_prompt = payload.get("prompt")
    if not isinstance(raw_prompt, str) or not raw_prompt:
        raw_prompt = payload.get("user_prompt")
    prompt = raw_prompt if isinstance(raw_prompt, str) else ""

    client = iclient.IntercomClient(
        socket_path=sock_path,
        timeout=0.8 if allow_auto and not os.path.exists(sock_path) else 0.45,
        auto_start=allow_auto,
    )
    need_register = False
    codex_pid = proto.find_ancestor_pid(["codex", "codex-cli"])
    try:
        pres = client.presence(sid, status="busy")
        sess = pres.get("session") if isinstance(pres, dict) else None
        if (
            not isinstance(sess, dict)
            or sess.get("pid") != codex_pid
            or (payload.get("cwd") and proto.normalize_path(cwd) != sess.get("cwd"))
        ):
            need_register = True
    except iclient.IntercomClientError as exc:
        if exc.code in ("E_SESSION_NOT_FOUND", "E_PRIVACY_FENCE"):
            need_register = True
        else:
            raise

    if need_register:
        reg_kwargs: Dict[str, Any] = {
            "session_id": sid,
            "harness": "codex",
            "delivery_tier": "daemon-wake",
            "status": "busy",
            "session_pid": codex_pid,
            "cwd": cwd,
        }
        model = payload.get("model")
        if isinstance(model, str) and model.strip():
            reg_kwargs["model"] = model.strip()
        perm = payload.get("permission_mode")
        if isinstance(perm, str) and perm.strip():
            reg_kwargs["permission_mode"] = perm.strip()
        client.register(**reg_kwargs)

    peer_wake = proto.is_peer_wake_text(prompt)
    if prompt.strip() and not peer_wake:
        client.human_turn(sid)

    formatted, notice = _claim(client, sid, "codex-user-prompt", on_failure, wake_only=peer_wake)
    if formatted:
        return {
            "systemMessage": notice,
            "hookSpecificOutput": {
                "hookEventName": "UserPromptSubmit",
                "additionalContext": formatted,
            }
        }
    if proto.is_pointer_wake(prompt):
        # Codex runs no Stop hook after a blocked prompt.
        client.presence(sid, status="idle")
        return {"decision": "block", "reason": "[intercom] That message was already delivered."}
    return {}


def _turn_client(payload: Dict[str, Any], sid: str) -> Any:
    sock_path = _resolve_socket_path()
    if not os.path.exists(sock_path):
        return None

    proto, iclient = _load_intercom()
    client = iclient.IntercomClient(
        socket_path=sock_path,
        timeout=0.4,
        auto_start=False,
    )
    cwd = payload.get("cwd")
    if isinstance(cwd, str) and cwd.strip() and proto.may_be_fenced(cwd.strip()):
        client.presence(sid, cwd=cwd.strip())
    return client


def _handle_post_tool_use(
    payload: Dict[str, Any], sid: str, on_failure: Optional[ExitStack]
) -> Dict[str, Any]:
    client = _turn_client(payload, sid)
    if client is None:
        return {}
    client.presence(sid, status="busy")
    formatted, notice = _claim(client, sid, "codex-post-tool", on_failure, priorities=("now", "next"))
    if formatted:
        return {
            "systemMessage": notice,
            "hookSpecificOutput": {
                "hookEventName": "PostToolUse",
                "additionalContext": formatted,
            }
        }
    return {}


def _handle_stop(
    payload: Dict[str, Any], sid: str, on_failure: Optional[ExitStack]
) -> Dict[str, Any]:
    client = _turn_client(payload, sid)
    if client is None:
        return {}

    if not payload.get("stop_hook_active"):
        formatted, notice = _claim(client, sid, "codex-stop", on_failure, mode="idle", wake_only=True)
        if formatted:
            return {"decision": "block", "reason": formatted, "systemMessage": notice}

    client.presence(sid, status="idle")
    return {}


def _is_review_subagent(payload: Dict[str, Any], sid: str) -> bool:
    """/review runs a subagent whose hooks carry no agent_id. Its rollout is not named after the session."""
    path = payload.get("transcript_path")
    if not isinstance(path, str) or not path or sid in os.path.basename(path):
        return False
    try:
        with open(path, "r", encoding="utf-8") as fh:
            source = json.loads(fh.readline())["payload"]["source"]
        return isinstance(source, dict) and "subagent" in source
    except (OSError, ValueError, KeyError, TypeError):
        return False


def handle_event(
    payload: Dict[str, Any], event_override: Optional[str] = None,
    on_failure: Optional[ExitStack] = None,
) -> Dict[str, Any]:
    event = _normalize_event(event_override if event_override else payload.get("hook_event_name"))
    if not event:
        return {}
    sid = _extract_session_id(payload)
    if not sid:
        return {}
    if payload.get("agent_id") or _is_review_subagent(payload, sid):
        # A subagent's hook carries the root's session_id.
        _turn_client(payload, sid)
        return {}
    cwd = _extract_cwd(payload)
    if event in ("PostToolUse", "Stop"):
        handler = _handle_post_tool_use if event == "PostToolUse" else _handle_stop
        try:
            return handler(payload, sid, on_failure)
        except Exception as exc:
            proto, iclient = _load_intercom()
            if not isinstance(exc, iclient.IntercomClientError) or exc.code != "E_SESSION_NOT_FOUND":
                raise
            if not payload.get("session_id") and not payload.get("thread_id"):
                raise
            client = iclient.IntercomClient(socket_path=_resolve_socket_path(), timeout=0.45, auto_start=False)
            client.register(
                session_id=sid, harness="codex", cwd=cwd, status="busy", delivery_tier="daemon-wake",
                session_pid=proto.find_ancestor_pid(["codex", "codex-cli"]),
            )
            return handler(payload, sid, on_failure)
    if event == "SessionStart":
        return _handle_session_start(payload, sid, cwd)
    if event == "UserPromptSubmit":
        return _handle_user_prompt_submit(payload, sid, cwd, on_failure)
    return {}


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw and raw.strip() else {}
    except Exception:
        payload = {}
    if not isinstance(payload, dict):
        payload = {}

    event_override = _parse_event_arg(sys.argv)
    try:
        with ExitStack() as on_failure:
            out = handle_event(payload, event_override=event_override, on_failure=on_failure) if payload else {}
            sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
            sys.stdout.flush()
            on_failure.pop_all()
    except Exception:
        try:
            sys.stdout.write("{}\n")
            sys.stdout.flush()
        except (OSError, ValueError):
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
