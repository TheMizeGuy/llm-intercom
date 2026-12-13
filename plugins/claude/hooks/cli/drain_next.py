#!/usr/bin/env python3
"""Code-Mode-safe PostToolUse command hook for llm-intercom.

Drains queued `now` and `next` peer messages for the main session loop and
returns them as PostToolUse `additionalContext`. Subagent tool calls (`agent_id`
present) are skipped so throwaway subagents never consume main-loop mail.

Returns an empty result when the broker is unavailable.
Python 3.9+ compatible, zero third-party dependencies.
"""
from __future__ import annotations

import json
import os
import sys
from typing import Any, Dict


def _intercom_dir() -> str:
    env_dir = (os.environ.get("LLM_INTERCOM_HOME") or "").strip()
    if env_dir:
        return os.path.expanduser(env_dir)
    return os.path.expanduser("~/.local/share/llm-intercom/intercom")


def _emit(obj: Dict[str, Any]) -> None:
    line = json.dumps(obj, separators=(",", ":"), ensure_ascii=False) + "\n"
    if sys.stdout.write(line) != len(line):
        raise BrokenPipeError("short PostToolUse write")
    sys.stdout.flush()


def main() -> int:
    claimed_ids = []
    try:
        raw = sys.stdin.read()
        if not raw or not raw.strip():
            _emit({})
            return 0
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            _emit({})
            return 0

        # Subagent PostToolUse shares the parent session_id; never drain main-loop mail there.
        if payload.get("agent_id"):
            _emit({})
            return 0

        session_id = str(payload.get("session_id") or "").strip()
        if not session_id:
            _emit({})
            return 0

        intercom_dir = _intercom_dir()
        if intercom_dir not in sys.path:
            sys.path.insert(0, intercom_dir)

        import client as intercom_client
        import protocol as proto

        socket_path = os.path.expanduser(os.environ.get("LLM_INTERCOM_SOCKET") or proto.NATIVE_SOCKET_PATH)
        if not socket_path or not os.path.exists(socket_path):
            _emit({})
            return 0

        cli = intercom_client.IntercomClient(
            socket_path=socket_path,
            timeout=0.4,
            auto_start=False,
        )
        resp = cli.claim_inbox(
            session_id=session_id,
            priorities=["now", "next"],
            claimer="claude-post-tool",
            max_count=10,
            format_mode="busy",
            timeout=0.4,
        )
        msgs = resp.get("messages") or []
        if not msgs:
            _emit({})
            return 0
        claimed_ids = [m["message_id"] for m in msgs]

        block = str(resp.get("formatted_block") or "").strip()
        if not block:
            block = "\n\n".join(
                proto.format_inbound_message(m, is_busy=True) for m in msgs
            ).strip()
        if not block:
            raise ValueError("empty claim result")

        _emit(
            {
                "systemMessage": resp.get("display_notice") or proto.delivery_notice(msgs),
                "hookSpecificOutput": {
                    "hookEventName": "PostToolUse",
                    "additionalContext": block,
                }
            }
        )
        return 0
    except Exception:
        if claimed_ids:
            try:
                cli.rollback_claim(
                    session_id, claimed_ids,
                    expected_claimer="claude-post-tool",
                    detail="PostToolUse delivery failed",
                    timeout=0.4,
                )
            except Exception:
                pass
        try:
            _emit({})
        except Exception:
            pass
        return 0


if __name__ == "__main__":
    sys.exit(main())
