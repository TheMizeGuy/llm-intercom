#!/usr/bin/env python3
"""Command hook for llm-intercom: hands waiting peer mail to the main session loop.

UserPromptSubmit claims wakeable mail for a wake line from the mod, which starts a turn
at once. A person's prompt claims nothing: it can be pulled back from the queue, undone
with Esc or run as a forked command, and the mail would go with it. PostToolUse claims
`now`, `next` and all quiet mail while a turn runs. Subagent calls (`agent_id` present)
never claim, because they share the parent's session_id.

Prints nothing when there is nothing to say.
"""
from __future__ import annotations

import json
import os
import sys
from typing import Any, Dict

# Claude Code swaps hook context over 10,000 characters for a 2 KB preview and a file. claim_inbox
# counts each body about twice plus 4096, so this keeps several messages together under that.
CONTEXT_LIMIT = 10_000
CLAIM_BYTES = 23_500
OVERSIZE_NOTE = (
    "The peer message below is too long to show here in full. "
    "Read the saved file named here to get the whole message before you act on it."
)


def _intercom_dir() -> str:
    env_dir = (os.environ.get("LLM_INTERCOM_HOME") or "").strip()
    if env_dir:
        return os.path.expanduser(env_dir)
    return os.path.expanduser("~/.local/share/llm-intercom/intercom")


def _emit(obj: Dict[str, Any]) -> None:
    line = json.dumps(obj, separators=(",", ":"), ensure_ascii=False) + "\n"
    if sys.stdout.write(line) != len(line):
        raise BrokenPipeError("short hook write")
    sys.stdout.flush()


def _emit_context(event: str, context: str, **extra: Any) -> None:
    _emit(dict(extra, hookSpecificOutput={"hookEventName": event, "additionalContext": context}))


def main() -> int:
    claimed_ids = []
    is_wake = False
    try:
        payload = json.loads(sys.stdin.read())
        session_id = str(payload.get("session_id") or "").strip()
        if not session_id:
            return 0
        event = "UserPromptSubmit" if payload.get("hook_event_name") == "UserPromptSubmit" else "PostToolUse"
        at_prompt = event == "UserPromptSubmit"
        prompt = str(payload.get("prompt") or "") if at_prompt else ""
        is_wake = prompt.startswith("Intercom wake:") and not payload.get("agent_id")

        intercom_dir = _intercom_dir()
        if intercom_dir not in sys.path:
            sys.path.insert(0, intercom_dir)

        import protocol as proto

        is_wake = is_wake and proto.is_wake_prompt(prompt)
        cwd = payload.get("cwd")
        fenced = isinstance(cwd, str) and proto.may_be_fenced(cwd)
        may_claim = not payload.get("agent_id") and (is_wake or not at_prompt)
        if not may_claim and not fenced:
            return 0

        import client as intercom_client

        socket_path = os.path.expanduser(os.environ.get("LLM_INTERCOM_SOCKET") or proto.NATIVE_SOCKET_PATH)
        if not os.path.exists(socket_path) and not is_wake:
            return 0
        cli = intercom_client.IntercomClient(
            socket_path=socket_path, timeout=5.0 if at_prompt else 2.0, auto_start=False,
        )
        if fenced:
            # Latch the fence before any claim. A failure here skips the claim.
            cli.presence(session_id, cwd=cwd)
        if not may_claim:
            return 0

        claimer = "claude-user-prompt" if at_prompt else "claude-post-tool"
        resp = cli.call("claim_inbox", {
            "session_id": session_id,
            "priorities": ["now", "next", "later"] if at_prompt else ["now", "next"],
            "include_quiet": not at_prompt,
            "claimer": claimer,
            "max_count": 10,
            "max_total_bytes": CLAIM_BYTES,
            "wake_only": is_wake,
            "format_mode": "idle" if at_prompt else "busy",
        })
        msgs = resp.get("messages") or []
        if not msgs:
            if is_wake and proto.is_pointer_wake(prompt):
                _emit({"decision": "block", "reason": "Intercom: that message was already read.",
                       "hookSpecificOutput": {"hookEventName": event, "suppressOriginalPrompt": True}})
            return 0
        claimed_ids = [m["message_id"] for m in msgs]

        block = str(resp.get("formatted_block") or "").strip()
        if not block:
            raise ValueError("empty claim result")
        if len(block.encode("utf-16-le", "surrogatepass")) // 2 > CONTEXT_LIMIT:
            block = f"{OVERSIZE_NOTE}\n\n{block}"
        _emit_context(event, block, systemMessage=resp.get("display_notice") or proto.delivery_notice(msgs))
    except Exception:
        try:
            if claimed_ids:
                cli.rollback_claim(
                    session_id, claimed_ids,
                    expected_claimer=claimer,
                    detail=f"{event} delivery failed",
                )
        except Exception:
            pass
        try:
            if is_wake:
                _emit_context(event, "[intercom] Peer mail is waiting but could not be read just now. "
                                     "Call intercom_check_inbox to read it.")
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
