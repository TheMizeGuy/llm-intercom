#!/usr/bin/env python3
"""PreToolUse hook on intercom_check_inbox: a subagent may not claim the main session's mail.

The MCP server cannot tell them apart, because subagents share the session's process.
Prints nothing for every other call, and on any error.
"""
import json
import sys


def main() -> int:
    try:
        payload = json.load(sys.stdin)
        action = (payload.get("tool_input") or {}).get("action") or "claim"
        if payload.get("agent_id") and str(action).strip().lower() not in ("peek", "cancel"):
            print(json.dumps({"hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": (
                    "llm-intercom: only the main session can claim its inbox. "
                    "Instead: use action=peek, or report back that mail is waiting so the main session reads it."
                ),
            }}))
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
