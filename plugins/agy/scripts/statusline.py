#!/usr/bin/env python3
"""Print one recent delivery for the current Antigravity conversation, if available."""
import json
import os
import subprocess
import sys


def main() -> None:
    sid = os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or os.environ.get("LLM_INTERCOM_SESSION_ID")
    if not sid and not sys.stdin.isatty():
        try:
            state = json.load(sys.stdin)
            if isinstance(state, dict):
                sid = state.get("session_id") or state.get("conversation_id")
        except (OSError, ValueError, RecursionError):
            return
    if not isinstance(sid, str) or not sid or os.environ.get("ANTIGRAVITY_ROOT_CONVERSATION_ID") not in (None, "", sid):
        return
    home = os.path.expanduser(os.environ.get("LLM_INTERCOM_HOME") or "~/.local/share/llm-intercom/intercom")
    try:
        result = subprocess.run(
            [sys.executable, "-B", os.path.join(home, "cli.py"), "inbox", "--recent", "--brief", f"--session={sid}"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=0.75, encoding="utf-8", errors="replace",
        )
        if result.returncode == 0:
            line = " ".join(result.stdout.split())
            if line:
                print(line[:119] + "…" if len(line) > 120 else line)
    except (OSError, subprocess.TimeoutExpired):
        pass


if __name__ == "__main__":
    main()
