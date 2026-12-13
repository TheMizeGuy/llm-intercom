#!/usr/bin/env python3
"""Print setup instructions for one CLI. Does not read or edit its settings."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shlex


def codex(root: Path) -> str:
    hook = shlex.join(["python3", "-B", str(root / "hooks/codex-intercom-hook.py")])
    args = ["-B", "-u", str(root / "mcp-servers/intercom/server.py")]
    lines = [
        "[mcp_servers.intercom]",
        'command = "python3"',
        f"args = {json.dumps(args, ensure_ascii=False)}",
        "tool_timeout_sec = 610",
        'env_vars = ["LLM_INTERCOM_SOCKET", "LLM_INTERCOM_FENCES", "LLM_INTERCOM_CODEX_BIN"]',
        "",
        "[mcp_servers.intercom.env]",
        'LLM_INTERCOM_HARNESS = "codex"',
    ]
    for event in ("SessionStart", "UserPromptSubmit", "PostToolUse", "Stop"):
        lines.extend(["", f"[[hooks.{event}]]"])
        if event == "PostToolUse":
            lines.append('matcher = ".*"')
        command = json.dumps(f"{hook} --event {event}", ensure_ascii=False)
        lines.extend([f"[[hooks.{event}.hooks]]", 'type = "command"', f"command = {command}", "timeout = 5"])
    return "\n".join(lines)


def setup(harness: str, root: Path) -> str:
    if harness == "codex":
        return codex(root)
    if harness == "agy":
        return shlex.join(["agy", "plugin", "install", str(root / "plugins/agy")])
    return shlex.join(["claude", "--plugin-dir", str(root / "plugins/claude"),
                       "--plugin-dir", str(root / "plugins/claude-display")])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("harness", choices=("codex", "claude", "agy"))
    print(setup(parser.parse_args().harness, Path.home() / ".local/share/llm-intercom"))
