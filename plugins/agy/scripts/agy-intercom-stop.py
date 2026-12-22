#!/usr/bin/env python3
"""Antigravity Stop hook for LLM Intercom.

On normal completion (NO_TOOL_CALL) when not already in a Stop continuation
(and under the continuation cap, and not in a one-shot run), atomically claims
any messages that arrived during final synthesis and continues the turn while
staying busy. Only marks session presence idle on paths that actually end the
turn (`{}`).
"""
from __future__ import annotations

import os
import sys

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

try:
    import agy_intercom_common as common
    import client as intercom_client
except ImportError:
    if __name__ == "__main__":
        print("{}")
        sys.exit(0)
    raise

MAX_STOP_CONTINUATIONS = 2


def _mark_idle(cli: intercom_client.IntercomClient, conv_id: str) -> None:
    try:
        cli.presence(conv_id, status="idle")
    except intercom_client.IntercomClientError as exc:
        if exc.code != "E_SESSION_NOT_FOUND":
            raise


def main() -> int:
    try:
        payload = common.read_stdin_json()
        if not payload:
            common.emit_json({})
            return 0

        conv_id = str(payload.get("conversationId") or "").strip()
        if not conv_id or not common.is_root_conversation(conv_id, payload):
            common.latch_root_fence(payload)
            common.emit_json({})
            return 0

        termination_reason = str(payload.get("terminationReason") or "")
        continuation_active = bool(payload.get("continuationActive", False))
        raw_art = payload.get("artifactDirectoryPath")
        artifact_dir = raw_art if isinstance(raw_art, str) and raw_art.strip() else None

        cli = intercom_client.IntercomClient(
            socket_path=common.socket_path(),
            timeout=0.45,
            auto_start=False,
        )

        common.latch_workspace_fence(cli, conv_id, payload)
        if termination_reason == "NO_TOOL_CALL" and not continuation_active:
            state = common.load_state(conv_id, artifact_dir)
            stop_continuations = int(state.get("stop_continuations") or 0)
            # A one-shot run's final answer is its output; mail here would replace it.
            if stop_continuations < MAX_STOP_CONTINUATIONS and not state["headless"]:
                if common.emit_claim(cli, conv_id, "agy-stop", ("now", "next", "later"), False, wake_only=True):
                    state["stop_continuations"] = stop_continuations + 1
                    common.save_state(conv_id, state, artifact_dir)
                    return 0

        _mark_idle(cli, conv_id)
        common.emit_json({})
        return 0
    except Exception:
        try:
            common.emit_json({})
        except (OSError, ValueError):
            pass
        return 0


if __name__ == "__main__":
    sys.exit(main())
