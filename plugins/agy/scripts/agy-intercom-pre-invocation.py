#!/usr/bin/env python3
"""Antigravity PreInvocation hook for LLM Intercom.

On invocationNum == 0: resets Stop continuation counter, marks session busy
(registering silently if absent), and records genuine human turns to reset the
autonomous loop-breaker (ignoring peer-wake turns).
On every invocation: atomically claims queued peer messages (now/next/later at
invocationNum == 0; now/next mid-turn) and injects them via camelCase
injectSteps.
"""
from __future__ import annotations

import os
import sys
from typing import Any, Dict

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

try:
    import agy_intercom_common as common
    import client as intercom_client
    import protocol as proto
except ImportError:
    if __name__ == "__main__":
        print("{}")
        sys.exit(0)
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

        try:
            invocation_num = int(payload.get("invocationNum", 0))
        except (TypeError, ValueError):
            invocation_num = 0

        cli = intercom_client.IntercomClient(
            socket_path=common.socket_path(),
            timeout=0.45,
            auto_start=False,
        )

        peer_wake = False
        if invocation_num == 0:
            raw_art = payload.get("artifactDirectoryPath")
            artifact_dir = raw_art if isinstance(raw_art, str) and raw_art.strip() else None
            raw_model = payload.get("modelName")
            model_name = (
                raw_model.strip()
                if isinstance(raw_model, str) and raw_model.strip()
                else None
            )
            raw_input = payload.get("lastUserInput")
            last_input = raw_input if isinstance(raw_input, str) else ""

            state = common.load_state(conv_id, artifact_dir)
            state_dirty = False
            if state.get("stop_continuations", 0) != 0:
                state["stop_continuations"] = 0
                state_dirty = True

            sock_path = common.socket_path()
            relay_running = common.is_relay_running(conv_id, sock_path)
            start_relay = not relay_running and common.has_ls_env() and os.path.isfile(common.RELAY_SCRIPT)
            workspace_paths = common.extract_workspace_paths(payload)
            cwd = common.extract_cwd(payload, workspace_paths)
            sess: Dict[str, Any] = {}
            try:
                presence = cli.presence(
                    conv_id, status="busy", model=model_name,
                    delivery_tier="push" if relay_running else "hook",
                )
                sess = presence.get("session") or {}
            except intercom_client.IntercomClientError as exc:
                if exc.code not in ("E_SESSION_NOT_FOUND", "E_PRIVACY_FENCE"):
                    raise
            if not payload.get("cwd") and not workspace_paths:
                cwd = sess.get("cwd") or cwd

            # A detached relay needs a fresh ownership proof from this hook before reparenting, and a
            # conversation reopened in another process belongs to that process.
            agy_pid = common.find_agy_pid()
            if (
                start_relay or not sess or not proto.is_pid_alive(sess.get("pid"))
                or (sess["pid"] != agy_pid and not sess.get("connected"))  # a live relay keeps its row
                or proto.normalize_path(cwd) != sess.get("cwd")
                or any(proto.normalize_path(p) not in sess.get("workspace_paths", []) for p in workspace_paths)
            ):
                headless = common.is_headless(agy_pid)
                reg = cli.register(
                    session_id=conv_id, harness="agy", cwd=cwd, status="busy",
                    delivery_tier="push" if relay_running else "hook",
                    session_pid=agy_pid, workspace_paths=workspace_paths, model=model_name,
                    meta={"headless": headless or None},
                )
                if state["headless"] != headless:
                    state["headless"] = headless
                    state_dirty = True
                if start_relay:
                    reg_token = reg["session"].get("session_token") or ""
                    relay_running = common.ensure_wake_relay_running(
                        conv_id=conv_id, cwd=cwd, workspace_paths=workspace_paths,
                        model_name=model_name, agy_pid=agy_pid, sock_path=sock_path,
                        session_token=reg_token, initial_status="busy",
                    )
            if state.get("relay_spawned") != relay_running:
                state["relay_spawned"] = relay_running
                state_dirty = True

            stripped = last_input.strip()
            if stripped:
                peer_wake = common.is_peer_wake_input(stripped)
                input_hash = common.hash_text(stripped)
                if input_hash != state.get("last_input_hash"):
                    try:
                        if not peer_wake:
                            cli.human_turn(conv_id)
                    except (intercom_client.IntercomClientError, intercom_client.BrokerUnavailableError):
                        pass
                    else:
                        state["last_input_hash"] = input_hash
                        state_dirty = True

            if state_dirty:
                common.save_state(conv_id, state, artifact_dir)

        else:
            common.latch_workspace_fence(cli, conv_id, payload)
            try:
                # A long turn is not an idle hour.
                cli.presence(conv_id, status="busy")
            except intercom_client.IntercomClientError as exc:
                if exc.code != "E_SESSION_NOT_FOUND":
                    raise

        priorities = ("now", "next", "later") if invocation_num == 0 else ("now", "next")
        if common.emit_claim(cli, conv_id, "agy-pre-invocation", priorities, True, wake_only=peer_wake):
            return 0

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
