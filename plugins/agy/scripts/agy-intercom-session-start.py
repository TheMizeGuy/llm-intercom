#!/usr/bin/env python3
"""Antigravity SessionStart hook for LLM Intercom.

Registers the conversation with the local LLM Intercom broker and, for root
conversations with Antigravity Language Server credentials in env, spawns the
detached RAM-only `agy_wake_relay.py` push daemon. Fails open with `{}` on any
broker error.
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

        workspace_paths = common.extract_workspace_paths(payload)
        cwd = common.extract_cwd(payload, workspace_paths)
        raw_model = payload.get("modelName")
        model_name = raw_model.strip() if isinstance(raw_model, str) and raw_model.strip() else None
        raw_art = payload.get("artifactDirectoryPath")
        artifact_dir = raw_art if isinstance(raw_art, str) and raw_art.strip() else None

        has_ls_env = common.has_ls_env()
        relay_already_running = common.is_relay_running(conv_id, common.socket_path())
        will_spawn_relay = (has_ls_env and os.path.isfile(common.RELAY_SCRIPT)) or relay_already_running
        delivery_tier = "push" if will_spawn_relay else "hook"

        agy_pid = common.find_agy_pid()
        headless = common.is_headless(agy_pid)
        sock_path = common.socket_path()
        auto_start = os.environ.get("LLM_INTERCOM_AUTO_START", "1").strip().lower() not in (
            "0",
            "false",
            "no",
        )

        cli = intercom_client.IntercomClient(
            socket_path=sock_path,
            timeout=0.8,
            auto_start=auto_start,
        )
        reg_kwargs: Dict[str, Any] = {
            "session_id": conv_id,
            "harness": "agy",
            "cwd": cwd,
            "delivery_tier": delivery_tier,
            "session_pid": agy_pid,
            "meta": {"headless": headless or None},
        }
        if workspace_paths:
            reg_kwargs["workspace_paths"] = workspace_paths
        if model_name:
            reg_kwargs["model"] = model_name

        already_held = False
        try:
            resp = cli.register(**reg_kwargs)
        except intercom_client.IntercomClientError as exc:
            if exc.code == "E_PRIVACY_FENCE":
                common.emit_system_message("[intercom] Private session offline. Resume with its original owner or bound session token.")
                return 0
            if exc.code == "E_SESSION_HELD":
                already_held = True
                resp = {}
            else:
                raise
        sess = resp.get("session") if isinstance(resp, dict) else None
        ref = (
            str(sess.get("ref"))
            if isinstance(sess, dict) and sess.get("ref")
            else proto.session_ref(conv_id)
        )
        fence = (
            str(sess.get("privacy_fence"))
            if isinstance(sess, dict)
            and isinstance(sess.get("privacy_fence"), str)
            and sess.get("privacy_fence")
            else ""
        )
        token = (
            str(sess.get("session_token"))
            if isinstance(sess, dict)
            and isinstance(sess.get("session_token"), str)
            and sess.get("session_token")
            else ""
        )

        relay_spawned = (already_held and will_spawn_relay) or relay_already_running
        if will_spawn_relay and not already_held and not relay_already_running:
            relay_spawned = common.ensure_wake_relay_running(
                conv_id=conv_id,
                cwd=cwd,
                workspace_paths=workspace_paths,
                model_name=model_name,
                agy_pid=agy_pid,
                sock_path=sock_path,
                session_token=token,
                initial_status="idle",
            )
            if not relay_spawned:
                delivery_tier = "hook"
                try:
                    pres_kwargs: Dict[str, Any] = {"delivery_tier": "hook"}
                    if token:
                        pres_kwargs["session_token"] = token
                    cli.presence(conv_id, **pres_kwargs)
                except Exception:
                    pass

        state = common.load_state(conv_id, artifact_dir)
        state["relay_spawned"] = relay_spawned
        state["stop_continuations"] = 0
        state["headless"] = headless
        common.save_state(conv_id, state, artifact_dir)

        fence_part = f" fence={fence} token={token}" if fence and token else ""
        banner = (
            f"[intercom] session={conv_id} ref={ref} harness=agy tier={delivery_tier}{fence_part} "
            f'(pass from_session="{conv_id}" to intercom MCP tools)'
        )
        common.emit_system_message(banner)
        return 0
    except Exception:
        common.emit_json({})
        return 0


if __name__ == "__main__":
    sys.exit(main())
