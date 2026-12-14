"""Claude bridge and PostToolUse handoff regressions on isolated sockets."""
from __future__ import annotations

import io
import json
import os
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from claude_bridge import ClaudeIntercomBridge, _MAX_RPC_WORKERS
from test_adversarial import IsolatedBroker

ROOT = Path(__file__).resolve().parents[1]
PLUGIN = ROOT / "plugins/claude"
DRAIN = PLUGIN / "hooks/cli/drain_next.py"


class ClaudeBridgeTests(unittest.TestCase):
    def test_plugin_mcp_command_works_from_installed_and_checkout_layouts(self) -> None:
        server = json.loads((PLUGIN / ".mcp.json").read_text())["intercom"]
        self.assertEqual(server["command"], "python3")
        with tempfile.TemporaryDirectory(prefix="intercom home ") as home:
            install = Path(home) / ".local/share/llm-intercom"
            install.parent.mkdir(parents=True)
            install.symlink_to(ROOT, target_is_directory=True)
            for source in (None, ROOT / "intercom"):
                with self.subTest(source=source):
                    env = {"PATH": os.environ["PATH"], "HOME": home, **server["env"]}
                    if source:
                        env["LLM_INTERCOM_HOME"] = str(source)
                    request = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
                    proc = subprocess.run(
                        [server["command"], *server["args"]], env=env, cwd=home,
                        text=True, input=json.dumps(request) + "\n", capture_output=True,
                        check=True, timeout=5,
                    )
                    self.assertEqual(json.loads(proc.stdout), {"jsonrpc": "2.0", "id": 1, "result": {}})

    def test_post_tool_command_uses_configured_modules_and_socket(self) -> None:
        manifest = json.loads((PLUGIN / "hooks/hooks.json").read_text())
        command = manifest["hooks"]["PostToolUse"][0]["hooks"][0]
        self.assertEqual(command["command"], "python3")
        args = [arg.replace("${CLAUDE_PLUGIN_ROOT}", str(PLUGIN)) for arg in command["args"]]
        with IsolatedBroker() as env:
            cli = env.client()
            cli.register(session_id="sender", harness="agy", cwd=env.unfenced_cwd)
            cli.register(session_id="receiver", harness="claude", cwd=env.unfenced_cwd)
            cli.send("sender", "receiver", "test payload", summary="test summary")
            child_env = env.build_env()
            child_env.update(HOME=env.tmpdir, LLM_INTERCOM_HOME=str(ROOT / "intercom"))
            proc = subprocess.run(
                [command["command"], *args], env=child_env, cwd=env.unfenced_cwd,
                text=True, input=json.dumps({"session_id": "receiver"}), capture_output=True,
                check=True, timeout=5,
            )
            output = json.loads(proc.stdout)
            self.assertIn("test payload", output["hookSpecificOutput"]["additionalContext"])
            self.assertIn("test summary", output["systemMessage"])
            self.assertNotIn("test payload", output["systemMessage"])
            self.assertNotIn("<cross-session-message", output["systemMessage"])
            self.assertEqual(cli.claim_inbox("receiver")["count"], 0)

    def test_saturated_workers_do_not_spawn_waiting_threads(self) -> None:
        bridge = ClaudeIntercomBridge("receiver", "/", socket_path="/unused")
        for _ in range(_MAX_RPC_WORKERS):
            self.assertTrue(bridge._rpc_sem.acquire(blocking=False))
        with mock.patch("threading.Thread") as thread, mock.patch("sys.stdout", new_callable=io.StringIO) as out:
            bridge._spawn_rpc_worker({"req_id": "busy", "op": "list_peers"})
        thread.assert_not_called()
        response = json.loads(out.getvalue())
        self.assertEqual(response["code"], "E_BRIDGE_BUSY")
        self.assertEqual(response["req_id"], "busy")

    def test_reconnect_does_not_resubmit_a_previous_policy(self) -> None:
        bridge = ClaudeIntercomBridge("receiver", "/", socket_path="/unused")
        response = {"ok": True, "session": {"inbound_policy": "hold"}}
        with mock.patch("client.IntercomClient.call", return_value=response), mock.patch("sys.stdout", io.StringIO()):
            bridge._execute_rpc({
                "op": "presence", "req_id": "policy",
                "payload": {"session_id": "receiver", "inbound_policy": "hold", "owner_origin": "composer"},
            })
        self.assertNotIn("inbound_policy", bridge._subscribe_payload())

    def test_legacy_startup_presence_cannot_reapply_policy(self) -> None:
        bridge = ClaudeIntercomBridge("receiver", "/", socket_path="/unused")
        bridge._subscribed.set()
        bridge._ctrl_queue.put({
            "cmd": "presence", "status": "busy",
            "inbound_policy": "hold", "owner_origin": "composer",
        })
        bridge._ctrl_queue.put(None)
        with mock.patch("client.IntercomClient.call") as call:
            bridge._control_worker_loop()
        sent = call.call_args.args[1]
        self.assertEqual(sent["status"], "busy")
        self.assertNotIn("inbound_policy", sent)
        self.assertNotIn("owner_origin", sent)

    def test_reset_retries_only_known_pre_dispatch_refusal(self) -> None:
        from client import BrokerUnavailableError, IntercomClientError

        for failure, attempts in ((IntercomClientError("E_RATE_LIMITED", "busy"), 2),
                                  (BrokerUnavailableError("connection closed"), 1)):
            bridge = ClaudeIntercomBridge("receiver", "/", socket_path="/unused")
            bridge._subscribed.set()
            bridge._ctrl_queue.put({"cmd": "human_turn"})
            bridge._ctrl_queue.put(None)
            with mock.patch("client.IntercomClient.call", side_effect=[failure, {}]) as call, \
                    mock.patch("sys.stderr", io.StringIO()):
                bridge._control_worker_loop()
            self.assertEqual([c.args[0] for c in call.call_args_list], ["human_turn"] * attempts)

    def test_badge_reads_only_the_count(self) -> None:
        bridge = ClaudeIntercomBridge("receiver", "/", socket_path="/unused")
        bridge._subscribed.set()
        responses = [{"peers": [{"session_id": "receiver"}, {"session_id": "sender"}]}, {"unread_count": 23}]
        with mock.patch("client.IntercomClient.call", side_effect=responses) as call, \
                mock.patch("sys.stdout", io.StringIO()) as out:
            bridge._refresh_badge()
        self.assertTrue(call.call_args.args[1]["count_only"])
        self.assertEqual(json.loads(out.getvalue()), {"event": "badge", "peers": 1, "unread": 23})

    def test_stdout_failure_returns_claim_to_mailbox(self) -> None:
        with IsolatedBroker() as env:
            cli = env.client()
            cli.register(session_id="sender", harness="agy", cwd=env.unfenced_cwd)
            cli.register(session_id="receiver", harness="claude", cwd=env.unfenced_cwd)
            mid = cli.send("sender", "receiver", "retry this")["message_id"]
            bridge = ClaudeIntercomBridge("receiver", env.unfenced_cwd, socket_path=env.native_sock)
            with mock.patch("sys.stdout") as out, mock.patch("sys.stderr", io.StringIO()):
                out.write.side_effect = BrokenPipeError()
                bridge._execute_rpc({
                    "req_id": "claim", "op": "claim_inbox",
                    "payload": {"session_id": "receiver", "claimer": "claude-mod-idle"},
                })
            self.assertTrue(bridge._stop_event.is_set())
            self.assertEqual([m["message_id"] for m in cli.claim_inbox("receiver")["messages"]], [mid])
            self.assertEqual(cli.claim_inbox("receiver")["messages"], [])

    def test_closed_or_replaced_output_never_consumes_a_claim(self) -> None:
        with IsolatedBroker() as env:
            cli = env.client()
            cli.register(session_id="s", harness="agy", cwd=env.unfenced_cwd)
            cli.register(session_id="r", harness="claude", cwd=env.unfenced_cwd)
            for failure in ("closed", "short", "replaced"):
                with self.subTest(failure=failure):
                    mid = cli.send("s", "r", failure)["message_id"]
                    bridge = ClaudeIntercomBridge("r", env.unfenced_cwd, socket_path=env.native_sock)
                    stream = io.StringIO()
                    if failure == "closed":
                        stream.close()
                    elif failure == "short":
                        stream = mock.Mock()
                        stream.write.return_value = 1
                    else:
                        bridge._replaced = True
                    with mock.patch("sys.stdout", stream), mock.patch("sys.stderr", io.StringIO()):
                        bridge._execute_rpc({
                            "op": "claim_inbox", "req_id": "c",
                            "payload": {"session_id": "r", "claimer": "claude-mod-idle"},
                        })
                    self.assertEqual([m["message_id"] for m in cli.claim_inbox("r")["messages"]], [mid])
                    self.assertEqual(cli.claim_inbox("r")["count"], 0)

    def test_rollback_only_never_displaces_successor(self) -> None:
        with IsolatedBroker() as env:
            cli = env.client()
            cli.register(session_id="s", harness="agy", cwd=env.unfenced_cwd)
            cli.register(session_id="r", harness="claude", cwd=env.unfenced_cwd)
            mid = cli.send("s", "r", "preempt")["message_id"]
            cli.claim_inbox("r", claimer="claude-mod-now")
            request = {"op": "rollback_claim", "payload": {
                "session_id": "r", "message_ids": [mid], "expected_claimer": "claude-mod-now"
            }}
            script = Path(__file__).with_name("claude_bridge.py")
            subscribers = cli.doctor()["runtime"]["native_subscribers"]
            subprocess.run([sys.executable, "-B", str(script), "--session-id", "r",
                            "--cwd", env.unfenced_cwd, "--socket", env.native_sock, "--rollback-only"],
                           input=json.dumps(request) + "\n", text=True, check=True, timeout=3)
            self.assertEqual(cli.doctor()["runtime"]["native_subscribers"], subscribers)
            self.assertEqual(cli.claim_inbox("r")["count"], 1)

    def test_post_tool_broken_pipe_returns_claim_to_mailbox(self) -> None:
        drain_main = runpy.run_path(str(DRAIN))["main"]
        with IsolatedBroker() as env:
            cli = env.client()
            cli.register(session_id="sender", harness="agy", cwd=env.unfenced_cwd)
            cli.register(session_id="receiver", harness="claude", cwd=env.unfenced_cwd)
            mid = cli.send("sender", "receiver", "retry this")["message_id"]
            hook_env = {
                "LLM_INTERCOM_HOME": str(Path(__file__).resolve().parent),
                "LLM_INTERCOM_SOCKET": env.native_sock,
            }
            stdin = io.StringIO('{"session_id":"receiver"}')
            with mock.patch.dict(os.environ, hook_env), mock.patch("sys.stdin", stdin), mock.patch("sys.stdout") as out:
                out.write.side_effect = BrokenPipeError()
                self.assertEqual(drain_main(), 0)
            self.assertIn("additionalContext", out.write.call_args_list[0].args[0])
            self.assertEqual([m["message_id"] for m in cli.claim_inbox("receiver")["messages"]], [mid])
            self.assertEqual(cli.claim_inbox("receiver")["messages"], [])


if __name__ == "__main__":
    unittest.main()
