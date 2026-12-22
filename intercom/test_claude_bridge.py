"""Claude bridge and command hook handoff regressions on isolated sockets."""
from __future__ import annotations

import io
import json
import os
import runpy
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import protocol as proto
from claude_bridge import ClaudeIntercomBridge, _MAX_RPC_WORKERS
from test_adversarial import IsolatedBroker

ROOT = Path(__file__).resolve().parents[1]
PLUGIN = ROOT / "plugins/claude"
DRAIN = PLUGIN / "hooks/cli/drain_next.py"
WAKE = "Intercom wake: message from Antigravity [abc123]."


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
        self.assertEqual(command["command"], "/bin/sh")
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

    def test_a_presence_change_elsewhere_does_not_refetch_the_peer_list(self) -> None:
        bridge = ClaudeIntercomBridge("receiver", "/", socket_path="/unused")
        bridge._handle_broker_frame({"event": "presence_update"})
        self.assertFalse(bridge._badge_wake.is_set())
        bridge._handle_broker_frame({"event": "session_left"})
        self.assertTrue(bridge._badge_wake.is_set())

    def test_own_presence_refreshes_the_badge_after_a_hook_claim(self) -> None:
        bridge = ClaudeIntercomBridge("receiver", "/", socket_path="/unused")
        bridge._subscribed.set()
        bridge._ctrl_queue.put({"cmd": "presence", "status": "busy"})
        bridge._ctrl_queue.put(None)
        with mock.patch("client.IntercomClient.call"):
            bridge._control_worker_loop()
        self.assertTrue(bridge._badge_wake.is_set())

    def test_peers_see_the_session_title_until_it_names_a_fenced_project(self) -> None:
        with IsolatedBroker() as env:
            fenced = os.path.basename(env.private_alpha)
            cli = env.client()
            cli.register(session_id="other", harness="claude", cwd=env.unfenced_cwd)
            sessions = Path(env.tmpdir, "claude/sessions")
            sessions.mkdir(parents=True)

            def write(name: object, sid: str = "r") -> None:
                (sessions / f"{os.getpid()}.json").write_text(json.dumps({"sessionId": sid, "name": name}))

            def shown() -> object:
                row = next(p for p in cli.list_peers(session_id="other")["peers"] if p["session_id"] == "r")
                return row["meta"].get("title")

            with mock.patch.dict(os.environ, CLAUDE_CONFIG_DIR=str(sessions.parent)):
                bridge = ClaudeIntercomBridge("r", env.unfenced_cwd, parent_pid=os.getpid(), socket_path=env.native_sock)
                write("T1\n first")
                payload = bridge._subscribe_payload()
                self.assertEqual(payload["meta"], {"title": "T1 first"})
                cli.register(session_id="r", harness="claude", cwd=env.unfenced_cwd, meta=payload["meta"])
                self.assertIn("T1 first", proto.format_peer_list(cli.list_peers(session_id="other")["peers"]))
                with mock.patch("client.IntercomClient.call") as call:
                    bridge._push_title()
                call.assert_not_called()
                before = cli.find_peer("r")["peer"]["last_seen_ms"]
                write("T2")
                bridge._push_title()
                self.assertEqual(shown(), "T2")
                self.assertEqual(cli.find_peer("r")["peer"]["last_seen_ms"], before)
                write("Someone else's", sid="another")
                bridge._push_title()
                (sessions / f"{os.getpid()}.json").write_text('{"cut')
                bridge._push_title()
                self.assertEqual(shown(), "T2")
                for name in (f"Fix {fenced.lower()} export", " ".join(fenced.upper()[:3] + " " + fenced[3:])):
                    write("T3")
                    bridge._push_title()
                    self.assertEqual(shown(), "T3")
                    write(name)
                    bridge._push_title()
                    self.assertEqual(shown(), "")

    def test_a_fenced_session_sends_no_title(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as root:
            Path(root, "sessions").mkdir()
            Path(root, "sessions/77.json").write_text(json.dumps({"sessionId": "r", "name": "plain"}))
            private = os.path.join(root, "private")
            with mock.patch.dict(os.environ, CLAUDE_CONFIG_DIR=root, LLM_INTERCOM_FENCES=json.dumps([private])):
                fenced = ClaudeIntercomBridge("r", private, parent_pid=77, socket_path="/unused")
                self.assertEqual(fenced._subscribe_payload()["meta"], {"title": ""})
                latched = ClaudeIntercomBridge("r", root, parent_pid=77, socket_path="/unused")
                self.assertEqual(latched._subscribe_payload()["meta"], {"title": "plain"})
                latched._subscribed.set()
                peers = {"peers": [{"session_id": "r", "privacy_fence": "f-any"}]}
                with mock.patch("client.IntercomClient.call", side_effect=[peers, {"unread_count": 0}, {}]) as call, \
                        mock.patch("sys.stdout", io.StringIO()):
                    latched._refresh_badge()
                    latched._push_title()
                self.assertEqual(call.call_args.args[1]["meta"], {"title": ""})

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


class ClaudeHookTests(unittest.TestCase):
    """drain_next.py as hooks.json runs it, one process per event."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.broker = IsolatedBroker()
        cls.addClassCleanup(cls.broker.cleanup)

    def setUp(self) -> None:
        self.cli = self.broker.client()
        self.cwd = self.broker.unfenced_cwd
        self.sid = "r-" + self.id().rsplit(".", 1)[1]
        self.peer = "s-" + self.sid
        self.cli.register(session_id=self.peer, harness="agy", cwd=self.cwd)
        self.cli.register(session_id=self.sid, harness="claude", cwd=self.cwd)

    def raw(self, text: str, script: Path = DRAIN, sock: str = "") -> str:
        env = dict(os.environ, LLM_INTERCOM_HOME=str(Path(__file__).resolve().parent),
                   LLM_INTERCOM_SOCKET=sock or self.broker.native_sock)
        run = ["/bin/sh", str(script)] if script.suffix == ".sh" else [sys.executable, "-B", str(script)]
        done = subprocess.run(run, input=text.encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, timeout=20)
        self.assertEqual((done.returncode, done.stderr), (0, b""))
        return done.stdout.decode()

    def hook(self, event: str = "PostToolUse", sock: str = "", **fields: object) -> dict:
        out = self.raw(json.dumps({"session_id": self.sid, "cwd": self.cwd, "hook_event_name": event, **fields}), sock=sock)
        return json.loads(out) if out else {}

    def prompt(self, text: str, **fields: object) -> dict:
        return self.hook("UserPromptSubmit", prompt=text, **fields)

    def send(self, text: str, **kwargs: object) -> str:
        return self.cli.send(self.peer, self.sid, text, **kwargs)["message_id"]

    def unread(self) -> int:
        return self.cli.peek_inbox(self.sid)["unread_count"]

    def test_a_persons_prompt_claims_nothing_because_it_can_be_taken_back(self) -> None:
        self.send("waiting")
        self.send("quiet", no_wake=True)
        for text in ("carry on", "/code-review low", "Intercom", "Intercom wake me up when it is done",
                     WAKE + " Why did this row show up?", WAKE + "\nWhy did this row show up?"):
            self.assertEqual(self.prompt(text), {}, text)
        self.assertEqual(self.unread(), 2)

    def test_quiet_later_mail_arrives_after_a_tool_and_a_wake_leaves_it(self) -> None:
        self.send("quiet-later", priority="later", no_wake=True)
        self.send("wake-later", priority="later")
        out = self.prompt(WAKE)
        self.assertEqual(out["hookSpecificOutput"]["hookEventName"], "UserPromptSubmit")
        self.assertIn("wake-later", out["hookSpecificOutput"]["additionalContext"])
        self.assertNotIn("quiet-later", out["hookSpecificOutput"]["additionalContext"])
        self.assertNotIn("decision", out)
        self.send("wake-later-2", priority="later")
        out = self.hook()
        self.assertIn("quiet-later", out["hookSpecificOutput"]["additionalContext"])
        self.assertNotIn("wake-later-2", out["hookSpecificOutput"]["additionalContext"])
        self.cli.claim_inbox(self.sid)
        self.assertIn("Antigravity", out["systemMessage"])
        self.assertEqual(self.unread(), 0)

    def test_only_a_lone_wake_line_with_nothing_waiting_is_blocked(self) -> None:
        self.send("still quiet", no_wake=True)
        out = self.prompt(WAKE)
        self.assertEqual(out["decision"], "block")
        self.assertTrue(out["hookSpecificOutput"]["suppressOriginalPrompt"])
        for text in (WAKE + "\nA running turn was stopped for this.", WAKE + "\n" + WAKE):
            self.assertEqual(self.prompt(text), {})
        self.assertEqual(self.unread(), 1)
        self.prompt("a person")
        for text in ("a person", "a person\n" + WAKE, ""):
            self.assertEqual(self.prompt(text), {})
        for i, text in enumerate((WAKE + "\nA running turn was stopped for this. More of it.", WAKE + "\n" + WAKE)):
            self.send(f"wakes {i}")
            self.assertIn(f"wakes {i}", self.prompt(text)["hookSpecificOutput"]["additionalContext"])

    def test_a_failed_claim_keeps_the_wake_and_says_how_to_read_the_mail(self) -> None:
        gone = os.path.join(self.broker.tmpdir, "gone.sock")
        out = self.prompt(WAKE, sock=gone)
        self.assertNotIn("decision", out)
        context = out["hookSpecificOutput"]["additionalContext"]
        self.assertIn("intercom_check_inbox", context)
        self.assertNotIn("\n", context)
        self.assertEqual(self.prompt("a person", sock=gone), {})
        self.sid = "never-registered"
        self.assertNotIn("decision", self.prompt(WAKE))

    def test_nothing_to_say_prints_nothing(self) -> None:
        for text in ("", "[]", '{"cut', "{}", json.dumps({"session_id": self.sid}),
                     json.dumps({"session_id": self.sid, "agent_id": "a1"})):
            self.assertEqual(self.raw(text), "")
        self.assertEqual(self.raw(json.dumps({"session_id": self.sid}), sock="/nonexistent"), "")

    def test_old_sessions_without_an_event_name_still_drain_after_a_tool(self) -> None:
        self.send("now and next")
        self.send("later waits", priority="later")
        out = json.loads(self.raw(json.dumps({"session_id": self.sid})))["hookSpecificOutput"]
        self.assertEqual(out["hookEventName"], "PostToolUse")
        self.assertIn("now and next", out["additionalContext"])
        self.assertEqual(self.unread(), 1)

    def test_context_stays_under_the_hook_limit_and_the_rest_stays_queued(self) -> None:
        for event in ("PostToolUse", "UserPromptSubmit"):
            for body, count in (("x" * 4000, 4), ("y" * 600, 14), ('"\\\n<é漢🙂&>' * 90, 6), ("z" * 5784, 2)):
                with self.subTest(event=event, chars=len(body)):
                    sent = [self.send(f"{event} {i} {body}", summary="s" * 100, expects_reply=True) for i in range(count)]
                    seen = []
                    for _ in range(count):
                        out = self.hook(event, prompt=WAKE)
                        context = out["hookSpecificOutput"]["additionalContext"]
                        self.assertLessEqual(len(context.encode("utf-16-le")) // 2, 10_000)
                        taken = [m for m in sent if f'message-id="{m}"' in context]
                        seen += taken
                        self.assertEqual(self.unread(), count - len(seen))
                        if len(seen) == count:
                            break
                    self.assertEqual(seen, sent)

    def test_one_message_over_the_limit_opens_with_an_instruction(self) -> None:
        self.send("start " + "w" * 11_000 + " end")
        self.send("short one")
        context = self.prompt(WAKE)["hookSpecificOutput"]["additionalContext"]
        self.assertIn("Read the saved file", context.split("\n")[0])
        self.assertTrue("start " in context and " end\n" in context)
        self.assertNotIn("short one", context)
        self.assertEqual(self.unread(), 1)
        self.assertNotIn("saved file", self.hook()["hookSpecificOutput"]["additionalContext"])

    def test_entering_a_fenced_project_latches_before_the_claim(self) -> None:
        for fields in ({}, {"agent_id": "a1"}):
            with self.subTest(fields=fields):
                self.sid = "latch-" + str(len(fields))
                self.cli.register(session_id=self.sid, harness="claude", cwd=self.cwd)
                self.send("from outside the fence")
                self.assertEqual(self.hook(cwd=self.broker.private_alpha, **fields), {})
                fence = self.cli.presence(self.sid)["session"]["privacy_fence"]
                self.assertEqual(fence, self.broker.fence_label(self.broker.private_alpha))
                self.assertNotIn(self.sid, [p["session_id"] for p in self.cli.list_peers(session_id=self.peer)["peers"]])

    def test_a_fence_list_broken_while_the_broker_runs_still_latches(self) -> None:
        with mock.patch.dict(os.environ, LLM_INTERCOM_FENCES='["~/Dev/PrivateAlpha",'):
            self.send("open folder")
            self.assertIn("open folder", self.hook()["hookSpecificOutput"]["additionalContext"])
            self.assertEqual(self.hook(cwd=self.broker.private_alpha), {})
        self.assertTrue(self.cli.presence(self.sid)["session"]["privacy_fence"])

    def test_a_failed_latch_skips_the_claim(self) -> None:
        self.send("must wait")
        payload = json.dumps({"session_id": self.sid, "cwd": self.broker.private_alpha})
        env = {"LLM_INTERCOM_HOME": str(Path(__file__).resolve().parent), "LLM_INTERCOM_SOCKET": self.broker.native_sock}
        with mock.patch.dict(os.environ, env), mock.patch("sys.stdin", io.StringIO(payload)), \
                mock.patch("sys.stdout", io.StringIO()) as out, \
                mock.patch("client.IntercomClient.presence", side_effect=OSError("no answer")):
            self.assertEqual(runpy.run_path(str(DRAIN))["main"](), 0)
        self.assertEqual((out.getvalue(), self.unread()), ("", 1))

    def test_a_subagent_never_takes_mail(self) -> None:
        self.send("for the main session", priority="now")
        for event in ("PostToolUse", "UserPromptSubmit"):
            self.assertEqual(self.hook(event, agent_id="a1", prompt=WAKE), {})
        self.assertEqual(self.unread(), 1)

    def test_prefilter_starts_python_only_where_mail_or_a_latch_is_possible(self) -> None:
        folder = tempfile.mkdtemp(dir=self.broker.tmpdir)
        prefilter = Path(shutil.copy(DRAIN.with_name("drain_next.sh"), folder))
        prefilter.with_name("drain_next.py").write_text("import sys; print('started', len(sys.stdin.buffer.read()))")
        head = {"session_id": "s", "cwd": "/w"}
        sub = dict(head, agent_id="a1", agent_type="Explore")
        tail = {"tool_input": {"agent_id": "x"}, "tool_response": {"agent_id": "y"}}
        rows = [{"agent_id": f"id-{i}", "tool_input": "t" * 180} for i in range(4000)]

        def run(payload: dict) -> str:
            text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
            out = self.raw(text, script=prefilter)
            if out:
                self.assertEqual(out, f"started {len(text.encode())}\n")
            return out

        with mock.patch.dict(os.environ, HOME=folder):
            self.assertTrue(run({**sub, **tail}), "fences set in the environment")
            os.environ.pop("LLM_INTERCOM_FENCES")
            self.assertEqual(run({**sub, **tail}), "")
            config = Path(folder, ".config/llm-intercom")
            config.mkdir(parents=True)
            (config / "fences.json").write_text("[]")
            self.assertTrue(run({**sub, **tail}), "fences set in the file")
        self.assertTrue(run({**head, **tail}))
        self.assertTrue(run({**head, "tool_input": {"command": "caf\u00e9 \\n %s $HOME"}, "tool_response": 'a "agent_id": b'}))
        start = time.monotonic()
        self.assertTrue(run({**head, "tool_input": {}, "tool_response": rows}))
        self.assertLess(time.monotonic() - start, 2.0)

    def test_prefilter_hands_the_main_session_its_mail(self) -> None:
        self.send("caf\u00e9 \u6f22")
        payload = json.dumps({"session_id": self.sid, "cwd": self.cwd, "tool_input": {}}, separators=(",", ":"))
        out = json.loads(self.raw(payload, script=DRAIN.with_name("drain_next.sh")))
        self.assertIn("caf\u00e9 \u6f22", out["hookSpecificOutput"]["additionalContext"])

    def test_only_the_main_session_may_claim_through_the_inbox_tool(self) -> None:
        def decide(tool_input: object, **fields: object) -> str:
            return self.raw(json.dumps({"tool_input": tool_input, **fields}), script=DRAIN.with_name("guard_inbox.py"))

        for claim in ({}, {"action": "claim"}, {"action": " Claim "}, {"action": None}, {"wait_seconds": 5}):
            verdict = json.loads(decide(claim, agent_id="a1"))["hookSpecificOutput"]
            self.assertEqual(verdict["permissionDecision"], "deny")
            self.assertIn("action=peek", verdict["permissionDecisionReason"])
            self.assertEqual(decide(claim), "")
        for other in ({"action": "peek"}, {"action": "cancel", "message_id": "m"}):
            self.assertEqual(decide(other, agent_id="a1"), "")
        self.assertEqual(self.raw("not json", script=DRAIN.with_name("guard_inbox.py")), "")

    def test_the_mod_wires_these_hooks(self) -> None:
        hooks = json.loads((PLUGIN / "hooks/hooks.json").read_text())["hooks"]
        wired = {e: [(m.get("matcher"), h["command"], h["args"][-1].rsplit("/", 1)[1]) for m in v for h in m["hooks"]]
                 for e, v in hooks.items()}
        self.assertEqual(wired, {
            "UserPromptSubmit": [(None, "python3", "drain_next.py")],
            "PreToolUse": [("mcp__plugin_llm-intercom_intercom__intercom_check_inbox", "python3", "guard_inbox.py")],
            "PostToolUse": [(".*", "/bin/sh", "drain_next.sh")],
        })
        server = json.loads((PLUGIN / ".mcp.json").read_text())["intercom"]
        self.assertEqual(server["env"], {"LLM_INTERCOM_HARNESS": "claude"})


if __name__ == "__main__":
    unittest.main()
