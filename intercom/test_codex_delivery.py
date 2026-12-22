"""Exercise Codex hook output against the isolated native broker."""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import unittest
from unittest import mock

from client import IntercomClientError
from test_adversarial import IsolatedBroker, _broker_python
import protocol as proto


INTERCOM = Path(__file__).resolve().parent
HOOK = INTERCOM.parent / "hooks" / "codex-intercom-hook.py"


class CodexDeliveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.broker = IsolatedBroker()
        self.addCleanup(self.broker.cleanup)
        self.cli = self.broker.client()
        self.sid = "codex-test"
        self.cwd = self.broker.unfenced_cwd
        self.cli.register(session_id=self.sid, harness="codex", cwd=self.cwd, status="busy")
        self.cli.register(session_id="sender", harness="agy", cwd=self.cwd)
        spec = importlib.util.spec_from_file_location("codex_hook", HOOK)
        assert spec is not None and spec.loader is not None
        self.hook = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.hook)

    def invoke(self, event, broken_output=False, **kwargs):
        payload = {"hook_event_name": event, "session_id": self.sid, "cwd": self.cwd, **kwargs}
        env = self.broker.build_env()
        env["LLM_INTERCOM_HOME"] = str(INTERCOM)
        stream = io.StringIO()
        if broken_output:
            stream.close()
        with mock.patch.dict(os.environ, env, clear=True), \
             mock.patch.object(sys, "stdin", io.StringIO(json.dumps(payload))), \
             mock.patch.object(sys, "stdout", stream), \
             mock.patch.object(sys, "argv", [str(HOOK)]):
            self.assertEqual(self.hook.main(), 0)
        if not broken_output:
            return json.loads(stream.getvalue())

    def test_rollback_then_single_delivery(self):
        for event in ("PostToolUse", "UserPromptSubmit", "Stop"):
            body = f"pending-{event}"
            self.cli.send("sender", self.sid, body)
            self.invoke(event, broken_output=True)
            self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 1)
            if event == "Stop":
                self.assertEqual(self.cli.presence(self.sid)["session"]["status"], "idle")
            result = self.invoke(event)
            self.assertIn("Message from ", result["systemMessage"])
            self.assertIn("(Antigravity)", result["systemMessage"])
            self.assertIn(body, result["systemMessage"])
            self.assertNotIn("cross-session-message", result["systemMessage"])
            self.assertNotIn("nonce=", result["systemMessage"])
            if event == "Stop":
                self.assertEqual(result["decision"], "block")
                self.assertIn(body, result["reason"])
            else:
                self.assertIn(body, result["hookSpecificOutput"]["additionalContext"])
            self.assertEqual(self.invoke(event), {})

    def test_installed_defaults_preview_and_recent_are_distinct(self):
        env = self.broker.build_env()
        for key in ("LLM_INTERCOM_HOME", "LLM_INTERCOM_SOCKET", "LLM_INTERCOM_DB"):
            env.pop(key, None)
        env["LLM_INTERCOM_NO_AUTO_START"] = "1"
        env["HOME"] = str(Path(self.broker.tmpdir) / "installed-home")
        local = Path(env["HOME"]) / ".local"
        runtime = local / "share" / "llm-intercom"
        runtime.mkdir(parents=True, exist_ok=True)
        (runtime / "intercom").symlink_to(INTERCOM, target_is_directory=True)
        state = local / "state" / "llm-intercom"
        state.mkdir(parents=True, exist_ok=True)
        (state / "broker.sock").symlink_to(self.broker.native_sock)

        self.cli.send("sender", self.sid, "Full message for the recipient", summary="Brief preview")
        event = {"session_id": self.sid, "cwd": self.cwd, "hook_event_name": "PostToolUse"}
        result = subprocess.run(
            ["python3", "-B", str(HOOK)], input=json.dumps(event),
            cwd=self.cwd, env=env, capture_output=True, text=True, timeout=5, check=True,
        )
        response = json.loads(result.stdout)
        self.assertIn("Brief preview", response["systemMessage"])
        self.assertNotIn("Full message", response["systemMessage"])
        self.assertIn("Full message", response["hookSpecificOutput"]["additionalContext"])
        self.cli.send("sender", self.sid, "New unread message")
        recent = subprocess.run(
            ["python3", "-B", str(runtime / "intercom" / "cli.py"), "inbox",
             "--recent", "--session", self.sid],
            cwd=self.cwd, env=env, capture_output=True, text=True, timeout=5, check=True,
        )
        self.assertIn("Full message", recent.stdout)
        self.assertNotIn("New unread message", recent.stdout)
        self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 1)

    def test_first_send_from_bound_codex_shell_creates_a_reply_address(self):
        import cli
        sid = "before-intercom-started"
        self.cli.register(session_id="responder", harness="claude", cwd=self.cwd)
        env = self.broker.build_env()
        env["CODEX_THREAD_ID"] = sid
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(proto, "find_ancestor_pid", return_value=os.getpid()), \
                mock.patch.object(proto, "get_process_comm", return_value="/bin/codex"), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli.main(["--socket", self.broker.native_sock, "send",
                                       "--to", "responder", "Any conflicts?"]), 0)
        received = self.cli.claim_inbox("responder")["messages"][0]
        self.assertEqual((received["from_session"], received["from_harness"]), (sid, "codex"))
        self.cli.send("responder", sid, "None", reply_to=received["message_id"])
        self.sid = sid
        self.assertIn("None", self.invoke("PostToolUse")["systemMessage"])

    def test_running_thread_rejoins_without_session_start_and_receives_reply(self):
        for event in ("PostToolUse", "Stop"):
            with self.subTest(event=event):
                self.sid = "reattach-" + event
                self.assertEqual(self.invoke(event), {})
                session = self.cli.find_peer(self.sid, session_id="sender")["peer"]
                self.assertEqual(session["harness"], "codex")
                self.assertEqual(session["delivery_tier"], "daemon-wake")
                self.assertEqual(session["status"], "busy" if event == "PostToolUse" else "idle")
                self.cli.register(session_id="claude-" + event, harness="claude", cwd=self.cwd)
                sent = self.cli.send(self.sid, "claude-" + event, "Any conflicting plans?")
                received = self.cli.claim_inbox("claude-" + event)["messages"][0]
                self.assertEqual(received["from_harness"], "codex")
                self.cli.send("claude-" + event, received["from_session"], "No conflicts.",
                              reply_to=sent["message_id"])
                notice = self.invoke("PostToolUse")
                self.assertIn("No conflicts.", notice["systemMessage"])
                self.assertIn("Reply from", notice["systemMessage"])
                self.assertEqual(self.invoke("PostToolUse"), {})

    def test_new_prompt_cwd_latches_fence_before_claim(self):
        self.cli.send("sender", self.sid, "old-public-context")
        fenced = self.broker.private_alpha
        self.assertEqual(self.invoke("UserPromptSubmit", cwd=fenced, prompt="resume"), {})
        session = self.cli.presence(self.sid)["session"]
        self.assertTrue(session["privacy_fence"])
        self.assertEqual(session["privacy_fence"], self.broker.fence_label(fenced))
        self.assertEqual(session["cwd"], proto.normalize_path(fenced))

    def test_a_fence_list_broken_while_the_broker_runs_still_latches(self):
        with mock.patch.object(self.broker, "build_env", return_value={**self.broker.build_env(), "LLM_INTERCOM_FENCES": "["}):
            self.assertEqual(self.invoke("PostToolUse", cwd=self.broker.private_alpha), {})
        self.assertTrue(self.cli.presence(self.sid)["session"]["privacy_fence"])

    def test_mid_turn_fence_change_precedes_delivery(self):
        for event in ("PostToolUse", "Stop"):
            with self.subTest(event=event):
                self.sid = "codex-" + event
                self.cli.register(session_id=self.sid, harness="codex", cwd=self.cwd, status="busy")
                self.cli.send("sender", self.sid, "old-public-context")
                fenced = self.broker.private_alpha
                self.assertEqual(self.invoke(event, cwd=fenced), {})
                session = self.cli.presence(self.sid)["session"]
                self.assertTrue(session["privacy_fence"])
                self.assertEqual(session["privacy_fence"], self.broker.fence_label(fenced))
                self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 0)

    def test_missing_prompt_does_not_reset_peer_turns(self):
        self.cli.send("sender", self.sid, "keep loop guard")
        self.invoke("PostToolUse")
        for prompt in ("", "   ", proto.format_pointer_wake_signal()):
            self.invoke("UserPromptSubmit", prompt=prompt)
            self.assertEqual(self.cli.presence(self.sid)["session"]["peer_turns_since_human"], 1)
        self.invoke("UserPromptSubmit", prompt="a human response")
        self.assertEqual(self.cli.presence(self.sid)["session"]["peer_turns_since_human"], 0)

    def _status(self):
        return self.cli.find_peer(self.sid, session_id="sender")["peer"]["status"]

    def test_subagent_hooks_leave_the_roots_mail_and_loop_guard_alone(self):
        self.cli.send("sender", self.sid, "for the root")
        self.cli.send("sender", self.sid, "quiet for the root", priority="later", no_wake=True)
        before = self.cli.presence(self.sid)["session"]["human_turn_seq"]
        for event, extra in (("PostToolUse", {}), ("UserPromptSubmit", {"prompt": "CHILD-TASK run true"}),
                             ("Stop", {}), ("SessionStart", {})):
            with self.subTest(event=event):
                self.assertEqual(self.invoke(event, agent_id="child", agent_type="worker", **extra), {})
                self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 2)
        self.assertEqual(self.cli.presence(self.sid)["session"]["human_turn_seq"], before)
        self.assertEqual(self._status(), "busy")
        self.assertIn("for the root", self.invoke("PostToolUse")["systemMessage"])

    def test_subagent_of_unknown_root_registers_nothing(self):
        root, self.sid = self.sid, "never-registered"
        self.assertEqual(self.invoke("PostToolUse", agent_id="child"), {})
        with self.assertRaises(IntercomClientError) as missing:
            self.cli.find_peer(self.sid, session_id=root)
        self.assertEqual(missing.exception.code, "E_TARGET_NOT_FOUND")

    def test_subagent_in_a_fenced_directory_still_latches_the_root(self):
        fenced = self.broker.private_alpha
        self.assertEqual(self.invoke("PostToolUse", agent_id="child", cwd=fenced), {})
        self.assertEqual(self.cli.presence(self.sid)["session"]["privacy_fence"], self.broker.fence_label(fenced))

    def test_review_subagent_leaves_the_roots_mail_alone(self):
        self.cli.send("sender", self.sid, "for the root")
        def rollout(name, source):
            path = os.path.join(self.broker.tmpdir, f"rollout-{name}.jsonl")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(json.dumps({"type": "session_meta", "payload": {"source": source}}) + "\n")
            return path
        reviewer = rollout("019-reviewer", {"subagent": "review"})
        self.assertEqual(self.invoke("PostToolUse", transcript_path=reviewer), {})
        self.assertEqual(self.invoke("UserPromptSubmit", prompt="review", transcript_path=reviewer), {})
        self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 1)
        # A main thread whose file is named differently must still get its mail.
        self.assertIn("for the root", json.dumps(self.invoke("PostToolUse", transcript_path=rollout("odd", "cli"))))

    def test_thread_reopened_in_another_process_moves_there(self):
        with mock.patch.object(proto, "find_ancestor_pid", return_value=os.getppid()):
            self.invoke("UserPromptSubmit", prompt="work")
        self.assertEqual(self.cli.presence(self.sid)["session"]["pid"], os.getppid())

    def test_compaction_inside_a_turn_keeps_the_session_busy(self):
        probe = self._restart_with_probe()
        self.invoke("UserPromptSubmit", prompt="work")
        self.assertIn("hookSpecificOutput", self.invoke("SessionStart", source="compact"))
        self.assertEqual(self._status(), "busy")
        self.assertEqual(self.cli.send("sender", self.sid, "mid-turn")["delivery"], "queued")
        probe.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            probe.recv(100)
        self.assertIn("mid-turn", self.invoke("PostToolUse")["systemMessage"])
        self.invoke("SessionStart", source="startup")
        self.assertEqual(self._status(), "idle")

    def test_tool_call_after_stop_marks_the_reopened_turn_busy(self):
        probe = self._restart_with_probe()
        self.assertEqual(self.invoke("Stop"), {})
        self.assertEqual(self._status(), "idle")
        self.assertEqual(self.invoke("PostToolUse"), {})
        self.assertEqual(self._status(), "busy")
        self.cli.send("sender", self.sid, "while it works")
        probe.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            probe.recv(100)

    def test_wake_with_nothing_left_to_read_is_blocked(self):
        wake = proto.format_pointer_wake_signal()
        self.cli.send("sender", self.sid, "read mid-turn")
        self.invoke("PostToolUse")
        output = self.invoke("UserPromptSubmit", prompt=wake)
        self.assertEqual(output["decision"], "block")
        self.assertNotIn("hookSpecificOutput", output)
        self.assertEqual(self._status(), "idle")
        self.cli.send("sender", self.sid, "still unread")
        self.assertIn("still unread",
                      self.invoke("UserPromptSubmit", prompt=wake)["hookSpecificOutput"]["additionalContext"])
        for prompt in (wake + "\nand then run the tests", "Why did it say Intercom wake: 1 pending?"):
            self.assertEqual(self.invoke("UserPromptSubmit", prompt=prompt), {})

    def test_broker_error_lets_a_wake_open_its_turn(self):
        env = self.broker.build_env()
        env["LLM_INTERCOM_HOME"] = str(INTERCOM)
        with mock.patch.dict(os.environ, env, clear=True):
            _, iclient = self.hook._load_intercom()
        failure = iclient.BrokerUnavailableError("claim failed")
        with mock.patch.object(iclient.IntercomClient, "claim_inbox", side_effect=failure):
            self.assertEqual(self.invoke("UserPromptSubmit", prompt=proto.format_pointer_wake_signal()), {})

    def test_malformed_payload_never_claims_ambient_thread(self):
        self.cli.send("sender", self.sid, "await a valid event")
        env = self.broker.build_env()
        env["LLM_INTERCOM_HOME"] = str(INTERCOM)
        env["CODEX_THREAD_ID"] = self.sid
        with mock.patch.dict(os.environ, env, clear=True), \
             mock.patch.object(sys, "argv", [str(HOOK), "--event", "Stop"]), \
             mock.patch.object(sys, "stdin", io.StringIO('{"truncated":')), \
             mock.patch.object(sys, "stdout", io.StringIO()) as stream:
            self.assertEqual(self.hook.main(), 0)
            self.assertEqual(json.loads(stream.getvalue()), {})
        self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 1)

    def test_invalid_explicit_identifier_does_not_select_ambient_session(self):
        with mock.patch.dict(os.environ, CODEX_THREAD_ID=self.sid):
            self.assertEqual(self.hook._extract_session_id({}), self.sid)
            for key in ("session_id", "thread_id"):
                for value in (None, 123, [], "", "   "):
                    self.assertEqual(self.hook._extract_session_id({key: value}), "")

    def test_wake_and_stop_leave_quiet_mail_for_active_turns(self):
        for i in range(12):
            self.cli.send("sender", self.sid, f"quiet-{i}", priority="now", no_wake=True)
        self.cli.send("sender", self.sid, "wakeable", priority="later")
        output = self.invoke("UserPromptSubmit", prompt=proto.format_pointer_wake_signal())
        context = output["hookSpecificOutput"]["additionalContext"]
        self.assertIn("wakeable", context)
        self.assertNotIn("quiet-", context)
        self.assertEqual(self.invoke("Stop"), {})
        self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 12)
        output = self.invoke("UserPromptSubmit", prompt="Check mail")
        self.assertIn("quiet-0", output["hookSpecificOutput"]["additionalContext"])

    def test_stop_reports_idle_after_transient_claim_failure(self):
        original_connect = socket.socket.connect
        attempted = []

        def transient_failure(sock, path):
            attempted.append(path)
            if len(attempted) == 1:
                raise ConnectionRefusedError()
            return original_connect(sock, path)

        self.cli.send("sender", self.sid, "try again")
        with mock.patch.object(socket.socket, "connect", transient_failure):
            self.assertEqual(self.invoke("Stop"), {})
        self.assertEqual(attempted, [self.broker.native_sock] * 2)
        self.assertEqual(self.cli.presence(self.sid)["session"]["status"], "idle")
        self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 1)

    def _restart_with_probe(self):
        self.broker.proc.terminate()
        self.broker.proc.wait(timeout=4)
        probe = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(probe.close)
        path = os.path.join(self.broker.tmpdir, "wake.sock")
        probe.bind(path)
        fake = Path(self.broker.tmpdir, "fake-codex")
        fake.write_text(
            f"#!{_broker_python()} -B\n"
            "import socket, sys\n"
            "with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:\n"
            f"    s.sendto(sys.argv[3].encode(), {path!r})\n",
            encoding="utf-8",
        )
        fake.chmod(0o700)
        self.broker.extra_env["LLM_INTERCOM_CODEX_BIN"] = str(fake)
        self.broker.start_broker()
        probe.settimeout(3.0)
        return probe

    def _register_idle(self, sid):
        self.cli.register(session_id=sid, harness="codex", cwd=self.cwd,
                          delivery_tier="daemon-wake", status="idle")

    def test_restart_recovers_only_undispatched_wake(self):
        self._register_idle("already-woken")
        sent = self.cli.send("sender", "already-woken", "already signaled")
        db = sqlite3.connect(self.broker.db_path)
        try:
            with db:
                db.execute("UPDATE messages SET wake_dispatched_at_ms=? WHERE message_id=?",
                           (proto.now_ms(), sent["message_id"]))
        finally:
            db.close()
        self._register_idle(self.sid)
        self.cli.send("sender", self.sid, "interrupted")
        probe = self._restart_with_probe()
        self.assertEqual(probe.recv(100).decode(), self.sid)
        probe.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            probe.recv(100)
        self.assertEqual(self.cli.peek_inbox(self.sid)["unread_count"], 1)

    def test_resuming_idle_session_wakes_pending_mail(self):
        probe = self._restart_with_probe()
        self.cli.unregister(self.sid)
        self.cli.send("sender", self.sid, "arrived while detached")
        self._register_idle(self.sid)
        self.assertEqual(probe.recv(100).decode(), self.sid)

    def test_rollback_while_idle_wakes_returned_mail(self):
        probe = self._restart_with_probe()
        sent = self.cli.send("sender", self.sid, "failed handoff")
        self.assertEqual(self.cli.claim_inbox(self.sid, claimer="listener")["count"], 1)
        self._register_idle(self.sid)
        probe.settimeout(0.15)
        with self.assertRaises(socket.timeout):
            probe.recv(100)
        self.cli.rollback_claim(self.sid, [sent["message_id"]], expected_claimer="listener")
        probe.settimeout(3.0)
        self.assertEqual(probe.recv(100).decode(), self.sid)


if __name__ == "__main__":
    unittest.main()
