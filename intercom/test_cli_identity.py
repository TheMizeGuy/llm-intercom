"""Who `intercom` sends as, what it reports, and what a shell may not reach, against the real broker."""
from __future__ import annotations

import contextlib
import io
import json
import os
import socket
import subprocess
import sys
import threading
import unittest
from typing import Any, Dict, List, Optional
from unittest import mock

import cli
import protocol as proto
from test_adversarial import IsolatedBroker

INTERCOM = os.path.dirname(os.path.realpath(__file__))
CLI = os.path.join(INTERCOM, "cli.py")

_AGENT = """
import json, subprocess, sys
sys.path.insert(0, sys.argv[1])
import client
broker = client.IntercomClient(socket_path=sys.argv[2], timeout=4, auto_start=False)
for line in sys.stdin:
    req = json.loads(line)
    if "register" in req:
        out = broker.register(**req["register"])["session"]
    else:
        r = subprocess.run(req.pop("argv"), capture_output=True, text=True, timeout=30, **req)
        out = {"rc": r.returncode, "out": r.stdout, "err": r.stderr}
    print(json.dumps(out), flush=True)
"""


class AgentProcess:
    """A harness process of its own: it registers sessions under its PID and runs commands as its children."""

    def __init__(self, broker: IsolatedBroker) -> None:
        self.broker = broker
        self.env = {k: v for k, v in broker.build_env().items() if not k.startswith(("CODEX_", "CLAUDE_"))}
        self.proc = subprocess.Popen(
            [sys.executable, "-B", "-c", _AGENT, INTERCOM, broker.native_sock],
            env=self.env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )
        broker.track_proc(self.proc)

    def _call(self, req: Dict[str, Any]) -> Dict[str, Any]:
        assert self.proc.stdin and self.proc.stdout
        self.proc.stdin.write(json.dumps(req) + "\n")
        self.proc.stdin.flush()
        return json.loads(self.proc.stdout.readline())

    def register(self, session_id: str, harness: str = "claude", **kwargs: Any) -> Dict[str, Any]:
        return self._call({"register": {
            "session_id": session_id, "harness": harness, "cwd": self.broker.unfenced_cwd, "status": "busy", **kwargs,
        }})

    def run(self, argv: Any, env: Optional[Dict[str, str]] = None, stdin: str = "") -> Dict[str, Any]:
        return self._call({"argv": list(argv), "env": {**self.env, **(env or {})},
                           "cwd": self.broker.unfenced_cwd, "input": stdin})

    def intercom(self, *args: str, env: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        return self.run([sys.executable, "-B", CLI, *args], env=env)

    def close(self) -> None:
        for pipe in (self.proc.stdin, self.proc.stdout):
            if pipe:
                pipe.close()
        self.proc.wait(timeout=5)


class CliIdentityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.broker = IsolatedBroker()
        self.addCleanup(self.broker.cleanup)
        self.client = self.broker.client()
        self.peer = self.agent()
        self.peer.register("peer", "agy", name="peer-name")

    def agent(self) -> AgentProcess:
        agent = AgentProcess(self.broker)
        self.addCleanup(agent.close)
        return agent

    def mail(self, session_id: str) -> Any:
        return self.client.peek_inbox(session_id)["messages"]

    def test_send_from_a_sessions_shell_is_that_session(self) -> None:
        owner = self.agent()
        owner.register("owner")
        sent = owner.intercom("send", "--to", "peer", "question")
        self.assertEqual(sent["rc"], 0, sent["err"])
        received = self.mail("peer")[0]
        self.assertEqual((received["from_session"], received["from_harness"]), ("owner", "claude"))
        self.client.send("peer", received["from_session"], "answer")
        self.assertEqual([m["text"] for m in self.mail("owner")], ["answer"])

    def test_shared_host_has_to_name_its_sender(self) -> None:
        host = self.agent()
        host.register("first", "codex")
        host.register("second", "codex")
        refused = host.intercom("send", "--to", "peer", "from whom?")
        self.assertEqual(refused["rc"], 1)
        self.assertIn("--from", refused["err"])
        self.assertEqual(self.mail("peer"), [])
        self.assertEqual(host.intercom("send", "--from", "second", "--to", "peer", "from me")["rc"], 0)
        self.assertEqual(self.mail("peer")[0]["from_session"], "second")

    def test_subagent_shell_can_cancel_what_it_sent_and_list_what_it_can_reach(self) -> None:
        root = self.agent()
        root.register("root", "codex")
        env = {"CODEX_THREAD_ID": "child", "CODEX_SESSION_ID": "root"}
        sent = root.intercom("send", "--to", "peer", "--message-id", "m1", "oops", env=env)
        self.assertEqual(sent["rc"], 0, sent["err"])
        done = root.intercom("cancel", "--id", "m1", env=env)
        self.assertEqual(done["rc"], 0, done["err"])
        self.assertEqual(self.mail("peer"), [])
        owner = self.agent()
        owner.register("owner")
        self.assertNotIn(proto.session_ref("owner"), owner.intercom("list")["out"])

    def test_a_name_inherited_from_an_outer_session_does_not_count(self) -> None:
        self.peer.register("outer-codex", "codex")
        self.peer.register("outer-agy", "agy")
        for harness, env in (("claude", {"CODEX_THREAD_ID": "outer-codex"}),
                             ("codex", {"ANTIGRAVITY_CONVERSATION_ID": "outer-agy", "CODEX_THREAD_ID": "inner-codex"})):
            with self.subTest(harness=harness):
                inner, sid = self.agent(), "inner-" + harness
                inner.register(sid, harness)
                sent = inner.intercom("send", "--to", "peer", "--message-id", sid, "from inside", env=env)
                self.assertEqual(sent["rc"], 0, sent["err"])
                self.assertEqual(self.mail("peer")[-1]["from_session"], sid)
                self.assertEqual(inner.intercom("cancel", "--id", sid, env=env)["rc"], 0)
                outer = next(iter(env.values()))
                self.client.send("peer", outer, "for the outer session")
                self.assertNotIn("for the outer", inner.intercom("inbox", "--claim", env=env)["out"])
                self.assertEqual([m["state"] for m in self.mail(outer)], ["queued"])

    def test_claude_shell_previews_its_inbox_but_names_the_session_to_take_mail(self) -> None:
        owner = self.agent()
        owner.register("owner")
        self.client.send("peer", "owner", "waiting mail")
        self.assertIn("waiting mail", owner.intercom("inbox")["out"])
        self.assertIn("session ID required", owner.intercom("inbox", "--claim")["err"])
        self.assertIn("waiting mail", owner.intercom("inbox", "--claim", "--session", "owner")["out"])
        self.assertIn("waiting mail", owner.intercom("inbox", "--recent")["out"])

    def test_plain_terminal_keeps_a_one_off_sender(self) -> None:
        sent = self.agent().intercom("send", "--to", "peer", "from the owner's terminal")
        self.assertEqual(sent["rc"], 0, sent["err"])
        self.assertRegex(self.mail("peer")[0]["from_session"], r"^cli-\d+-")

    def test_fenced_sessions_shell_sends_with_its_fence_from_any_directory(self) -> None:
        fenced = self.agent()
        fenced.register("fenced", cwd=self.broker.private_alpha)
        inside = self.agent()
        token = inside.register("inside", cwd=self.broker.private_alpha)["session_token"]
        out = fenced.intercom("send", "--to", "peer", "PRIVATE")
        self.assertEqual(out["rc"], 1)
        self.assertEqual(self.mail("peer"), [])
        same_side = fenced.intercom("send", "--to", "inside", "same side")
        self.assertEqual(same_side["rc"], 0, same_side["err"])
        received = self.client.peek_inbox("inside", session_token=token)["messages"][0]
        self.assertEqual(received["from_session"], "fenced")

    def test_shared_host_cannot_read_a_fenced_sibling_without_its_token(self) -> None:
        host = self.agent()
        host.register("open", "codex")
        token = host.register("private", "codex", cwd=self.broker.private_alpha)["session_token"]
        host.register("writer", "codex", cwd=self.broker.private_alpha)
        self.client.send("writer", "private", "PRIVATE", session_token=self._token("writer"))
        for args in (["inbox", "--session", "private", "--claim"], ["list", "--session", "private"]):
            refused = host.intercom(*args)
            self.assertEqual(refused["rc"], 1, refused["out"])
            self.assertIn("E_PRIVACY_FENCE", refused["err"])
        allowed = host.intercom("--token", token, "inbox", "--session", "private", "--claim")
        self.assertIn("PRIVATE", allowed["out"])

    def _token(self, session_id: str) -> str:
        import sqlite3
        db = sqlite3.connect(self.broker.db_path)
        try:
            return db.execute("SELECT session_token FROM sessions WHERE session_id=?", (session_id,)).fetchone()[0]
        finally:
            db.close()

    def test_codex_subagent_shell_sends_as_the_root_but_cannot_read_its_mail(self) -> None:
        host = self.agent()
        host.register("root", "codex")
        self.client.send("peer", "root", "for the root")
        child = {"CODEX_THREAD_ID": "child", "CODEX_SESSION_ID": "root"}
        claim = host.intercom("inbox", "--claim", env=child)
        self.assertEqual(claim["rc"], 1)
        self.assertNotIn("for the root", claim["out"])
        self.assertEqual([m["state"] for m in self.mail("root")], ["queued"])
        sent = host.intercom("send", "--to", "peer", "from a subagent", env=child)
        self.assertEqual(sent["rc"], 0, sent["err"])
        self.assertEqual(self.mail("peer")[0]["from_session"], "root")
        listed = [p["session_id"] for p in self.client.list_peers(session_id="peer")["peers"]]
        self.assertCountEqual(listed, ["peer", "root"])

    def test_agy_subagent_shell_sends_as_the_main_session(self) -> None:
        host = self.agent()
        host.register("main", "agy")
        self.client.send("peer", "main", "for the main session")
        child = {"ANTIGRAVITY_CONVERSATION_ID": "child", "ANTIGRAVITY_ROOT_CONVERSATION_ID": "main"}
        self.assertEqual(host.intercom("inbox", "--claim", env=child)["rc"], 1)
        self.assertEqual([m["state"] for m in self.mail("main")], ["queued"])
        sent = host.intercom("send", "--to", "peer", "from a subagent", env=child)
        self.assertEqual(sent["rc"], 0, sent["err"])
        self.assertEqual(self.mail("peer")[0]["from_session"], "main")

    def test_codex_subagent_registers_the_root_when_the_broker_does_not_know_it(self) -> None:
        env = {**self.broker.build_env(), "CODEX_THREAD_ID": "child", "CODEX_SESSION_ID": "late-root"}
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(proto, "find_ancestor_pid", return_value=os.getpid()), \
                mock.patch.object(proto, "get_process_comm", return_value="/bin/codex"), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli.main(["--socket", self.broker.native_sock, "send", "--to", "peer", "hello"]), 0)
        self.assertEqual(self.mail("peer")[0]["from_session"], "late-root")
        listed = [p["session_id"] for p in self.client.list_peers(session_id="peer")["peers"]]
        self.assertCountEqual(listed, ["peer", "late-root"])

    def test_send_and_reply_say_what_became_of_the_message(self) -> None:
        owner = self.agent()
        owner.register("owner")
        self.assertIn("mid-turn", owner.intercom("send", "--to", "peer", "busy peer")["out"])
        self.client.presence("peer", status="idle")
        self.assertIn("cannot be woken", owner.intercom("send", "--to", "peer", "idle peer")["out"])
        self.client.send("peer", "owner", "ask", expects_reply=True, message_id="ask-1")
        self.client.unregister("peer")
        self.assertIn("NOT read", owner.intercom("send", "--to", "peer", "closed peer")["out"])
        self.assertIn("NOT read", owner.intercom("reply", "--to", "ask-1", "late answer")["out"])

    def test_lost_response_names_the_id_that_makes_a_retry_safe(self) -> None:
        path = os.path.join(self.broker.tmpdir, "drops.sock")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(path)
            listener.listen(1)
            seen: List[Dict[str, Any]] = []

            def drop_one() -> None:
                conn, _ = listener.accept()
                with conn, conn.makefile("rb") as frames:
                    seen.append(json.loads(frames.readline()))

            thread = threading.Thread(target=drop_one, daemon=True)
            thread.start()
            lost = self.agent().intercom("--socket", path, "send", "--from", "owner", "--to", "peer", "once")
            thread.join(timeout=5)
        self.assertEqual(lost["rc"], 1)
        self.assertIn(f"may have been delivered. To retry, repeat it with --message-id {seen[0]['message_id']}",
                      lost["err"])

    def test_list_strips_terminal_codes_and_shows_titles(self) -> None:
        named = self.agent()
        named.register("hostile", name="\x1b[2J\x1b]0;owned\x07tidy\nfake [000000]  claude  idle",
                       status_detail="\x1b[31mred", meta={"title": "Merge\x1b[2J train"})
        out = self.agent().intercom("list")["out"]
        self.assertNotIn("\x1b", out)
        self.assertNotIn("\x07", out)
        lines = out.splitlines()
        self.assertEqual(len(lines), 3)
        start = lines[0].index("TITLE")
        row = next(line for line in lines if line.startswith("tidy fake"))
        self.assertEqual(row[start:], "Merge train")
        self.assertEqual(row[lines[0].index("HARNESS"):].split()[0], "claude")

    def test_list_drops_columns_before_it_wraps_a_title(self) -> None:
        class Terminal(io.StringIO):
            def isatty(self) -> bool:
                return True

        title = "Rework the release queue so that a red batch splits"
        self.agent().register("wide", name="SampleWarehouse@main", model="claude-opus", meta={"title": title})
        for columns in (200, 119, 100):
            screen = Terminal()
            with mock.patch.dict(os.environ, {**self.broker.build_env(), "COLUMNS": str(columns)}, clear=True), \
                    contextlib.redirect_stdout(screen):
                self.assertEqual(cli.main(["--socket", self.broker.native_sock, "list"]), 0)
            lines = screen.getvalue().splitlines()
            self.assertLessEqual(max(map(len, lines)), columns)
            self.assertTrue(any(line.endswith(title) for line in lines), lines)
            self.assertEqual("TIER" in lines[0], columns == 200, lines[0])


if __name__ == "__main__":
    unittest.main()
