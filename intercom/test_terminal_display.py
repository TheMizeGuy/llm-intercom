"""Read-only previews and expansion of delivered messages."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import unittest

from test_adversarial import IsolatedBroker, iclient, proto

ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "intercom/cli.py"


class TerminalDisplayTests(unittest.TestCase):
    def setUp(self):
        self.broker = IsolatedBroker()
        self.addCleanup(self.broker.cleanup)
        self.c = self.broker.client()
        for name in ("claude", "codex", "agy"):
            self.c.register(session_id=name, harness=name, cwd=self.broker.unfenced_cwd, status="busy",
                            name="API" if name == "claude" else name)
        self.env = self.broker.build_env()
        self.env.update(HOME=self.broker.tmpdir, LLM_INTERCOM_HOME=str(CLI.parent))

    def render(self, sid):
        return subprocess.check_output([sys.executable, "-B", str(CLI), "inbox", "--session", sid,
                                        "--recent", "--brief"], env=self.env, text=True, timeout=4)

    def recent(self, sid):
        env = dict(self.env)
        env["CODEX_THREAD_ID" if sid == "codex" else "ANTIGRAVITY_CONVERSATION_ID"] = sid
        return subprocess.check_output([sys.executable, "-B", str(CLI), "inbox", "--recent"],
                                       env=env, text=True, timeout=4)

    def test_brief_preview_and_read_only_expansion(self):
        for sid in ("agy", "codex"):
            with self.subTest(harness=sid):
                sent = self.c.send("claude", sid, "Please verify pagination.\n" + "More details. " * 30,
                                   expects_reply=True)
                self.assertNotIn("Please verify", self.render(sid))
                self.c.claim_inbox(sid)
                bar = self.render(sid)
                heading = f"Message from API [{proto.session_ref('claude')}] (Claude Code) · reply requested"
                self.assertIn(heading, bar)
                self.assertIn("Please verify", bar)
                self.assertNotIn("cross-session-message", bar)
                full = self.recent(sid)
                self.assertIn(heading, full)
                self.assertIn("More details. " * 29, full)
                self.assertEqual(self.c.claim_inbox(sid)["count"], 0)
                self.c.cancel("claude", sent["message_id"])
                self.assertNotIn("Please verify", self.recent(sid))
                self.assertNotIn("Please verify", self.render(sid))

    def test_expiry_and_context_filter(self):
        self.c.send("claude", "codex", "history")
        self.c.claim_inbox("codex")
        with sqlite3.connect(self.broker.db_path) as db:
            db.execute("UPDATE messages SET claimed_at_ms=claimed_at_ms-65000")
            db.execute("UPDATE sessions SET started_at_ms=started_at_ms-65000")
        self.assertNotIn("history", self.render("codex"))
        self.assertIn("history", self.recent("codex"))
        self.c.register(session_id="codex", harness="codex", cwd=self.broker.unfenced_cwd, scope_id="new")
        self.assertNotIn("history", self.recent("codex"))
        with self.assertRaises(iclient.IntercomClientError) as err:
            self.c.call("recent_inbox", {"session_id": "codex", "via_mcp": True})
        self.assertEqual(err.exception.code, "E_FORBIDDEN")

    def test_other_process_cannot_read_history_by_id(self):
        script = """
import sys, time
sys.path.insert(0, sys.argv[1])
from client import IntercomClient
c = IntercomClient(sys.argv[2], auto_start=False)
c.register(session_id='unrelated', harness='agy', cwd=sys.argv[3])
print('registered',flush=True)
sys.stdin.readline()
"""
        p = subprocess.Popen([sys.executable, "-B", "-c", script, str(CLI.parent),
                              self.broker.native_sock, self.broker.unfenced_cwd], env=self.env,
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.broker.track_proc(p)
        self.assertEqual(p.stdout.readline().strip(), "registered")
        with self.assertRaises(iclient.IntercomClientError) as err:
            self.c.call("recent_inbox", {"session_id": "unrelated"})
        self.assertEqual(err.exception.code, "E_FORBIDDEN")
        p.communicate("\n", timeout=3)


if __name__ == "__main__":
    unittest.main()
