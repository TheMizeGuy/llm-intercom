"""Cross-session isolation checks using only temporary broker state."""
from __future__ import annotations

import os
import subprocess
import unittest

from test_adversarial import INTERCOM_DIR, IsolatedBroker, _broker_python, iclient, proto


class SessionBoundaryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.env = IsolatedBroker()
        self.addCleanup(self.env.cleanup)
        self.cli = self.env.client()
        self.private = self.env.private_alpha

    def test_disconnecting_does_not_make_an_agent_a_human_owner(self) -> None:
        self.cli.register(session_id="agent", harness="claude", cwd=self.env.unfenced_cwd)
        self.cli.unregister("agent")
        with self.assertRaises(iclient.IntercomClientError) as err:
            self.cli.presence("agent", inbound_policy="refuse")
        self.assertEqual(err.exception.code, "E_OWNER_ONLY")

    def test_hook_owner_change_rotates_proof(self) -> None:
        previous = {}
        for sid in ("active-hook", "disconnected-hook"):
            registration = dict(session_id=sid, harness="agy", cwd=self.env.unfenced_cwd)
            first = self.cli.register(**registration)
            previous[sid] = first["session_token"]
            self.assertTrue(self.cli.register(**registration)["session_token"] == previous[sid])
        self.cli.unregister("disconnected-hook")
        subprocess.run(
            [_broker_python(), "-B", "-c", """
import sys
sys.path.insert(0, sys.argv[1])
from client import IntercomClient
cli = IntercomClient(sys.argv[2], auto_start=False)
for sid in ("active-hook", "disconnected-hook"):
    current = cli.register(session_id=sid, harness="agy", cwd=sys.argv[3])
    assert current["session"]["privacy_fence"]
""", INTERCOM_DIR, self.env.native_sock, self.private],
            env=self.env.build_env(), cwd=self.env.unfenced_cwd, timeout=6, check=True,
        )
        for sid in previous:
            with self.subTest(sid=sid):
                with self.assertRaises(iclient.IntercomClientError) as err:
                    self.cli.peek_inbox(sid, session_token=previous[sid])
                self.assertEqual(err.exception.code, "E_PRIVACY_FENCE")

    def test_session_in_a_fenced_scratchpad_cannot_message_ordinary_sessions(self) -> None:
        folder = os.path.join(self.env.tmpdir, ".claude", "projects", proto._project_slug(os.path.realpath(self.private)))
        os.makedirs(folder)
        with open(os.path.join(folder, "22222222-2222-4222-8222-222222222222.jsonl"), "w"):
            pass
        self.cli.register(session_id="public", harness="claude", cwd=self.env.unfenced_cwd)
        child = self.cli.register(
            session_id="child", harness="claude", cwd="/private/tmp/claude-1/s/694215130027/scratchpad"
        )
        self.assertEqual(child["session"]["privacy_fence"], self.env.fence_label(self.private))
        with self.assertRaises(iclient.IntercomClientError) as err:
            self.cli.send("child", "public", "private text", session_token=child["session_token"])
        self.assertEqual(err.exception.code, "E_PRIVACY_FENCE")
        self.assertEqual(self.cli.peek_inbox("public")["unread_count"], 0)

    def test_unregistered_mcp_binding_does_not_default_to_public_mail(self) -> None:
        self.cli.register(session_id="public", harness="agy", cwd=self.env.unfenced_cwd)
        caller = iclient.IntercomClient(self.env.native_sock, auto_start=False, via_mcp=True)
        with self.assertRaises(iclient.IntercomClientError) as err:
            caller.send("missing-binding", "public", "undeliverable")
        self.assertEqual(err.exception.code, "E_SESSION_NOT_FOUND")
        self.assertEqual(self.cli.peek_inbox("public")["unread_count"], 0)

    def test_native_sender_without_a_return_address_cannot_leave_mail(self) -> None:
        self.cli.register(session_id="peer", harness="claude", cwd=self.env.unfenced_cwd)
        for op in ("send", "ask", "reply"):
            with self.subTest(op=op), self.assertRaises(iclient.IntercomClientError) as err:
                self.cli.call(op, {"from_session": "stale-codex", "to": "peer", "message": "question",
                                   "timeout_ms": 1000, "reply_to": "missing" if op == "reply" else None})
            self.assertEqual(err.exception.code, "E_SESSION_NOT_FOUND")
        self.assertEqual(self.cli.peek_inbox("peer")["unread_count"], 0)
        self.assertEqual(self.cli.doctor()["stats"]["open_asks"], 0)

    def claim_in_original_context(self) -> None:
        for sid in ("previous-peer", "relay"):
            self.cli.register(session_id=sid, harness="agy", cwd=self.env.unfenced_cwd)
        self.cli.send("previous-peer", "relay", "first delivery")
        claimed = self.cli.claim_inbox("relay")
        self.assertEqual(claimed["messages"][0]["hop_chain"], ["previous-peer"])

    def assert_new_chain(self) -> None:
        self.cli.send("relay", "receiver", "new delivery")
        result = self.cli.claim_inbox("receiver")
        self.assertEqual(result["messages"][0]["hop_chain"], ["relay"])
        self.assertNotIn("previous-peer", result["formatted_block"])

    def test_scope_change_starts_a_new_hop_chain(self) -> None:
        self.claim_in_original_context()
        for sid in ("relay", "receiver"):
            self.cli.register(session_id=sid, harness="agy", cwd=self.env.unfenced_cwd, scope_id="new")
        self.assert_new_chain()

    def test_fence_transition_starts_a_new_hop_chain(self) -> None:
        self.claim_in_original_context()
        self.cli.presence("relay", cwd=self.private)
        self.cli.register(session_id="receiver", harness="codex", cwd=self.private)
        self.assert_new_chain()

    def test_rollback_cannot_restore_chain_from_a_previous_scope(self) -> None:
        self.claim_in_original_context()
        for sid in ("relay", "receiver", "sender"):
            self.cli.register(session_id=sid, harness="agy", cwd=self.env.unfenced_cwd, scope_id="new")
        sent = self.cli.send("sender", "relay", "new scope delivery")
        self.assertEqual(self.cli.claim_inbox("relay")["count"], 1)
        rollback = self.cli.rollback_claim("relay", [sent["message_id"]])
        self.assertEqual(rollback["rolled_back"], 1)
        self.assert_new_chain()


if __name__ == "__main__":
    unittest.main()
