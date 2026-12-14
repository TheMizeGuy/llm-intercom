"""Wire regressions against isolated broker processes and disposable peer sessions."""
from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import unittest

from test_adversarial import INTERCOM_DIR, IsolatedBroker, NativeWireClient, _broker_python

import protocol as proto
from client import IntercomClientError


class WireDeliveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.env = IsolatedBroker(start_immediately=False)
        self.addCleanup(self.env.cleanup)
        self.cli = self.env.client(timeout=4.0)

    def _start(self, harness: str = "agy") -> None:
        self.env.start_broker()
        for sid, kind in (("sender", "claude"), ("receiver", harness)):
            self.cli.register(
                session_id=sid, harness=kind, cwd=self.env.unfenced_cwd, name=sid, status="busy"
            )

    def _wire(self) -> NativeWireClient:
        wire = NativeWireClient(self.env.native_sock)
        self.addCleanup(wire.close)
        return wire

    def _subscribe(self, wire: NativeWireClient, sid: str = "receiver") -> str:
        ack = wire.subscribe(session_id=sid, cwd=self.env.unfenced_cwd, status="busy")
        self.assertTrue(ack["ok"])
        return ack["session"]["endpoint_epoch"]

    def test_incomplete_claim_recovers_after_broker_crash(self) -> None:
        self._start()
        mid = self.cli.send("sender", "receiver", "probe" + "\x01" * 145000)["message_id"]
        stream = self._wire()
        stream.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        stream.send_json({"id": "partial", "op": "claim_inbox", "session_id": "receiver"})
        self.assertEqual(stream.sock.recv(1), b"{")
        proc = self.env.proc
        proc.kill()
        proc.wait(timeout=3)
        try:
            for part in iter(lambda: stream.sock.recv(65536), b""):
                self.assertNotIn(b"\n", part, "The entire response was buffered before the crash")
        except ConnectionResetError:
            pass
        self.env.start_broker()
        rows = self.cli.claim_inbox("receiver")["messages"]
        self.assertEqual([r["message_id"] for r in rows], [mid])
        self.assertEqual(self.cli.claim_inbox("receiver")["count"], 0)
        self.assertEqual(self.cli.presence("receiver")["session"]["peer_turns_since_human"], 1)

    def test_cli_inbox_matches_preview_and_preserves_json(self) -> None:
        self._start()
        self.cli.presence("sender", name="API")
        self.cli.send("sender", "receiver", "Line one\n\x1b[31mLine two\x1b[0m\u202e",
                      expects_reply=True, message_id="question")
        args = [_broker_python(), "-B", os.path.join(INTERCOM_DIR, "cli.py"),
                "--socket", self.env.native_sock, "inbox", "--session", "receiver"]

        def inbox(*extra: str) -> str:
            return subprocess.check_output([*args, *extra], text=True, env=self.env.build_env(),
                                           cwd=self.env.unfenced_cwd, timeout=4)

        title = f"Message from API [{proto.session_ref('sender')}] (Claude Code) · reply requested"
        preview = inbox()
        self.assertIn(title, preview)
        self.assertIn("  Line one\n  Line two", preview)
        self.assertIn("ID question", preview)
        for forbidden in ("\x1b", "\u202e", "cross-session-message", "nonce="):
            self.assertNotIn(forbidden, preview)
        self.assertEqual(json.loads(inbox("--json"))["messages"][0]["message_id"], "question")
        self.assertEqual(inbox("--claim"), preview)
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 0)

    def test_large_peek_returns_prefix_and_full_unread_count(self) -> None:
        self._start()
        bodies = {}
        for c in "abcd":
            body = c * (256 * 1024)
            mid = self.cli.send("sender", "receiver", body)["message_id"]
            bodies[mid] = body
        page = self.cli.peek_inbox("receiver")
        self.assertEqual(page["unread_count"], 4)
        self.assertTrue(0 < len(page["messages"]) < 4)
        for row in page["messages"]:
            self.assertEqual(row["text"], bodies[row["message_id"]])
        self.assertLessEqual(len(proto.encode_ndjson(page)), proto.MAX_FRAME_BYTES)
        first = self.cli.claim_inbox("receiver")
        self.assertEqual(first["count"], 1)
        row = first["messages"][0]
        self.assertEqual(row["text"], bodies[row["message_id"]])
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 3)

    def test_bad_message_id_cannot_stall_the_mailbox(self) -> None:
        self._start()
        for mid in ("&" * 190000, "not\nroundtrippable"):
            with self.assertRaises(IntercomClientError) as err:
                self.cli.send("sender", "receiver", "invalid", message_id=mid)
            self.assertEqual(err.exception.code, "E_INVALID_REQUEST")
        self.cli.send("sender", "receiver", "valid", message_id="good")
        self.assertEqual(self.cli.claim_inbox("receiver")["messages"][0]["message_id"], "good")

    def test_push_budget_accounts_for_repeated_sender_metadata(self) -> None:
        self._start()
        self.cli.presence("sender", permission_mode="p" * (525 * 1024))
        with self.assertRaises(IntercomClientError) as err:
            self.cli.send("sender", "receiver", "cannot fit twice")
        self.assertEqual(err.exception.code, "E_PAYLOAD_TOO_LARGE")
        self.cli.presence("sender", permission_mode="default")
        mid = self.cli.send("sender", "receiver", "still deliverable")["message_id"]
        stream = self._wire()
        self._subscribe(stream)
        self.assertEqual(stream.recv_json()["message"]["message_id"], mid)

    def test_truncated_send_never_commits_without_newline(self) -> None:
        self._start()
        stream = self._wire()
        frame = proto.encode_ndjson({
            "id": "partial", "op": "send", "from_session": "sender",
            "to": "receiver", "message": "cancelled before newline",
        })
        stream.send_raw(frame[:-1])
        stream.sock.shutdown(socket.SHUT_WR)
        self.assertIsNone(stream.recv_line(timeout=2.0))
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 0)

    def test_rate_limited_pipeline_retains_request_ids(self) -> None:
        self._start()
        stream = self._wire()
        ids = [f"health-{i}" for i in range(proto.RATE_LIMIT_BURST + 20)]
        stream.send_raw(b"".join(proto.encode_ndjson({"id": rid, "op": "health"}) for rid in ids))
        replies = [stream.recv_json() for _ in ids]
        self.assertTrue(any(r.get("code") == "E_RATE_LIMITED" for r in replies))
        self.assertEqual([r["id"] for r in replies], ids)

    def test_oversize_error_is_bounded_and_pipeline_recovers(self) -> None:
        self._start()
        stream = self._wire()
        stream.send_json({"id": "huge", "op": "x" * (proto.MAX_FRAME_BYTES - 64)})
        stream.send_json({"id": "next", "op": "health"})
        error = stream.recv_json(timeout=2)
        self.assertEqual(error["id"], "huge")
        self.assertFalse(error["ok"])
        self.assertIn(error["code"], ("E_UNKNOWN_OP", "E_FRAME_TOO_LARGE", "E_INVALID_REQUEST"))
        self.assertEqual(stream.recv_json(timeout=2)["id"], "next")

    def test_disconnected_presence_retires_only_the_original_stream(self) -> None:
        self._start()
        stream = self._wire()
        self._subscribe(stream)
        self.assertFalse(stream.subscribe(session_id="sender", harness="claude")["ok"])
        result = self.cli.presence("receiver", status="disconnected")
        self.assertFalse(result["session"]["connected"])
        self.assertEqual(stream.recv_json(timeout=1)["event"], "replaced")
        self.assertIsNone(stream.recv_line(timeout=1))

    def test_ambiguous_mcp_host_cannot_drain_fenced_sibling(self) -> None:
        self._start()
        cwd = self.env.private_alpha
        for sid in ("p1", "p2"):
            session = self.cli.register(session_id=sid, harness="agy", cwd=cwd)
        self.cli.send("p1", "p2", "inside")
        request = {"session_id": "p2", "via_mcp": True}
        with self.assertRaises(IntercomClientError) as err:
            self.cli.call("claim_inbox", request)
        self.assertEqual(err.exception.code, "E_PRIVACY_FENCE")
        request["session_token"] = session["session_token"]
        self.assertEqual(self.cli.call("claim_inbox", request)["count"], 1)

    def test_badge_peek_omits_message_payloads(self) -> None:
        self._start()
        self.cli.send("sender", "receiver", "body", attachments=[{"file": "artifact"}])
        badge = self.cli.call("peek_inbox", {"session_id": "receiver", "count_only": True})
        self.assertEqual(badge["unread_count"], 1)
        self.assertEqual(badge["messages"], [])
        self.assertEqual(self.cli.claim_inbox("receiver")["count"], 1)

    def test_escaped_bodies_make_progress_across_claims(self) -> None:
        self._start()
        pending = {}
        for c in "ab":
            body = c + "\x01" * (100 * 1024)
            pending[self.cli.send("sender", "receiver", body)["message_id"]] = body
        for remaining in (1, 0):
            page = self.cli.claim_inbox("receiver")
            self.assertEqual(page["count"], 1)
            body = pending.pop(page["messages"][0]["message_id"])
            self.assertTrue(body in page["formatted_block"])
            self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], remaining)
        self.assertEqual(self.cli.claim_inbox("receiver")["count"], 0)

    def test_compact_claim_preserves_attachments_on_each_page(self) -> None:
        self._start()
        expected = []
        for rank, priority in enumerate(("now", "next", "later")):
            files = [{"name": f"{rank}.txt", "data": "x" * (16 * 1024)}]
            body = str(rank) * (150 * 1024)
            result = self.cli.send("sender", "receiver", body, priority=priority, attachments=files)
            expected.append((result["message_id"], body, files))
        for count in (2, 1):
            page = self.cli.claim_inbox("receiver")
            self.assertEqual(page["count"], count)
            for row in page["messages"]:
                mid, body, files = expected.pop(0)
                self.assertEqual(row["message_id"], mid)
                self.assertEqual(row["attachments"], files)
                self.assertTrue(body in page["formatted_block"])
                if count == 2:
                    self.assertNotIn("text", row)
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 0)

    def test_reconnect_flush_survives_backlog_beyond_write_cap(self) -> None:
        self._start()
        ids = set()
        for n in range(40):
            body = f"{n:02}" + "x" * (256 * 1024 - 2)
            ids.add(self.cli.send("sender", "receiver", body)["message_id"])
        stream = self._wire()
        self._subscribe(stream)
        # A second RPC must get service while this subscriber is applying backpressure.
        self.assertTrue(self.cli.health()["ok"])
        for _ in range(40):
            event = stream.recv_json(timeout=3.0)
            self.assertIsNotNone(event, f"stream ended with {len(ids)} undelivered")
            self.assertEqual(event["event"], "deliver")
            ids.remove(event["message"]["message_id"])
        self.assertFalse(ids)
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 40)

    def test_reconnect_matches_claim_order_when_timestamps_tie(self) -> None:
        self._start()
        ids = ["z-first", "a-second"]
        for mid in ids:
            self.cli.send("sender", "receiver", mid, message_id=mid)
        db = sqlite3.connect(self.env.db_path)
        self.addCleanup(db.close)
        with db:
            db.execute("UPDATE messages SET created_at_ms = ?", (proto.now_ms(),))
        self.assertEqual([m["message_id"] for m in self.cli.peek_inbox("receiver")["messages"]], ids)
        stream = self._wire()
        self._subscribe(stream)
        pushed = [stream.recv_json()["message"] for _ in ids]
        self.assertEqual([m["message_id"] for m in pushed], ids)
        self.assertEqual([m["message_id"] for m in self.cli.claim_inbox("receiver")["messages"]], ids)

    def test_replacement_and_external_unregister_revoke_streams(self) -> None:
        self._start()
        old, current = self._wire(), self._wire()
        first = self._subscribe(old)
        second = self._subscribe(current)
        self.assertNotEqual(first, second)
        self.assertEqual(old.recv_json(timeout=2.0)["event"], "replaced")
        self.assertIsNone(old.recv_line(timeout=2.0))
        self.assertTrue(self.cli.unregister("receiver", endpoint_epoch=first)["stale_epoch"])
        sent = self.cli.send("sender", "receiver", "still subscribed")
        self.assertEqual(current.recv_json()["message"]["message_id"], sent["message_id"])
        result = self.cli.unregister("receiver", endpoint_epoch=second)
        self.assertTrue(result["unregistered"])
        end = current.recv_json(timeout=2.0)
        if end is not None:
            self.assertEqual(end["event"], "replaced")
            self.assertIsNone(current.recv_line(timeout=2.0))

    def test_idle_notice_obeys_current_watcher_policy(self) -> None:
        self._start()
        stream = self._wire()
        self._subscribe(stream, "sender")
        for policy in ("refuse", "hold"):
            self.cli.send("sender", "receiver", policy, notify_when_idle=True)
            stream.send_json({
                "id": policy, "op": "presence", "session_id": "sender",
                "inbound_policy": policy, "owner_origin": "composer",
            })
            self.assertEqual(stream.recv_json()["session"]["inbound_policy"], policy)
            self.cli.presence("receiver", status="idle")
            self.cli.presence("receiver", status="busy")
            # An ordered RPC response delimits prior push events without a timing guess.
            stream.send_json({"id": "barrier", "op": "health"})
            for _ in range(8):
                frame = stream.recv_json(timeout=2.0)
                if frame.get("id") == "barrier":
                    break
                self.assertNotIn(frame.get("event"), ("peer_idle_notice", "deliver"))
            else:
                self.fail("missing subscriber health response")
            peek = self.cli.peek_inbox("sender", include_held=True)
            self.assertEqual([row["state"] for row in peek["messages"]], ["held"] if policy == "hold" else [])

    def test_disconnected_fence_rejects_matching_or_implicit_cwd_as_proof(self) -> None:
        self.env.start_broker()
        cwd = self.env.private_alpha
        subprocess.run(
            [_broker_python(), "-B", "-c", """
import sys
sys.path.insert(0, sys.argv[1])
from client import IntercomClient
c = IntercomClient(sys.argv[2], auto_start=False)
for sid in ("same", "implicit"):
    response = c.register(session_id=sid, harness="claude", cwd=sys.argv[3])
    assert response["session"]["privacy_fence"]
    c.unregister(sid, session_token=response["session_token"])
""", INTERCOM_DIR, self.env.native_sock, cwd],
            env=self.env.build_env(), cwd=self.env.unfenced_cwd, check=True, timeout=8.0,
        )
        with self.subTest("register"):
            with self.assertRaises(IntercomClientError) as ctx:
                self.cli.register(session_id="same", harness="claude", cwd=cwd)
            self.assertEqual(ctx.exception.code, "E_PRIVACY_FENCE")
        with self.subTest("subscribe"):
            reply = self._wire().subscribe(session_id="implicit", harness="claude")
            self.assertFalse(reply["ok"])
            self.assertEqual(reply["code"], "E_PRIVACY_FENCE")

    def _wake_probe(self) -> socket.socket:
        probe = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(probe.close)
        path = os.path.join(self.env.tmpdir, "wake.sock")
        probe.bind(path)
        fake = Path(self.env.tmpdir, "fake-codex")
        fake.write_text(
            "#!/usr/bin/env python3\n"
            "import socket, sys\n"
            "with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:\n"
            f"    s.sendto(sys.argv[3].encode(), {path!r})\n",
            encoding="utf-8",
        )
        fake.chmod(0o700)
        self.env.extra_env["LLM_INTERCOM_CODEX_BIN"] = str(fake)
        self._start("codex")
        return probe

    def test_idle_wake_ignores_no_wake_head_before_page_limit(self) -> None:
        probe = self._wake_probe()
        for n in range(20):
            self.cli.send("sender", "receiver", f"quiet {n}", priority="now", no_wake=True)
        mid = self.cli.send("sender", "receiver", "eligible", priority="later")["message_id"]
        self.cli.presence("receiver", status="idle")
        probe.settimeout(3.0)
        self.assertEqual(probe.recv(100), b"receiver")
        query = {"session_id": "receiver", "max_count": 1}
        wake = self.cli.call("peek_inbox", dict(query, wake_only=True))
        self.assertEqual(wake["messages"], [{"message_id": mid, "priority": "later"}])
        page = self.cli.call("peek_inbox", dict(query, priorities=["later"]))
        self.assertEqual([m["message_id"] for m in page["messages"]], [mid])
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 21)
        claim = self.cli.call("claim_inbox", dict(query, wake_only=True))
        self.assertEqual([m["message_id"] for m in claim["messages"]], [mid])
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 20)

    def test_failed_claim_wakes_codex_that_went_idle_during_write(self) -> None:
        probe = self._wake_probe()
        mid = self.cli.send("sender", "receiver", "probe" + "\x01" * 145000)["message_id"]
        stream = self._wire()
        stream.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        stream.send_json({"id": "partial", "op": "claim_inbox", "session_id": "receiver"})
        self.assertEqual(stream.sock.recv(1), b"{")
        self.cli.presence("receiver", status="idle")
        self.assertEqual(self.cli.peek_inbox("receiver")["unread_count"], 0)
        stream.close()
        probe.settimeout(3.0)
        self.assertEqual(probe.recv(100), b"receiver")
        self.assertEqual(self.cli.claim_inbox("receiver")["messages"][0]["message_id"], mid)

    def test_priority_claim_rearms_previously_signaled_backlog(self) -> None:
        probe = self._wake_probe()
        mid = self.cli.send("sender", "receiver", "waiting", priority="later")["message_id"]
        db = sqlite3.connect(self.env.db_path)
        self.addCleanup(db.close)
        with db:
            db.execute("UPDATE messages SET wake_dispatched_at_ms=? WHERE message_id=?", (proto.now_ms(), mid))
        self.cli.send("sender", "receiver", "overtook", priority="now")
        claimed = self.cli.claim_inbox("receiver", claimer="codex-user-prompt", max_count=1, wake_only=True)
        self.assertEqual(claimed["messages"][0]["text"], "overtook")
        self.cli.presence("receiver", status="idle")
        probe.settimeout(3.0)
        self.assertEqual(probe.recv(100), b"receiver")
        self.assertEqual(self.cli.claim_inbox("receiver")["messages"][0]["message_id"], mid)

    def test_signaled_mail_wakes_again_only_on_reconnect(self) -> None:
        probe = self._wake_probe()
        mid = self.cli.send("sender", "receiver", "still pending")["message_id"]
        db = sqlite3.connect(self.env.db_path)
        self.addCleanup(db.close)
        with db:
            db.execute("UPDATE messages SET wake_dispatched_at_ms=? WHERE message_id=?", (proto.now_ms(), mid))
        self.cli.presence("receiver", status="idle")
        probe.settimeout(0.4)
        with self.assertRaises(socket.timeout):
            probe.recv(100)
        self.cli.unregister("receiver")
        self.cli.register(session_id="receiver", harness="codex", cwd=self.env.unfenced_cwd, status="idle")
        probe.settimeout(3.0)
        self.assertEqual(probe.recv(100), b"receiver")
        self.assertEqual(self.cli.claim_inbox("receiver")["messages"][0]["message_id"], mid)

    def test_closed_codex_session_is_not_woken_before_reaper(self) -> None:
        probe = self._wake_probe()
        subprocess.run(
            [_broker_python(), "-B", "-c", """
import sys
sys.path.insert(0, sys.argv[1])
from client import IntercomClient
c = IntercomClient(sys.argv[2], auto_start=False)
c.register(session_id="departed", harness="codex", cwd=sys.argv[3], status="idle")
""", INTERCOM_DIR, self.env.native_sock, self.env.unfenced_cwd],
            env=self.env.build_env(), cwd=self.env.unfenced_cwd, check=True, timeout=5.0,
        )
        self.cli.send("sender", "departed", "keep for later")
        probe.settimeout(0.4)
        with self.assertRaises(socket.timeout):
            probe.recv(100)
        self.assertEqual(self.cli.peek_inbox("departed")["unread_count"], 1)

    def test_delayed_wake_cannot_overwrite_a_rollback(self) -> None:
        probe = self._wake_probe()
        fake = Path(self.env.tmpdir, "fake-codex")
        gate = os.path.join(self.env.tmpdir, "gate.sock")
        fake.write_text(
            f"#!{_broker_python()} -B\n"
            "import os, socket, sys\n"
            "with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:\n"
            f"    if not os.path.exists({gate!r}):\n"
            f"        s.bind({gate!r})\n"
            f"        s.sendto(b'waiting', {probe.getsockname()!r})\n"
            "        s.settimeout(2.0)\n"
            "        s.recv(10)\n"
            "    else:\n"
            f"        s.sendto(b'retry', {probe.getsockname()!r})\n",
            encoding="utf-8",
        )
        self.cli.presence("receiver", status="idle")
        mid = self.cli.send("sender", "receiver", "arrived")["message_id"]
        probe.settimeout(3.0)
        self.assertEqual(probe.recv(100), b"waiting")
        self.assertEqual(self.cli.claim_inbox("receiver", claimer="listener")["count"], 1)
        self.cli.rollback_claim("receiver", [mid], expected_claimer="listener")
        probe.sendto(b"done", gate)
        probe.settimeout(6.0)
        self.assertEqual(probe.recv(100), b"retry")
        self.assertEqual(self.cli.claim_inbox("receiver")["messages"][0]["message_id"], mid)

    def test_wake_coalesces_then_rechecks_mail_after_cooldown(self) -> None:
        probe = self._wake_probe()
        self.cli.presence("receiver", status="idle")
        self.cli.send("sender", "receiver", "first")
        probe.settimeout(3.0)
        self.assertEqual(probe.recv(100), b"receiver")
        self.assertEqual(self.cli.claim_inbox("receiver")["count"], 1)
        self.cli.send("sender", "receiver", "arrived after drain")
        probe.settimeout(0.15)
        with self.assertRaises(socket.timeout):
            probe.recv(100)
        probe.settimeout(6.0)
        self.assertEqual(probe.recv(100), b"receiver")
        self.assertEqual(self.cli.claim_inbox("receiver")["messages"][0]["text"], "arrived after drain")


if __name__ == "__main__":
    unittest.main()
