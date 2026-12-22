"""Delivery invariants exercised directly on an isolated WAL database."""
import json
import os
import sqlite3
import tempfile
import unittest
from unittest import mock

import protocol as proto
from store import IntercomError, IntercomStore


class StoreDeliveryTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.cwd = root.name
        config = mock.patch.dict(os.environ, {"HOME": self.cwd, "LLM_INTERCOM_FENCES": "[]"})
        config.start()
        self.addCleanup(config.stop)
        self.db = IntercomStore(os.path.join(self.cwd, "mail.sqlite"))
        self.addCleanup(self.db.close)
        self.register("a")
        self.register("b", harness="codex")

    def register(self, sid, harness="claude", **kwargs):
        return self.db.register_session(
            sid, harness, self.cwd, os.getpid(), os.getuid(),
            name=sid, repo_root=None, git_branch=None, **kwargs,
        )

    def send(self, mid, **kwargs):
        return self.db.enqueue_message("a", "b", kwargs.pop("text", mid), message_id=mid, **kwargs)

    def test_one_way_updates_and_other_peers_never_spend_return_budget(self):
        self.register("c")
        self.db.max_peer_turns = 2
        for i in range(40):
            self.send(f"status-{i}")
            self.db.enqueue_message("c", "b", f"progress-{i}")
            self.assertEqual(len(self.db.claim_inbox("b")), 2)
        self.assertEqual(self.db.get_session("b")["peer_turns_since_human"], 40)
        for i in range(20):
            self.db.enqueue_message("b", "a", f"outgoing-{i}")
        self.db.enqueue_message("b", "c", "independent")

    def test_parallel_answers_to_one_batch_use_one_turn(self):
        self.db.max_peer_turns = 2
        self.send("q1", expects_reply=True)
        self.send("q2", expects_reply=True)
        self.db.claim_inbox("b")
        for q in ("q1", "q2"):
            self.db.enqueue_message("b", "a", f"answer-{q}", reply_to=q)
        self.db.enqueue_message("b", "a", "follow-up")
        self.send("next")
        self.db.claim_inbox("b")
        self.db.enqueue_message("b", "a", "another return")
        with self.assertRaises(IntercomError) as err:
            self.db.enqueue_message("b", "a", "blocked")
        self.assertEqual(err.exception.code, "E_LOOP_PAUSED")

    def test_human_prompt_separates_same_millisecond_deliveries(self):
        self.db.max_peer_turns = 1
        with mock.patch("time.time", return_value=proto.now_ms() / 1000):
            self.send("old")
            self.db.claim_inbox("b")
            self.db.mark_human_turn("a")
            self.db.enqueue_message("b", "a", "independent")
            self.db.enqueue_message("b", "a", "still independent")
            self.send("fresh")
            self.db.claim_inbox("b")
            self.db.enqueue_message("b", "a", "response")
            with self.assertRaises(IntercomError) as err:
                self.db.enqueue_message("b", "a", "over limit")
            self.assertEqual(err.exception.code, "E_LOOP_PAUSED")

    def test_provisional_injection_cannot_charge_an_unrelated_send(self):
        self.db.max_peer_turns = 1
        self.send("provisional")
        self.db.claim_inbox("b", pending_delivery="writing")
        self.db.enqueue_message("b", "a", "during write")
        self.db.rollback_claim("b", ["provisional"])
        self.db.enqueue_message("b", "a", "after rollback")

    def test_idle_notices_only_count_for_a_new_watch(self):
        self.db.max_peer_turns = 1
        self.send("watch", notify_when_idle=True)
        self.db.update_presence("b", status="idle")
        self.db.claim_inbox("a")
        self.send("regular")
        self.send("watch-again", notify_when_idle=True)
        self.db.update_presence("b", status="idle")
        self.db.claim_inbox("a")
        self.send("third-watch", notify_when_idle=True)
        with self.assertRaises(IntercomError) as err:
            self.send("over-limit")
        self.assertEqual(err.exception.code, "E_LOOP_PAUSED")

    def test_default_guard_stops_real_loop_only_after_256_returns(self):
        self.assertEqual(self.db.max_peer_turns, 256)
        self.register("c")
        with mock.patch("time.time", return_value=proto.now_ms() / 1000):
            for i in range(256):
                self.send(f"question-{i}")
                self.db.claim_inbox("b")
                self.db.enqueue_message("b", "a", f"answer-{i}", message_id=f"reply-{i}")
                self.db.claim_inbox("a")
            replay = self.db.enqueue_message("b", "a", "answer-255", message_id="reply-255")
            self.assertTrue(replay["replayed"])
            with self.assertRaises(IntercomError) as err:
                self.db.enqueue_message("b", "a", "blocked", message_id="overflow")
            self.assertEqual(err.exception.code, "E_LOOP_PAUSED")
            self.assertIsNone(self.db.get_message("overflow"))
            self.db.enqueue_message("b", "c", "independent")

    def test_pair_pause_survives_restart_and_denial_is_atomic(self):
        self.db.max_peer_turns = 1
        self.send("one")
        self.db.claim_inbox("b")
        self.db.enqueue_message("b", "a", "first", message_id="accepted")
        self.db.conn.execute("UPDATE sessions SET loop_paused=1 WHERE session_id='b'")
        self.db.close()
        self.db = IntercomStore(os.path.join(self.cwd, "mail.sqlite"), max_peer_turns=1)
        self.addCleanup(self.db.close)
        self.assertFalse(self.db.get_session("b")["loop_paused"])
        self.register("b", harness="codex")
        with self.assertRaises(IntercomError) as error:
            self.db.enqueue_message("b", "a", "denied", supersedes="accepted", expects_reply=True,
                                    notify_when_idle=True, message_id="denied")
        self.assertEqual(error.exception.code, "E_LOOP_PAUSED")
        self.assertEqual(self.db.get_message("accepted")["state"], "queued")
        self.assertIsNone(self.db.get_message("denied"))
        self.assertEqual(self.db.get_open_asks_for("a"), [])
        self.assertEqual(self.db.conn.execute("SELECT COUNT(*) FROM idle_watches").fetchone()[0], 0)
        self.db.mark_human_turn("a")
        self.db.enqueue_message("b", "a", "resumed")

    def test_quiet_reset_is_not_extended_by_rejected_attempts(self):
        self.db.max_peer_turns = 1
        start = proto.now_ms()
        with mock.patch("time.time", return_value=start / 1000) as clock:
            self.send("one")
            self.db.claim_inbox("b")
            self.db.enqueue_message("b", "a", "response")
            clock.return_value += proto.PEER_QUIET_MS / 1000 - 1
            with self.assertRaises(IntercomError) as err:
                self.db.enqueue_message("b", "a", "paused")
            self.assertEqual(err.exception.code, "E_LOOP_PAUSED")
            clock.return_value += 1
            self.db.enqueue_message("b", "a", "resumed")
            self.db.enqueue_message("b", "a", "still open")

    def test_pair_reset_on_scope_change_and_prune(self):
        self.db.max_peer_turns = 1
        self.send("one")
        self.db.claim_inbox("b")
        self.db.enqueue_message("b", "a", "response")
        self.register("a", scope_id="new")
        self.register("b", scope_id="new")
        self.db.enqueue_message("b", "a", "new scope")
        self.db.conn.execute("DELETE FROM sessions WHERE session_id='a'")
        self.assertEqual(self.db.conn.execute("SELECT COUNT(*) FROM peer_exchanges").fetchone()[0], 0)

    def test_rollback_and_unclaimed_mail_do_not_count_as_exchanges(self):
        self.db.max_peer_turns = 1
        self.send("rolled")
        self.db.claim_inbox("b")
        self.db.rollback_claim("b", ["rolled"])
        self.db.enqueue_message("b", "a", "independent")
        self.send("pending")
        self.db.enqueue_message("b", "a", "also independent")
        self.db.enqueue_message("b", "a", "open")

    def test_direct_answers_count_and_cannot_open_another_wait_while_paused(self):
        self.db.max_peer_turns = 1
        self.send("question", expects_reply=True)
        self.db.claim_inbox("b")
        self.db.enqueue_message("b", "a", "first", reply_to="question", message_id="answer")
        self.db.record_receipt("a", "answer", "acknowledged")
        self.send("another", expects_reply=True)
        with self.assertRaises(IntercomError) as blocked:
            self.send("limit reached")
        self.assertEqual(blocked.exception.code, "E_LOOP_PAUSED")
        with self.assertRaises(IntercomError):
            self.db.enqueue_message("b", "a", "compound", reply_to="another", expects_reply=True)
        self.assertTrue(self.db.ask_is_open("another"))
        self.db.enqueue_message("b", "a", "real answer", reply_to="another")
        self.assertFalse(self.db.ask_is_open("another"))
        with self.assertRaises(IntercomError) as expired:
            self.db.enqueue_message("b", "a", "duplicate answer", reply_to="another")
        self.assertEqual(expired.exception.code, "E_LOOP_PAUSED")

    def test_mixed_relay_batch_and_rollback_preserve_direct_routes(self):
        for sid in ("origin", "other"):
            self.register(sid)
        self.send("relay", hop_chain=["origin"], priority="now")
        self.db.enqueue_message("origin", "b", "direct", message_id="direct")
        self.db.enqueue_message("other", "b", "status", priority="later")
        self.db.claim_inbox("b")
        direct = self.db.enqueue_message("b", "origin", "direct response")
        self.assertEqual(direct["message"]["hop_chain"], ["b"])
        self.db.rollback_claim("b", ["direct"])
        inferred = self.db.enqueue_message("b", "origin", "after a relay", hop_chain=[])
        self.assertEqual(inferred["message"]["hop_chain"], ["origin", "a", "b"])
        with self.assertRaises(IntercomError) as cycle:
            self.db.enqueue_message("b", "origin", "circular", hop_chain=["origin", "a"])
        self.assertEqual(cycle.exception.code, "E_HOP_CYCLE")
        self.db.enqueue_message("b", "other", "respond", notify_when_idle=True)
        self.db.update_presence("other", status="idle")
        self.db.claim_inbox("b", priorities=["later"])
        still = self.db.enqueue_message("b", "origin", "still on the relay path")
        self.assertEqual(still["message"]["hop_chain"], ["origin", "a", "b"])

    def test_reading_a_relay_does_not_refuse_a_known_peer_but_a_ring_still_stops(self):
        self.register("c")
        self.db.enqueue_message("a", "c", "request")
        self.db.claim_inbox("c")
        self.db.enqueue_message("a", "b", "note")
        self.db.claim_inbox("b")
        self.db.enqueue_message("b", "c", "relay")
        self.db.claim_inbox("c")
        self.db.enqueue_message("c", "a", "report back")
        for sid in ("a", "b", "c"):
            self.db.mark_human_turn(sid)
        ring, hops = ("a", "b", "c"), 0
        with self.assertRaises(IntercomError) as err:
            for hops in range(40):
                self.db.enqueue_message(ring[hops % 3], ring[(hops + 1) % 3], f"hop {hops}")
                self.db.claim_inbox(ring[(hops + 1) % 3])
        self.assertEqual(err.exception.code, "E_HOP_DEPTH")
        self.assertLessEqual(hops, proto.MAX_HOP_DEPTH)

    def newest_receipt(self, mid):
        return self.db.conn.execute(
            "SELECT status FROM receipts WHERE message_id=? ORDER BY id DESC LIMIT 1", (mid,)).fetchone()[0]

    def test_every_ending_leaves_a_receipt(self):
        self.send("expired")
        self.send("old")
        self.send("new", supersedes="old")
        self.db.conn.execute("UPDATE messages SET expires_at_ms=1 WHERE message_id='expired'")
        self.db.reap_stale()
        self.db.update_presence("b", inbound_policy="hold")
        self.send("held")
        self.db.conn.execute("UPDATE messages SET expires_at_ms=1 WHERE message_id='held'")
        with self.assertRaises(IntercomError):
            self.db.resolve_held("b", "held", approve=True)
        self.register("b", harness="codex", scope_id="elsewhere")
        self.assertEqual(self.db.claim_inbox("b"), [])
        for mid, state in (("expired", "expired"), ("old", "superseded"), ("held", "expired"), ("new", "refused")):
            with self.subTest(mid=mid):
                self.assertEqual(self.db.get_message(mid)["state"], state)
                self.assertEqual(self.newest_receipt(mid), state)

    def test_reply_to_a_plain_message_is_not_called_late(self):
        self.send("note")
        self.send("question", expects_reply=True)
        self.db.claim_inbox("b")
        self.db.conn.execute("UPDATE ask_edges SET status='expired' WHERE message_id='question'")
        plain = self.db.enqueue_message("b", "a", "answer to a note", reply_to="note")
        self.assertIsNone(plain["demoted"])
        self.assertEqual((plain["message"]["reply_to"], plain["message"]["late_reply_to"]), ("note", None))
        late = self.db.enqueue_message("b", "a", "answer too late", reply_to="question")
        self.assertEqual((late["demoted"], late["message"]["late_reply_to"]), ("late_reply", "question"))

    def test_lapsed_question_is_named_as_one_unless_withdrawn(self):
        for mid in ("lapsed", "withdrawn"):
            self.send(mid, expects_reply=True)
        self.db.conn.execute("UPDATE ask_edges SET expires_at_ms=1 WHERE message_id='lapsed'")
        self.db.conn.execute("UPDATE ask_edges SET status='cancelled' WHERE message_id='withdrawn'")
        shown = {m["message_id"]: proto.format_inbound_message(m) for m in self.db.claim_inbox("b")}
        self.assertIn("This was a question", shown["lapsed"])
        self.assertIn('expects-reply="false"', shown["lapsed"])
        self.assertNotIn("This was a question", shown["withdrawn"])

    def test_failed_claim_does_not_revive_a_superseded_message(self):
        self.send("old")
        self.db.claim_inbox("b", claimer="hook")
        self.send("new", supersedes="old")
        self.assertEqual(self.db.rollback_claim("b", ["old"], "hook"), 0)
        self.assertEqual([m["message_id"] for m in self.db.claim_inbox("b")], ["new"])

    def test_undelivered_answer_returns_to_the_inbox_only_for_its_own_claimer(self):
        self.send("answer")
        self.db.conn.execute("UPDATE messages SET claimed_by='ask-rpc', claimed_at_ms=1 WHERE message_id='answer'")
        self.db.record_receipt("b", "answer", "acknowledged")
        self.assertEqual(self.db.rollback_claim("b", ["answer"]), 0)
        self.assertEqual(self.db.rollback_claim("b", ["answer"], "ask-rpc"), 1)
        self.assertEqual([m["message_id"] for m in self.db.claim_inbox("b")], ["answer"])

    def test_one_shot_runs_are_hidden_but_replies_still_reach_them(self):
        self.register("run", harness="agy", meta={"headless": True})
        self.assertNotIn("run", [p["session_id"] for p in self.db.list_peers("a", include_disconnected=True)])
        self.assertEqual(self.db.resolve_target("run", "a")["session_id"], "run")
        with self.assertRaises(IntercomError):
            self.db.resolve_target("agy", "a")

    def test_live_peers_come_first_and_same_names_are_told_apart(self):
        for i in range(8):
            self.register(f"twin-{i}", meta={"title": f"Task {i}"})
            self.db.update_presence(f"twin-{i}", name="twin")
        self.db.mark_disconnected("twin-0")
        with mock.patch("time.time", return_value=proto.now_ms() / 1000 + 60):
            self.db.update_presence("twin-0", status="disconnected")
        rows = self.db.list_peers("a", include_disconnected=True)
        self.assertEqual(rows[-1]["session_id"], "twin-0")
        with self.assertRaises(IntercomError) as err:
            self.db.resolve_target("twin", "a", show_titles=True)
        self.assertRegex(str(err.exception), r"'Task \d'.*\+1 more")

    def test_later_mail_does_not_wait_out_a_long_turn(self):
        for mid, quiet in (("old", False), ("old-quiet", True), ("fresh", False), ("in-flight", False)):
            self.send(mid, priority="later", no_wake=quiet)
        self.db.claim_inbox("b", message_ids=["in-flight"])
        self.db.conn.execute("UPDATE messages SET created_at_ms=created_at_ms-? WHERE message_id!='fresh'", (proto.LATER_WAIT_MS,))
        self.assertEqual(self.db.claim_inbox("b", ("now", "next")), [])
        self.db.reap_stale(is_pid_alive_fn=lambda pid: True)
        self.assertEqual([m["message_id"] for m in self.db.claim_inbox("b", ("now", "next"))], ["old", "old-quiet"])
        self.assertEqual([m["message_id"] for m in self.db.claim_inbox("b")], ["fresh"])
        self.assertEqual(self.db.get_message("in-flight")["priority"], "later")
        self.assertTrue(self.send("old", priority="later")["replayed"])

    def test_title_is_not_activity(self):
        self.db.conn.execute("UPDATE sessions SET last_seen_ms=5 WHERE session_id='b'")
        self.db.update_presence("b", meta_patch={"title": "New title"})
        self.assertEqual(self.db.get_session("b")["last_seen_ms"], 5)
        self.db.update_presence("b", status="busy", meta_patch={"title": "Newer"})
        self.assertGreater(self.db.get_session("b")["last_seen_ms"], 5)

    def test_agent_cannot_relabel_its_own_row(self):
        self.assertEqual(self.register("b", harness="cli")["harness"], "codex")

    def test_reply_to_a_closed_command_line_sender_is_refused(self):
        self.register("cli-1", harness="cli")
        self.db.mark_disconnected("cli-1")
        with self.assertRaises(IntercomError) as err:
            self.db.enqueue_message("a", "cli-1", "answer")
        self.assertEqual(err.exception.code, "E_TARGET_DISCONNECTED")

    def test_earlier_unread_ignores_fresh_and_read_mail(self):
        def earlier():
            return self.db.earlier_unread(self.db.get_message("latest"))
        for mid in ("waiting", "read", "gone", "latest"):
            self.send(mid)
        self.assertIsNone(earlier())
        self.db.claim_inbox("b", message_ids=["read"])
        old = proto.now_ms() - 3_600_000
        self.db.conn.execute("UPDATE messages SET created_at_ms=? WHERE message_id!='latest'", (old,))
        self.db.conn.execute("UPDATE messages SET expires_at_ms=? WHERE message_id='gone'", (proto.now_ms() - 1000,))
        self.db.reap_stale()
        self.assertEqual(earlier(), {"count": 1, "oldest_ms": old, "expired": 1})

    def test_the_brokers_own_notice_is_not_mail_from_the_peer(self):
        self.send("watched", notify_when_idle=True)
        self.db.claim_inbox("b")
        self.db.update_presence("b", status="idle")
        self.db.conn.execute("UPDATE messages SET created_at_ms=1")
        latest = self.db.enqueue_message("b", "a", "first message ever")["message"]
        self.assertIsNone(self.db.earlier_unread(latest))

    def test_a_watcher_that_has_gone_cannot_keep_its_peer_busy(self):
        self.register("cli-1", harness="cli")
        self.db.enqueue_message("cli-1", "b", "tell me when done", notify_when_idle=True)
        self.db.mark_disconnected("cli-1")
        self.db.update_presence("b", status="busy")
        session, fired = self.db.update_presence("b", status="idle")
        self.assertEqual((session["status"], fired), ("idle", []))

    def test_a_bridge_reconnect_is_not_activity(self):
        self.register("a", status="idle", connected=True)
        self.db.conn.execute("UPDATE sessions SET last_seen_ms=5, connected=0")
        self.assertEqual(self.register("a", status="idle", connected=True)["last_seen_ms"], 5)
        self.assertGreater(self.register("a", status="busy", connected=True)["last_seen_ms"], 5)

    def test_titles_are_listed_only_on_request(self):
        self.register("other", meta={"title": "Private matter"})
        def titles(**kwargs):
            return [p["meta"].get("title") for p in self.db.list_peers("a", **kwargs) if p["session_id"] == "other"]
        self.assertEqual((titles(), titles(show_titles=True)), ([None], ["Private matter"]))

    def test_idle_watch_survives_the_mailbox_deadline_of_a_read_message(self):
        self.send("watched", notify_when_idle=True)
        self.db.claim_inbox("b")
        self.db.conn.execute("UPDATE messages SET expires_at_ms=1 WHERE message_id='watched'")
        self.assertEqual(len(self.db.update_presence("b", status="idle")[1]), 1)

    def test_held_watches_wait_for_approval_and_asks_do_not_deadlock(self):
        self.db.update_presence("b", inbound_policy="hold")
        self.send("held", expects_reply=True, notify_when_idle=True)
        self.assertFalse(self.db.update_presence("b", status="idle")[1])
        with self.assertRaises(IntercomError) as err:
            self.db.enqueue_message("b", "a", "reverse", expects_reply=True)
        self.assertEqual(err.exception.code, "E_MUTUAL_ASK")
        self.db.resolve_held("b", "held", True)
        self.assertEqual(len(self.db.update_presence("b", status="idle")[1]), 1)
        self.assertFalse(self.db.update_presence("b", status="idle")[1])

    def test_pending_asks_detect_longer_cycles_and_ignore_closed_edges(self):
        self.register("c")
        self.send("question", expects_reply=True)
        self.db.enqueue_message("b", "c", "second", expects_reply=True)
        with self.assertRaises(IntercomError) as err:
            self.db.enqueue_message("c", "a", "third", expects_reply=True)
        self.assertEqual(err.exception.code, "E_MUTUAL_ASK")
        self.db.cancel_ask("a", "question")
        self.db.enqueue_message("c", "a", "ok", expects_reply=True)

    def test_peer_scope_change_removes_stale_reply_hint(self):
        self.send("question", expects_reply=True)
        self.register("a", scope_id="unreachable")
        self.assertFalse(self.db.claim_inbox("b")[0]["expects_reply"])

    def test_expired_question_remains_readable_without_a_waiting_hint(self):
        self.send("expired", expects_reply=True)
        self.assertTrue(self.db.peek_inbox("b")[0]["expects_reply"])
        self.db.conn.execute("UPDATE ask_edges SET expires_at_ms=0")
        self.assertFalse(self.db.peek_inbox("b")[0]["expects_reply"])
        self.assertFalse(self.db.claim_inbox("b")[0]["expects_reply"])
        self.assertTrue(self.db.get_message("expired")["expects_reply"])

    def test_visibility_precedes_limit_and_count(self):
        self.send("old", priority="now")
        self.send("old-2", priority="now", expects_reply=True)
        self.register("a", scope_id="new")
        self.register("b", scope_id="new")
        self.send("eligible")
        self.assertEqual(self.db.unread_count("b"), 1)
        self.assertEqual(self.db.peek_inbox("b", max_count=1)[0]["message_id"], "eligible")
        self.assertEqual(self.db.claim_inbox("b", max_count=1)[0]["message_id"], "eligible")
        self.assertEqual(self.db.get_message("old")["state"], "refused")
        self.assertEqual(self.db.get_open_asks_for("b"), [])
        self.assertEqual(self.db.unread_count("b"), 0)

    def test_wake_and_priority_filter_before_limit(self):
        self.send("quiet", no_wake=True, priority="now")
        self.send("notify", priority="later")
        self.assertEqual(
            self.db.peek_inbox("b", queued_only=True, wake_only=True, max_count=1),
            [{"message_id": "notify", "priority": "later"}],
        )
        self.assertEqual(self.db.peek_inbox("b", max_count=1, priorities=["later"])[0]["text"], "notify")
        self.assertEqual(self.db.claim_inbox("b", message_ids=[]), [])
        self.assertEqual(self.db.unread_count("b"), 2)

    def test_badge_omits_fenced_mail_even_when_cwd_is_public(self):
        self.db.conn.execute("UPDATE sessions SET privacy_fence='isolated'")
        self.send("fenced")
        self.assertEqual(self.db.unread_count(harness="codex", cwd=self.cwd), 0)
        self.assertEqual(self.db.unread_count("b"), 1)

    def test_wire_budget_includes_json_escaping_and_attachments(self):
        self.send("first", text="a" + "\x01" * 100_000)
        self.send("second", text="b" + "\x01" * 100_000)
        self.send("third", attachments=["x" * 540_000])
        self.send("fourth", attachments=["y" * 540_000])
        for mid in ("first", "second", "third", "fourth"):
            claimed = self.db.claim_inbox("b")
            self.assertEqual([m["message_id"] for m in claimed], [mid])
        with self.assertRaises(IntercomError):
            self.send("invalid", attachments=[float("inf")])
        self.assertIsNone(self.db.get_message("invalid"))
        with self.assertRaises(IntercomError):
            self.send("too-large", attachments=["x" * proto.MAX_FRAME_BYTES])
        self.assertEqual(self.db.unread_count("b"), 0)

    def test_partial_cancelled_and_multi_batch_rollback(self):
        self.send("first", hop_chain=["origin"])
        self.send("second")
        self.db.claim_inbox("b")
        self.send("third")
        self.db.claim_inbox("b")
        self.db.rollback_claim("b", ["first"])
        self.assertEqual(self.db.get_session("b")["peer_turns_since_human"], 2)
        self.db.cancel_message("a", "second")
        ids = ["second", "third", "third", "other"]
        self.assertEqual(self.db.rollback_claim("b", ids, "not-hook"), 0)
        self.assertEqual(self.db.rollback_claim("b", ids, "hook"), 1)
        self.assertEqual(self.db.get_session("b")["peer_turns_since_human"], 0)
        self.assertEqual(self.db.get_session("b")["last_claimed_hop_chain"], [])
        receipts = self.db.conn.execute(
            "SELECT message_id, status FROM receipts WHERE id > "
            "(SELECT MAX(id) FROM receipts WHERE status='cancellation_requested')"
        ).fetchall()
        self.assertCountEqual([tuple(r) for r in receipts], [("second", "cancelled"), ("third", "queued")])

    def test_rollback_restores_prior_chain_and_respects_human_reset(self):
        self.send("earlier", hop_chain=["origin"])
        self.db.claim_inbox("b")
        self.send("later")
        self.db.claim_inbox("b")
        self.db.rollback_claim("b", ["later"])
        self.assertEqual(self.db.get_session("b")["last_claimed_hop_chain"], ["origin", "a"])
        self.db.mark_human_turn("b")
        self.db.claim_inbox("b")
        self.db.rollback_claim("b", ["earlier"])
        self.assertEqual(self.db.get_session("b")["peer_turns_since_human"], 1)
        self.assertEqual(self.db.get_session("b")["last_claimed_hop_chain"], ["a"])
        self.send("extra")
        self.db.claim_inbox("b", mark_peer_turn=False)
        self.db.rollback_claim("b", ["extra"])
        self.assertEqual(self.db.get_session("b")["peer_turns_since_human"], 1)

    def test_terminal_receipts_close_asks_and_remain_terminal(self):
        for state in ("refused", "expired", "cancelled"):
            self.send(state, expects_reply=True)
            self.db.record_receipt("b", state, state)
            self.assertEqual(self.db.get_open_asks_for("b"), [])
            with self.assertRaises(IntercomError):
                self.db.record_receipt("b", state, "acknowledged")
            self.assertEqual(self.db.get_message(state)["state"], state)
        self.send("accepted")
        self.db.record_receipt("b", "accepted", "acknowledged")
        with self.assertRaises(IntercomError):
            self.db.record_receipt("b", "accepted", "cancelled")
        self.assertEqual(self.db.get_message("accepted")["state"], "acknowledged")

    def test_hold_checks_expiry_scope_and_owner_decision(self):
        self.db.update_presence("b", inbound_policy="hold")
        self.assertEqual(self.register("b")["inbound_policy"], "hold")
        self.send("held", text="private text", expects_reply=True, attachments=["private attachment"])
        self.assertEqual(self.db.get_open_asks_for("b"), [])
        with self.assertRaises(IntercomError):
            self.db.enqueue_message("b", "a", "reply", reply_to="held")
        self.assertNotIn("private", json.dumps(self.db.peek_inbox("b", include_held=True)))
        decision = self.db.resolve_held("b", "held", False)
        self.assertNotIn("private", json.dumps(decision))
        self.send("stale")
        self.db.conn.execute("UPDATE messages SET expires_at_ms=0 WHERE message_id='stale'")
        with self.assertRaises(IntercomError):
            self.db.resolve_held("b", "stale", True)
        self.assertEqual(self.db.get_message("stale")["state"], "expired")
        self.send("drifted")
        self.register("b", scope_id="changed")
        with self.assertRaises(IntercomError):
            self.db.resolve_held("b", "drifted", True)

    def test_provenance_checks_survive_both_sessions_moving(self):
        self.send("ask", expects_reply=True)
        self.db.conn.execute("UPDATE sessions SET privacy_fence='new'")
        self.assertEqual(self.db.get_open_asks_for("b"), [])
        with self.assertRaises(IntercomError):
            self.send("ask", expects_reply=True)
        with self.assertRaises(IntercomError):
            self.db.enqueue_message("b", "a", "reply", reply_to="ask")
        with self.assertRaises(IntercomError):
            self.db.cancel_message("a", "ask")
        self.assertFalse(self.send("replacement", supersedes="ask")["superseded_matched"])
        self.assertEqual(self.db.get_message("ask")["state"], "queued")
        self.db.enqueue_message("b", "a", "fresh", expects_reply=True)

    def test_retained_reply_reserves_pruned_ask_id(self):
        self.send("question", expects_reply=True)
        self.db.claim_inbox("b")
        self.db.enqueue_message("b", "a", "answer", reply_to="question")
        self.db.conn.execute("UPDATE messages SET created_at_ms=0 WHERE message_id='question'")
        self.db.conn.execute("UPDATE ask_edges SET created_at_ms=0 WHERE message_id='question'")
        self.db.reap_stale()
        self.assertIsNone(self.db.get_message("question"))
        with self.assertRaises(IntercomError) as ctx:
            self.send("question", expects_reply=True)
        self.assertEqual(ctx.exception.code, "E_MESSAGE_ID_REUSE")

    def test_retention_bounds_stale_watches_and_disconnected_registrations(self):
        self.send("watch", notify_when_idle=True)
        self.db.cancel_message("a", "watch")
        self.assertEqual(self.db.update_presence("b", status="idle")[1], [])
        self.db.conn.execute("UPDATE idle_watches SET created_at_ms=0")
        self.assertIsNotNone(self.register("gone", status="disconnected")["disconnected_at_ms"])
        self.db.conn.execute("UPDATE sessions SET last_seen_ms=0, disconnected_at_ms=NULL WHERE session_id='gone'")
        self.db.reap_stale()
        self.assertIsNone(self.db.get_session("gone"))
        self.assertEqual(self.db.conn.execute("SELECT COUNT(*) FROM idle_watches").fetchone()[0], 0)

    def test_idle_notice_and_watch_commit_together_across_restart(self):
        self.db.update_presence("b", status="busy")
        self.send("watch", notify_when_idle=True)
        self.db.conn.execute("""
            CREATE TEMP TRIGGER fail_firing BEFORE UPDATE OF fired_at_ms ON idle_watches
            BEGIN SELECT RAISE(ABORT, 'simulated failure'); END
        """)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "simulated failure"):
            self.db.update_presence("b", status="idle")
        self.assertEqual(self.db.get_session("b")["status"], "busy")
        self.assertEqual(self.db.unread_count("a"), 0)
        self.db.conn.execute("DROP TRIGGER fail_firing")
        _, watches = self.db.update_presence("b", status="idle")
        self.assertEqual(len(watches), 1)
        self.db.close()
        self.db = IntercomStore(os.path.join(self.cwd, "mail.sqlite"))
        self.addCleanup(self.db.close)
        received = self.db.claim_inbox("a")
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["message_id"], watches[0]["notice"]["message"]["message_id"])
        self.assertEqual(received[0]["priority"], "later")
        self.assertEqual(self.db.update_presence("b", status="idle")[1], [])

    def test_mixed_watchers_enforce_policy_without_losing_other_notices(self):
        self.register("c", inbound_policy="hold")
        self.register("d", inbound_policy="refuse")
        self.send("watch", notify_when_idle=True)
        for sid in ("c", "d"):
            self.db.enqueue_message(sid, "b", "watch", notify_when_idle=True)
        _, watches = self.db.update_presence("b", status="idle")
        states = {w["watcher_session"]: w["notice"]["message"]["state"] for w in watches}
        self.assertEqual(states, {"a": "queued", "c": "held"})
        self.assertEqual(self.db.unread_count("d"), 0)
        self.assertEqual(self.db.update_presence("b", status="idle")[1], [])

    def test_expiry_wins_receipt_and_rollback_before_reaper(self):
        self.send("rolled")
        self.db.claim_inbox("b")
        self.send("stale")
        self.db.conn.execute("UPDATE messages SET expires_at_ms=0")
        with self.assertRaises(IntercomError) as err:
            self.db.record_receipt("b", "stale", "acknowledged")
        self.assertEqual(err.exception.code, "E_INVALID_STATE")
        self.assertEqual(self.db.rollback_claim("b", ["rolled"]), 0)
        self.assertEqual(self.db.get_session("b")["peer_turns_since_human"], 0)
        for mid in ("rolled", "stale"):
            self.assertEqual(self.db.get_message(mid)["state"], "expired")
            last = self.db.conn.execute(
                "SELECT status FROM receipts WHERE message_id=? ORDER BY id DESC LIMIT 1", (mid,)
            ).fetchone()
            self.assertEqual(last["status"], "expired")

    def test_reply_deadline_is_checked_after_obtaining_the_write_lock(self):
        self.send("ask", expects_reply=True, ask_timeout_ms=1000)
        deadline = self.db.conn.execute("SELECT expires_at_ms FROM ask_edges").fetchone()[0]
        with mock.patch("time.time", return_value=(deadline - 500) / 1000) as clock:
            def advance_on_begin(statement):
                if statement.startswith("BEGIN"):
                    clock.return_value = (deadline + 500) / 1000

            self.db.conn.set_trace_callback(advance_on_begin)
            try:
                result = self.db.enqueue_message("b", "a", "answer", reply_to="ask")
            finally:
                self.db.conn.set_trace_callback(None)
        self.assertEqual(result["demoted"], "late_reply")
        self.assertGreater(result["message"]["created_at_ms"], deadline)

    def test_interrupted_migration_rolls_back_and_retries(self):
        self.send("preserved")
        for field in ("claim_batch", "claim_turn"):
            self.db.conn.execute(f"ALTER TABLE messages RENAME COLUMN {field} TO old_{field}")
        alters = 0

        def deny_second_alter(action, *args):
            nonlocal alters
            if action == sqlite3.SQLITE_ALTER_TABLE:
                alters += 1
                if alters == 2:
                    return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        self.db.conn.set_authorizer(deny_second_alter)
        try:
            with self.assertRaises(sqlite3.DatabaseError):
                self.db._run_migrations()
        finally:
            self.db.conn.set_authorizer(lambda *_: sqlite3.SQLITE_OK)
        fields = {r["name"] for r in self.db.conn.execute("PRAGMA table_info(messages)")}
        self.assertFalse({"claim_batch", "claim_turn"} & fields)
        self.db.close()
        self.db = IntercomStore(os.path.join(self.cwd, "mail.sqlite"))
        self.addCleanup(self.db.close)
        self.assertEqual(self.db.claim_inbox("b")[0]["message_id"], "preserved")
        self.assertEqual(self.db.rollback_claim("b", ["preserved"]), 1)

    def test_empty_hook_claim_tolerates_unrelated_writer(self):
        self.send("later", priority="later")
        other = sqlite3.connect(self.db.db_path)
        self.addCleanup(other.close)
        self.db.conn.execute("PRAGMA busy_timeout=0")
        other.execute("BEGIN IMMEDIATE")
        self.assertEqual(self.db.claim_inbox("b", priorities=("now", "next")), [])
        self.assertEqual(self.db.claim_inbox("b", message_ids=["unrelated"]), [])
        with self.assertRaises(IntercomError) as err:
            self.db.claim_inbox("unknown")
        self.assertEqual(err.exception.code, "E_SESSION_NOT_FOUND")
        other.rollback()
        self.assertEqual(self.db.claim_inbox("b")[0]["message_id"], "later")

    def test_ref_lookup_preserves_scope_live_preference_and_ambiguity(self):
        self.register("c", status="disconnected")
        self.register("d", scope_id="other")
        self.db.conn.execute("UPDATE sessions SET ref='acdc00'")
        def resolve(query):
            return self.db.resolve_target(query, caller_session_id="a")

        self.assertEqual(resolve("ACDC00")["session_id"], "b")
        self.assertEqual(resolve("b [acdc00]")["session_id"], "b")
        self.db.update_presence("c", status="busy")
        with self.assertRaises(IntercomError) as err:
            resolve("acdc00")
        self.assertEqual(err.exception.code, "E_AMBIGUOUS_TARGET")
        self.assertEqual(resolve("codex:acdc00")["session_id"], "b")
        self.db.update_presence("b", name="aabbcc")
        self.assertEqual(resolve("aabbcc")["session_id"], "b")

    def test_name_lookup_keeps_unicode_and_returns_the_complete_session(self):
        self.db.update_presence("b", name="Ångström", model="sample")
        self.register("c", scope_id="other")
        self.db.update_presence("c", name="Ångström")
        for name in ("ÅNGSTRÖM", "ångs", "codex:Ångstr"):
            peer = self.db.resolve_target(name, caller_session_id="a")
            self.assertEqual(peer["session_id"], "b")
            self.assertEqual(peer["model"], "sample")
            self.assertNotIn("session_token", peer)

    def test_lookup_constraints_do_not_fall_back_to_unrelated_peers(self):
        self.assertEqual(self.db.list_peers("a", repo_only=True), [])
        with self.assertRaises(IntercomError):
            self.db.resolve_target("claude:codex", caller_session_id="a")


if __name__ == "__main__":
    unittest.main()
