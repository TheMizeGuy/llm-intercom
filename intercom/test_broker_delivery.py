"""Ask delivery and retry regressions against isolated broker subprocesses."""
from __future__ import annotations

import asyncio
import select
import socket
import time
import unittest
from typing import Optional

from test_adversarial import IsolatedBroker, NativeWireClient, iclient, proto
from broker import IntercomBroker


class AnswerDrainTests(unittest.IsolatedAsyncioTestCase):
    async def test_slow_reader_holds_answer_until_transport_drains(self) -> None:
        broker = IntercomBroker("unused.sock", "unused.sqlite", None)
        sender, receiver = socket.socketpair()
        self.addCleanup(receiver.close)
        sender.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        receiver.setblocking(False)
        _, writer = await asyncio.open_unix_connection(sock=sender)
        self.addAsyncCleanup(writer.wait_closed)
        self.addCleanup(writer.transport.abort)
        writer.transport.set_write_buffer_limits(high=512 * 1024, low=32 * 1024)
        original = writer.transport.get_write_buffer_limits()
        result = {"reply_message": {"text": "a" * proto.MAX_TEXT_BYTES}}
        frame = proto.encode_ndjson({"id": "slow", "ok": True, **result})
        task = asyncio.create_task(broker._write_answer(writer, "slow", result))
        loop = asyncio.get_running_loop()
        data = bytearray(await asyncio.wait_for(loop.sock_recv(receiver, 1), 2))
        self.assertGreater(writer.transport.get_write_buffer_size(), 0)
        self.assertEqual(writer.transport.get_write_buffer_limits(), (0, 0))
        while len(data) < len(frame):
            chunk = await asyncio.wait_for(loop.sock_recv(receiver, 65536), 2)
            self.assertTrue(chunk)
            data.extend(chunk)
        self.assertEqual(data, frame)
        self.assertTrue(await task)
        self.assertEqual(writer.transport.get_write_buffer_limits(), original)


class BrokerDeliveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.env = IsolatedBroker()
        self.addCleanup(self.env.cleanup)
        self.client = self.env.client()
        self.register_pair()
        self.question = {
            "from_session": "caller",
            "to": "peer",
            "message": "First question",
            "message_id": "q1",
        }

    def register_pair(self, scope: Optional[str] = None) -> None:
        for sid, harness in (("caller", "agy"), ("peer", "claude")):
            self.client.register(
                session_id=sid, harness=harness, cwd=self.env.unfenced_cwd, scope_id=scope
            )

    def wire(self) -> NativeWireClient:
        wire = NativeWireClient(self.env.native_sock)
        self.addCleanup(wire.close)
        return wire

    def start_ask(self, timeout_ms: int = 8000) -> NativeWireClient:
        waiter = self.wire()
        waiter.send_json({"id": "ask", "op": "ask", "timeout_ms": timeout_ms, **self.question})
        deadline = time.monotonic() + 2.0
        while self.client.doctor()["runtime"]["pending_asks"] != 1:
            if time.monotonic() >= deadline:
                self.fail("Broker did not register the pending ask")
            time.sleep(0.02)
        return waiter

    def test_rejoined_waiters_keep_individual_deadlines(self) -> None:
        self.client.send(**self.question, expects_reply=True)
        short = self.start_ask(timeout_ms=1000)
        long = self.start_ask(timeout_ms=5000)
        timeout = short.recv_json()
        self.assertEqual(timeout["code"], "E_ASK_TIMEOUT")
        self.assertTrue(timeout["retryable"])
        readable, _, _ = select.select([long.sock], [], [], 0.25)
        self.assertFalse(readable, "Long waiter expired with the short waiter")
        self.client.reply("peer", "answer", reply_to="q1")
        result = long.recv_json()
        self.assertTrue(result["replayed"])
        self.assertEqual(result["reply_message"]["text"], "answer")
        self.assertEqual(self.client.claim_inbox("caller")["count"], 0)

    def test_shutdown_returns_error_before_eof(self) -> None:
        waiter = self.start_ask()
        proc = self.env.proc
        assert proc is not None
        proc.terminate()
        result = waiter.recv_json()
        self.assertIsNotNone(result, "Shutdown silently dropped a pending ask")
        self.assertEqual(result["id"], "ask")
        self.assertEqual(result["code"], "E_BROKER_SHUTDOWN")
        self.assertEqual(result["ask_message_id"], "q1")
        self.assertIsNone(waiter.recv_line())
        self.assertEqual(proc.wait(timeout=3), 0)

    def test_crash_clears_stale_subscriber_and_preserves_mail(self) -> None:
        subscriber = self.wire()
        ack = subscriber.subscribe(
            session_id="peer", harness="claude", cwd=self.env.unfenced_cwd
        )
        self.assertTrue(ack["session"]["connected"])
        self.client.send(**self.question)
        self.assertEqual(subscriber.recv_json()["message"]["message_id"], "q1")
        proc = self.env.proc
        assert proc is not None
        proc.kill()
        proc.wait(timeout=3)
        self.env.start_broker()
        self.assertEqual(self.client.doctor()["runtime"]["native_subscribers"], 0)
        peer = self.client.find_peer("peer", session_id="caller")["peer"]
        self.assertFalse(peer["connected"])
        replacement = self.wire()
        resumed = replacement.subscribe(
            session_id="peer", harness="claude", cwd=self.env.unfenced_cwd
        )
        self.assertTrue(resumed["session"]["connected"])
        self.assertEqual(replacement.recv_json()["message"]["message_id"], "q1")
        self.assertEqual(self.client.claim_inbox("peer")["count"], 1)
        self.assertEqual(self.client.claim_inbox("peer")["count"], 0)

    def test_failed_ask_response_leaves_answer_claimable_once(self) -> None:
        waiter = self.start_ask()
        # Break only the return path so the broker still has a pending waiter.
        waiter.sock.shutdown(socket.SHUT_RD)
        self.assertEqual(self.client.doctor()["runtime"]["pending_asks"], 1)
        sent = self.client.reply("peer", "a" * proto.MAX_TEXT_BYTES, reply_to="q1")
        deadline = time.monotonic() + 2.0
        while not self.client.peek_inbox("caller")["messages"]:
            if time.monotonic() >= deadline:
                self.fail("Answer was consumed despite a failed ask response write")
            time.sleep(0.06)
        answers = self.client.claim_inbox("caller")["messages"]
        self.assertEqual([m["message_id"] for m in answers], [sent["message_id"]])
        self.assertEqual(self.client.claim_inbox("caller")["count"], 0)

    def test_answer_recovery_does_not_leave_a_duplicate_for_the_hook(self) -> None:
        self.client.send(**self.question, expects_reply=True)
        self.client.reply("peer", "answer", reply_to="q1")
        result = self.client.ask(**self.question, timeout_ms=1500)
        self.assertEqual(result["reply_message"]["text"], "answer")
        self.assertEqual(self.client.claim_inbox("caller")["count"], 0)

    def test_known_reply_requires_original_sender_and_recipient(self) -> None:
        self.client.register(session_id="other", harness="codex", cwd=self.env.unfenced_cwd)
        waiter = self.start_ask()
        for op in ("send", "reply"):
            for sender, target in (("peer", "other"), ("other", "caller")):
                with self.subTest(op=op, sender=sender, target=target):
                    with self.assertRaises(iclient.IntercomClientError) as ctx:
                        self.client.call(op, {
                            "from_session": sender, "to": target, "reply_to": "q1",
                            "message": f"{op} from {sender} to {target}",
                        })
                    self.assertEqual(ctx.exception.code, "E_REPLY_TARGET")
                    self.assertEqual(self.client.peek_inbox(target)["unread_count"], 0)
        self.assertEqual(self.client.doctor()["stats"]["open_asks"], 1)
        self.client.reply("peer", "correct answer", reply_to="q1")
        self.assertEqual(waiter.recv_json()["reply_message"]["text"], "correct answer")

    def test_disconnect_settles_durable_ask_without_live_waiter(self) -> None:
        self.client.send(**self.question, expects_reply=True)
        self.client.unregister("peer")
        self.assertEqual(self.client.doctor()["stats"]["open_asks"], 0)
        with self.assertRaises(iclient.IntercomClientError) as ctx:
            self.client.ask(**self.question, timeout_ms=1000)
        self.assertIn(ctx.exception.code, ("E_TARGET_DISCONNECTED", "E_ASK_CANCELLED"))
        self.register_pair()
        self.client.send("peer", "caller", "reverse ask", expects_reply=True)
        self.assertEqual(self.client.doctor()["stats"]["open_asks"], 1)

    def test_cancel_during_answer_replay_produces_one_response(self) -> None:
        self.client.send(**self.question, expects_reply=True)
        self.client.send(
            "peer", "caller", "answer", reply_to="q1", message_id="r1",
            attachments=["x" * (700 * 1024)],
        )
        stream = self.wire()
        stream.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        stream.send_json({"op": "ask", "id": "retry", **self.question})
        # Cancel only after the first response bytes have reached the reader.
        self.assertTrue(select.select([stream.sock], [], [], 2)[0])
        self.client.cancel("peer", "r1")
        self.assertEqual(stream.recv_json()["id"], "retry")
        stream.send_json({"op": "health", "id": "barrier"})
        self.assertEqual(stream.recv_json()["id"], "barrier")
        self.assertEqual(self.client.peek_inbox("caller")["unread_count"], 0)

    def test_answer_recovery_survives_a_late_failed_hook_rollback(self) -> None:
        self.client.send(**self.question, expects_reply=True)
        sent = self.client.reply("peer", "answer", reply_to="q1")
        mid = sent["message_id"]
        hook = self.client.claim_inbox("caller", claimer="hook-in-progress")
        self.assertEqual(hook["messages"][0]["message_id"], mid)
        replay = self.client.ask(**self.question, timeout_ms=1500)
        self.assertEqual(replay["reply_message"]["message_id"], mid)
        self.client.rollback_claim("caller", [mid], expected_claimer="hook-in-progress")
        self.assertEqual(self.client.claim_inbox("caller")["count"], 0)

    def test_ask_replay_preserves_terminal_outcome_and_correlation(self) -> None:
        for outcome in ("refused", "superseded", "timeout", "cancelled"):
            with self.subTest(outcome=outcome):
                mid = f"question-{outcome}"
                self.question.update(message=outcome, message_id=mid)
                waiter = self.start_ask(timeout_ms=1000 if outcome == "timeout" else 8000)
                if outcome == "refused":
                    self.client.receipt("peer", mid, "refused")
                elif outcome == "superseded":
                    self.client.send("caller", "peer", "replacement", supersedes=mid)
                elif outcome == "cancelled":
                    self.client.cancel("caller", mid)
                original = waiter.recv_json(timeout=3)
                self.assertFalse(original["ok"])
                self.assertEqual(original["ask_message_id"], mid)
                with self.assertRaises(iclient.IntercomClientError) as ctx:
                    self.client.ask(**self.question, timeout_ms=1000)
                self.assertEqual(ctx.exception.code, original["code"])
                self.assertEqual(ctx.exception.payload.get("ask_message_id"), mid)
                if outcome == "timeout":
                    self.assertFalse(original["retryable"])
                    self.assertFalse(ctx.exception.payload["retryable"])

    def test_refusal_finishes_waiter_and_unblocks_reverse_ask(self) -> None:
        waiter = self.start_ask()
        self.client.receipt("peer", "q1", "refused")
        self.assertEqual(self.client.doctor()["stats"]["open_asks"], 0)
        result = waiter.recv_json(timeout=2)
        self.assertEqual(result["code"], "E_TARGET_REFUSED")
        self.assertEqual(result["ask_message_id"], "q1")
        self.client.send("peer", "caller", "Reverse question", expects_reply=True)
        self.assertEqual(self.client.doctor()["stats"]["open_asks"], 1)

    def test_stale_acknowledgement_cannot_resurrect_cancelled_message(self) -> None:
        self.client.send(**self.question)
        self.client.cancel("caller", "q1")
        try:
            self.client.receipt("peer", "q1", "acknowledged")
        except iclient.IntercomClientError as exc:
            self.assertEqual(exc.code, "E_INVALID_STATE")
        replay = self.client.send(**self.question)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["state"], "cancelled")

    def test_withdrawn_answer_is_not_replayed(self) -> None:
        self.client.send(**self.question, expects_reply=True)
        answer = self.client.reply("peer", "withdrawn", reply_to="q1")
        self.client.cancel("peer", answer["message_id"])
        with self.assertRaises(iclient.IntercomClientError) as ctx:
            self.client.ask(**self.question, timeout_ms=1500)
        self.assertNotIn("withdrawn", str(ctx.exception.payload))
        self.assertEqual(self.client.claim_inbox("caller")["count"], 0)

    def test_implicit_reply_retry_preserves_original_correlation(self) -> None:
        self.client.send(**self.question, expects_reply=True)
        payload = {"from_session": "peer", "message": "answer", "message_id": "r1"}
        self.assertEqual(self.client.call("reply", payload)["reply_to"], "q1")
        self.client.send("caller", "peer", "Second question", message_id="q2", expects_reply=True)
        replay = self.client.call("reply", payload)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["reply_to"], "q1")
        with self.assertRaises(iclient.IntercomClientError) as ctx:
            self.client.call("reply", {**payload, "message": "changed"})
        self.assertEqual(ctx.exception.code, "E_MESSAGE_ID_REUSE")
        self.assertEqual(self.client.reply("peer", "second answer")["reply_to"], "q2")
        self.assertEqual(self.client.claim_inbox("caller")["count"], 2)

    def test_answer_replays_after_peer_disconnect(self) -> None:
        waiter = self.start_ask()
        self.client.reply("peer", "answer", reply_to="q1")
        answer_id = waiter.recv_json()["reply_message"]["message_id"]
        self.client.unregister("peer")
        replay = self.client.ask(**self.question, timeout_ms=1500)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["reply_message"]["message_id"], answer_id)
        with self.assertRaises(iclient.IntercomClientError) as ctx:
            self.client.ask("caller", "peer", "new", message_id="q2", timeout_ms=1500)
        self.assertEqual(ctx.exception.code, "E_TARGET_DISCONNECTED")

    def test_scope_change_blocks_answer_replay(self) -> None:
        waiter = self.start_ask()
        self.client.reply("peer", "old-context answer", reply_to="q1")
        self.assertEqual(waiter.recv_json()["reply_message"]["text"], "old-context answer")
        self.register_pair(scope="second")
        with self.assertRaises(iclient.IntercomClientError) as ctx:
            self.client.ask(**self.question, timeout_ms=1500)
        self.assertNotIn("old-context answer", str(ctx.exception.payload))

    def test_scope_change_excludes_previous_ask_from_inference(self) -> None:
        original = self.start_ask()
        self.register_pair(scope="second")
        self.assertEqual(original.recv_json(timeout=1)["code"], "E_ASK_CANCELLED")
        self.assertEqual(self.client.doctor()["stats"]["open_asks"], 0)
        with self.assertRaises(iclient.IntercomClientError) as ctx:
            self.client.reply("peer", "new-context answer")
        self.assertEqual(ctx.exception.code, "E_NO_OPEN_ASK")


if __name__ == "__main__":
    unittest.main()
