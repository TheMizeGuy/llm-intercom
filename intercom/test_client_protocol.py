"""Boundary regressions for the synchronous client and native framing."""
import errno
import hashlib
import json
import os
import runpy
import socket
import stat
import sys
import tempfile
import threading
import unittest
from unittest import mock

import client
import protocol as proto


class ProtocolTests(unittest.TestCase):
    def test_custom_socket_uses_sibling_db_unless_overridden(self):
        with tempfile.TemporaryDirectory() as parent:
            path = os.path.join(parent, "test.sock")
            with mock.patch.dict(os.environ, {"HOME": parent, "LLM_INTERCOM_SOCKET": path}, clear=True):
                defaults = runpy.run_path(proto.__file__)
                self.assertEqual(defaults["DB_PATH"], os.path.join(parent, "intercom.sqlite3"))
                os.environ["LLM_INTERCOM_DB"] = os.path.join(parent, "override.sqlite3")
                explicit = runpy.run_path(proto.__file__)
                self.assertEqual(explicit["DB_PATH"], os.environ["LLM_INTERCOM_DB"])
            os.chmod(parent, 0o750)
            proto.ensure_private_dir(parent)
            self.assertEqual(stat.S_IMODE(os.stat(parent).st_mode), 0o750)

    def test_native_peer_cred(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as parent:
            path = os.path.join(parent, "cred.sock")
            with socket.socket(socket.AF_UNIX) as listener, socket.socket(socket.AF_UNIX) as peer:
                listener.bind(path)
                listener.listen(1)
                peer.connect(path)
                conn, _ = listener.accept()
                with conn:
                    self.assertEqual(proto.get_peer_cred(conn), (os.getuid(), os.getpid()))

    def test_rejects_nonfinite_numbers_and_lone_surrogates(self):
        for value in (b"NaN", b"Infinity", b"-Infinity", b"1e999", br'"\uD800"', br'"\udfff"'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                proto.decode_ndjson(b'{"payload":[' + value + b"]}")
        with self.assertRaises(ValueError):
            proto.decode_ndjson(br'{"\ud800":1}')
        self.assertEqual(proto.decode_ndjson(br'{"v":"\ud834\udd1e"}')["v"], "\U0001D11E")
        self.assertEqual(proto.decode_ndjson(br'{"v":"\\ud800"}')["v"], r"\ud800")

    def test_reply_hint_keeps_peer_text_inside_wrapper_and_complete_ids(self):
        sid = "S" * 90
        mid = "M" * 95
        msg = dict(from_name="name-marker", from_session=sid, message_id=mid,
                   from_harness="harness-marker", expects_reply=True)
        lead, block = proto.format_inbound_message(msg).split("<cross-session-message ")
        content, hint = block.split("</cross-session-message>")
        self.assertIn(f'from-session="{sid}"', content)
        self.assertIn(f'message-id="{mid}"', content)
        self.assertIn("reply_to", hint)
        for marker in (sid, mid, "name-marker", "harness-marker"):
            self.assertNotIn(marker, lead + hint)
        self.assertTrue(proto.is_peer_wake_text(lead))

    def test_peer_guard_configuration(self):
        for value, expected in (("", 256), ("bad", 256), ("0", 256), ("-1", 256), ("512", 512)):
            with self.subTest(value=value), mock.patch.dict(os.environ, {"LLM_INTERCOM_MAX_PEER_TURNS": value}):
                settings = runpy.run_path(proto.__file__)
                self.assertEqual(settings["MAX_PEER_TURNS_WITHOUT_HUMAN"], expected)

    def test_spawn_environment_excludes_session_and_unknown_settings(self):
        src = {"PATH": "/bin", "LLM_INTERCOM_SOCKET": "custom",
               "LLM_INTERCOM_SESSION_TOKEN": "test", "LLM_INTERCOM_SESSION_ID": "test",
               "LLM_INTERCOM_OTHER_SECRET": "test"}
        self.assertEqual(proto.build_clean_subprocess_env(src, extra={"LLM_INTERCOM_SESSION_TOKEN": "test"}),
                         {"PATH": "/bin", "LLM_INTERCOM_SOCKET": "custom"})


class ScratchpadFenceTests(unittest.TestCase):
    OWNER, NUMBER = "22222222-2222-4222-8222-222222222222", "694215130027"
    CHILD, CHILD_NUMBER = "11111111-1111-4111-8111-111111111111", "785234142740"

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home = os.path.realpath(temp.name)
        self.roots = [os.path.join(home, "work", name) for name in ("private-a", "private_b", "Private.C")]
        env = mock.patch.dict(os.environ, {"HOME": home, "LLM_INTERCOM_FENCES": json.dumps(self.roots)})
        env.start()
        self.addCleanup(env.stop)
        module = runpy.run_path(proto.__file__)
        self.classify, self.slug = module["classify_privacy_fence"], module["_project_slug"]
        self.private_slug, self.label = self.slug(self.roots[0]), self.classify(self.roots[0])
        self.projects = os.path.join(home, ".claude", "projects")

    def add_transcript(self, slug, session_id):
        folder = os.path.join(self.projects, slug)
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, session_id + ".jsonl")
        with open(path, "w"):
            pass
        os.chmod(path, 0)
        return folder

    @staticmethod
    def scratchpad(number, *parts):
        return os.path.join("/private/tmp/claude-1/s", number, *parts)

    def test_fenced_owner(self):
        for root in self.roots:
            with self.subTest(root=os.path.basename(root)):
                session_id = "session-" + os.path.basename(root)
                digest = hashlib.sha256(session_id.encode()).digest()
                number = "%012d" % (int.from_bytes(digest[:8], "big") % 10**12)
                self.add_transcript(self.slug(root), session_id)
                self.assertEqual(self.classify(self.scratchpad(number, "scratchpad")), self.classify(root))

    def test_number_matches_the_folder_claude_code_makes(self):
        self.add_transcript(self.private_slug, self.OWNER)
        self.assertEqual(self.classify(self.scratchpad(self.NUMBER, "scratchpad")), self.label)

    def test_fenced_worktree_and_subfolder_owner(self):
        for suffix in ("--claude-worktrees-fix", "-app"):
            with self.subTest(suffix=suffix):
                folder = self.add_transcript(self.private_slug + suffix, self.OWNER)
                self.assertEqual(self.classify(self.scratchpad(self.NUMBER, "scratchpad")), self.label)
                os.rename(folder, os.path.join(self.projects, "-elsewhere" + suffix))
                self.assertIsNone(self.classify(self.scratchpad(self.NUMBER, "scratchpad")))

    @unittest.skipUnless(sys.platform == "darwin", "case-insensitive on APFS only")
    def test_fenced_owner_folder_in_another_case(self):
        self.add_transcript(self.private_slug.upper(), self.OWNER)
        self.assertEqual(self.classify(self.scratchpad(self.NUMBER, "scratchpad").upper()), self.label)

    def test_session_started_in_a_fenced_scratchpad_passes_the_fence_on(self):
        self.add_transcript(self.private_slug, self.OWNER)
        slug = self.scratchpad(self.NUMBER, "scratchpad", "probe").replace("/", "-")
        self.add_transcript(slug, self.CHILD)
        self.assertEqual(self.classify(self.scratchpad(self.CHILD_NUMBER, "scratchpad")), self.label)

    def test_ordinary_owner_and_unknown_number_stay_unfenced(self):
        self.add_transcript(self.private_slug, self.OWNER)
        self.add_transcript(self.private_slug + "2", self.CHILD)
        self.assertIsNone(self.classify(self.scratchpad(self.CHILD_NUMBER, "scratchpad")))
        self.assertIsNone(self.classify(self.scratchpad("000000000000", "scratchpad")))
        self.assertIsNone(self.classify(self.scratchpad(self.NUMBER + "0", "scratchpad")))

    def test_every_path_under_the_scratchpad(self):
        self.add_transcript(self.private_slug, self.OWNER)
        for parts in ((), ("scratchpad", "a", "b"), ("scratchpad", "x", ".."), ("tasks",)):
            with self.subTest(parts=parts):
                self.assertEqual(self.classify(self.scratchpad(self.NUMBER, *parts)), self.label)
        paths = ["/tmp/work", self.scratchpad(self.NUMBER, "scratchpad")]
        self.assertEqual(self.classify("/tmp", workspace_paths=paths), self.label)

    def test_missing_or_unreadable_folders_stay_unfenced(self):
        path = self.scratchpad(self.NUMBER, "scratchpad")
        self.assertIsNone(self.classify(path))
        folder = self.add_transcript(self.private_slug, self.OWNER)
        self.assertEqual(self.classify(path), self.label)
        for locked in (folder, self.projects):
            with self.subTest(locked=os.path.basename(locked)):
                os.chmod(locked, 0)
                try:
                    self.assertIsNone(self.classify(path))
                finally:
                    os.chmod(locked, 0o700)

    def test_other_paths_list_no_folder(self):
        old_layout = f"/private/tmp/claude-1/{self.private_slug}/{self.OWNER}/scratchpad"
        with mock.patch.object(os, "listdir", side_effect=AssertionError("listed a folder")):
            self.assertEqual(self.classify(old_layout), self.label)
            for path in ("/tmp/work", "/private/tmp/claude-1/s", "/private/tmp/claude-1/s/12/scratchpad"):
                self.assertIsNone(self.classify(path))


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.rpc = client.IntercomClient("unused.sock", timeout=0.5, auto_start=False)
        self.cancel = threading.Event()

    def test_pre_cancelled_ask_never_opens_socket(self):
        self.cancel.set()
        with mock.patch.object(socket, "socket") as factory:
            with self.assertRaises(client.IntercomClientError) as err:
                self.rpc.ask("a", "b", "not sent", cancel_event=self.cancel)
            self.assertEqual(err.exception.code, "E_CANCELLED")
            factory.assert_not_called()

    def test_cancel_or_timeout_during_connect_prevents_send(self):
        for cancel in (False, True):
            with self.subTest(cancel=cancel), mock.patch.object(socket, "socket") as factory:
                sock = factory.return_value.__enter__.return_value
                if cancel:
                    sock.connect.side_effect = lambda _: self.cancel.set()
                with mock.patch("client.time.monotonic", side_effect=[1, 1, 2]):
                    expected = client.IntercomClientError if cancel else client.BrokerUnavailableError
                    with self.assertRaises(expected):
                        self.rpc.call("send", {"text": "test"}, cancel_event=self.cancel)
                sock.sendall.assert_not_called()
                sock.send.assert_not_called()

    def test_cancel_after_partial_write_stops_before_frame_delimiter(self):
        with mock.patch.object(socket, "socket") as factory:
            sock = factory.return_value.__enter__.return_value

            def write_prefix(data):
                self.assertEqual(data[-1], ord("\n"))
                self.cancel.set()
                return len(data) - 1

            sock.send.side_effect = write_prefix
            with self.assertRaises(client.IntercomClientError) as err:
                self.rpc.ask("a", "b", "test", cancel_event=self.cancel)
            self.assertEqual(err.exception.code, "E_CANCELLED")
            sock.send.assert_called_once()

    def test_cancelled_connect_cannot_wait_for_the_entire_ask(self):
        with mock.patch.object(socket, "socket") as factory:
            sock = factory.return_value.__enter__.return_value

            def blocked(_path):
                self.cancel.set()
                raise socket.timeout()

            sock.connect.side_effect = blocked
            with self.assertRaises(client.IntercomClientError) as err:
                self.rpc.ask("a", "b", "wait", timeout_ms=600_000, cancel_event=self.cancel)
            self.assertEqual(err.exception.code, "E_CANCELLED")
            self.assertLessEqual(sock.settimeout.call_args.args[0], 0.15)
            sock.send.assert_not_called()

    def test_transient_connect_retry_stops_at_first_successful_write(self):
        with mock.patch.object(socket, "socket") as factory:
            sock = factory.return_value.__enter__.return_value
            sock.connect.side_effect = [BlockingIOError(errno.EAGAIN, "busy"), None]
            sock.recv.return_value = b""
            with self.assertRaisesRegex(client.BrokerUnavailableError, "before responding"):
                self.rpc.send("a", "b", "once")
            self.assertEqual(sock.connect.call_count, 2)
            sock.sendall.assert_called_once()

    def test_reply_passes_idempotency_key(self):
        with mock.patch.object(socket, "socket") as factory:
            sock = factory.return_value.__enter__.return_value

            def respond(frame):
                req = proto.decode_ndjson(frame)
                self.assertEqual(req["op"], "reply")
                self.assertEqual(req["message_id"], "r1")
                sock.recv.return_value = proto.encode_ndjson({"id": req["id"], "ok": True})

            sock.sendall.side_effect = respond
            self.assertTrue(self.rpc.reply("b", "answer", message_id="r1")["ok"])

    def test_response_requires_boolean_success_marker(self):
        with mock.patch.object(socket, "socket") as factory:
            sock = factory.return_value.__enter__.return_value

            def respond(frame):
                rid = proto.decode_ndjson(frame)["id"]
                sock.recv.return_value = proto.encode_ndjson({"ok": "false", "id": rid})

            sock.sendall.side_effect = respond
            with self.assertRaises(client.BrokerUnavailableError):
                self.rpc.health()

    def test_response_id_must_match_request(self):
        with mock.patch.object(socket, "socket") as factory:
            sock = factory.return_value.__enter__.return_value
            sock.recv.return_value = proto.encode_ndjson({"ok": True, "id": "other"})
            with self.assertRaisesRegex(client.BrokerUnavailableError, "ID mismatch"):
                self.rpc.health()

    def test_local_encoding_failure_is_a_client_error(self):
        for value, code in (("x" * proto.MAX_FRAME_BYTES, "E_FRAME_TOO_LARGE"),
                            (float("nan"), "E_INVALID_REQUEST")):
            with self.subTest(code=code), self.assertRaises(client.IntercomClientError) as err:
                self.rpc.call("send", {"text": value})
            self.assertEqual(err.exception.code, code)

    def test_peek_priorities_and_fragmented_response(self):
        with mock.patch.object(socket, "socket") as factory:
            sock = factory.return_value.__enter__.return_value

            def respond(frame):
                req = proto.decode_ndjson(frame)
                self.assertEqual(req["priorities"], ["later"])
                reply = proto.encode_ndjson({"ok": True, "id": req["id"]})
                sock.recv.side_effect = [reply[:1], reply[1:]]

            sock.sendall.side_effect = respond
            self.assertTrue(self.rpc.peek_inbox("me", priorities=("later",))["ok"])


if __name__ == "__main__":
    unittest.main()
