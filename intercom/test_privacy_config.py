"""Portable configuration and privacy checks using disposable home directories."""
from __future__ import annotations

import json
import os
from pathlib import Path
import runpy
import stat
import sys
import tempfile
import unittest
from unittest import mock

import protocol as proto


class PrivacyConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        env = mock.patch.dict(os.environ, {"HOME": str(self.home)}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.config = self.home / ".config" / "llm-intercom" / "fences.json"
        self.config.parent.mkdir(parents=True)

    def test_state_and_socket_default_to_private_home_directory(self) -> None:
        settings = runpy.run_path(proto.__file__)
        state = self.home / ".local" / "state" / "llm-intercom"
        self.assertEqual(Path(settings["INTERCOM_HOME"]), Path(proto.__file__).resolve().parent)
        self.assertEqual(Path(settings["NATIVE_SOCKET_PATH"]), state / "broker.sock")
        self.assertEqual(Path(settings["DB_PATH"]), state / "intercom.sqlite3")
        state.mkdir(parents=True)
        state.chmod(0o755)
        settings["ensure_private_dir"](str(state))
        self.assertEqual(stat.S_IMODE(state.stat().st_mode), 0o700)

    def test_state_symlink_does_not_change_another_directory(self) -> None:
        settings = runpy.run_path(proto.__file__)
        state = Path(settings["STATE_DIR"])
        state.parent.mkdir(parents=True)
        shared = self.home / "shared"
        shared.mkdir()
        shared.chmod(0o755)
        state.symlink_to(shared, target_is_directory=True)
        with self.assertRaises(OSError):
            settings["ensure_private_dir"](str(state))
        self.assertEqual(stat.S_IMODE(shared.stat().st_mode), 0o755)

    def test_opt_in_file_and_environment_override(self) -> None:
        root = str(self.home / "private")
        self.assertIsNone(proto.classify_privacy_fence(root))
        self.config.write_text(json.dumps(["~/private"]), encoding="utf-8")
        label = proto.classify_privacy_fence(root)
        self.assertTrue(label)
        self.assertEqual(proto.classify_privacy_fence(root + "/nested"), label)
        self.assertIsNone(proto.classify_privacy_fence(root + "-other"))
        os.environ["LLM_INTERCOM_FENCES"] = "[]"
        self.assertIsNone(proto.classify_privacy_fence(root))
        os.environ["LLM_INTERCOM_FENCES"] = json.dumps([root])
        self.assertEqual(proto.classify_privacy_fence(root), label)
        child = proto.build_clean_subprocess_env()
        self.assertEqual(child["LLM_INTERCOM_FENCES"], os.environ["LLM_INTERCOM_FENCES"])
        self.assertEqual(child["HOME"], str(self.home))

    def test_malformed_configuration_fails_closed(self) -> None:
        for raw in ("", "{", "{}", "null", "[false]", '["relative"]', json.dumps(["~/ok", "/a\0b"])):
            with self.subTest(raw=raw):
                self.config.write_text(raw, encoding="utf-8")
                with self.assertRaises(ValueError):
                    proto.validate_privacy_config()
                with self.assertRaises(ValueError):
                    proto.classify_privacy_fence(str(self.home))
        self.config.write_text("[]", encoding="utf-8")
        os.environ["LLM_INTERCOM_FENCES"] = "not JSON"
        with self.assertRaises(ValueError):
            proto.validate_privacy_config()

    def test_broker_configuration_is_bound_to_startup(self) -> None:
        settings = runpy.run_path(proto.__file__)
        os.environ["LLM_INTERCOM_FENCES"] = '["~/first"]'
        settings["validate_privacy_config"](freeze=True)
        os.environ["LLM_INTERCOM_FENCES"] = '["~/second"]'
        self.assertTrue(settings["classify_privacy_fence"]("~/first"))
        self.assertIsNone(settings["classify_privacy_fence"]("~/second"))
        restarted = runpy.run_path(proto.__file__)
        restarted["validate_privacy_config"](freeze=True)
        self.assertIsNone(restarted["classify_privacy_fence"]("~/first"))
        self.assertTrue(restarted["classify_privacy_fence"]("~/second"))

    def test_equal_leaf_names_and_multi_root_workspaces(self) -> None:
        first, second = "~/team-a/archive", "~/team-b/archive"
        os.environ["LLM_INTERCOM_FENCES"] = json.dumps([first, second])
        a, b = proto.classify_privacy_fence(first), proto.classify_privacy_fence(second)
        self.assertTrue(a and b)
        self.assertFalse(proto.can_communicate_fence(a, b))
        combined = proto.classify_privacy_fence("~/public", [first, second, first])
        self.assertEqual(combined, proto.merge_privacy_fences(b, a))
        self.assertFalse(proto.can_communicate_fence(a, combined))
        os.environ["LLM_INTERCOM_FENCES"] = json.dumps([second])
        self.assertEqual(proto.classify_privacy_fence(second), b)

    def test_symlink_project_slug_and_case_rules(self) -> None:
        root = self.home / "private"
        root.mkdir()
        link = self.home / "shortcut"
        link.symlink_to(root, target_is_directory=True)
        os.environ["LLM_INTERCOM_FENCES"] = json.dumps([str(link)])
        label = proto.classify_privacy_fence(str(root))
        self.assertTrue(label)
        self.assertEqual(proto.classify_privacy_fence(str(link / "nested")), label)
        self.assertEqual(proto.classify_privacy_fence("~/public/../private"), label)
        for path in (link, root):
            slug = str(path).replace(os.sep, "-")
            self.assertEqual(proto.classify_privacy_fence(str(self.home / (slug + "-nested"))), label)
        if sys.platform == "darwin":
            self.assertEqual(proto.classify_privacy_fence("~/PRIVATE"), label)

    def test_ambiguous_project_slug_fails_closed(self) -> None:
        os.environ["LLM_INTERCOM_FENCES"] = '["~/one/two","~/one-two"]'
        first = proto.classify_privacy_fence("~/one/two")
        second = proto.classify_privacy_fence("~/one-two")
        self.assertTrue(first and second)
        self.assertNotEqual(first, second)
        slug = str(self.home / "one-two").replace(os.sep, "-")
        with self.assertRaises(ValueError):
            proto.classify_privacy_fence(str(self.home / slug))


if __name__ == "__main__":
    unittest.main()
