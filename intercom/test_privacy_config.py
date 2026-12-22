"""Portable configuration and privacy checks using disposable home directories."""
from __future__ import annotations

import json
import os
from pathlib import Path
import runpy
import stat
import struct
import sys
import tempfile
import unicodedata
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

    def test_folder_name_two_roots_share_belongs_to_neither_alone(self) -> None:
        os.environ["LLM_INTERCOM_FENCES"] = '["~/one/two","~/one-two"]'
        first = proto.classify_privacy_fence("~/one/two")
        second = proto.classify_privacy_fence("~/one-two")
        self.assertTrue(first and second)
        self.assertNotEqual(first, second)
        slug = str(self.home / "one-two").replace(os.sep, "-")
        shared = proto.classify_privacy_fence(str(self.home / slug))
        self.assertEqual(shared, proto.merge_privacy_fences(first, second))
        for label in (first, second, None):
            self.assertFalse(proto.can_communicate_fence(label, shared))

    def test_open_folder_beside_a_private_one_stays_open(self) -> None:
        work = self.home / "work"
        os.environ["LLM_INTERCOM_FENCES"] = json.dumps([str(work / "client"), str(work / "client-b")])
        client, other = (proto.classify_privacy_fence(str(work / name)) for name in ("client", "client-b"))

        def scratchpad(*parts: str) -> str:
            sid = "-".join(parts)
            folder = self.home / ".claude/projects" / proto._project_slug(str(work.joinpath(*parts)))
            folder.mkdir(parents=True, exist_ok=True)
            (folder / f"{sid}.jsonl").touch()
            return f"/tmp/claude-1/s/{proto._scratchpad_number(sid)}/scratchpad"

        # Nothing on disk tells client/web from client-web, so the name stays inside.
        self.assertEqual(proto.classify_privacy_fence(scratchpad("client", "web")), client)
        (work / "client-web").mkdir(parents=True)
        (work / "client-b").mkdir()
        self.assertIsNone(proto.classify_privacy_fence(scratchpad("client-web")))
        self.assertIsNone(proto.classify_privacy_fence(scratchpad("client-web", "src")))
        self.assertEqual(proto.classify_privacy_fence(scratchpad("client-b")), other)
        self.assertEqual(proto.classify_privacy_fence(scratchpad("client")), client)
        self.assertEqual(proto.classify_privacy_fence(scratchpad("client", ".claude", "worktrees", "x")), client)
        # With both on disk the name could be either one.
        (work / "client" / "web").mkdir(parents=True)
        self.assertEqual(proto.classify_privacy_fence(scratchpad("client-web")), client)

    def test_accents_and_wide_characters_in_folder_names(self) -> None:
        for name in ("Caf\u00e9", "Cafe\u0301", "\ud074\ub77c", "\U0001f512 vault", "Stra\u00dfe"):
            os.environ["LLM_INTERCOM_FENCES"] = json.dumps([f"~/{name}"])
            label = proto.classify_privacy_fence(f"~/{name}/x")
            self.assertTrue(label, name)
            forms = {name} | ({unicodedata.normalize(f, name) for f in ("NFC", "NFD")} if sys.platform == "darwin" else set())
            for form in forms:
                self.assertEqual(proto.classify_privacy_fence(f"~/{form}"), label, ascii(form))
                units = str(self.home / form).encode("utf-16-le")
                slug = "".join(chr(u) if u < 128 and chr(u).isalnum() else "-"
                               for u in struct.unpack(f"<{len(units) // 2}H", units))
                self.assertEqual(proto.classify_privacy_fence(f"~/.claude/projects/{slug}/memory"), label, slug)
            self.assertIn(proto.letters(name), proto.fenced_names())
        self.assertIn(proto.letters("Cafe\u0301"), proto.letters("The CAF\u00c9 contract"))

    def test_scratchpad_owner_is_found_in_a_custom_claude_folder(self) -> None:
        root = str(self.home / "private")
        os.environ.update(LLM_INTERCOM_FENCES=json.dumps([root]), CLAUDE_CONFIG_DIR=str(self.home / "claude-work"))
        folder = self.home / "claude-work/projects" / proto._project_slug(root)
        folder.mkdir(parents=True)
        (folder / "owner.jsonl").touch()
        pad = f"/tmp/claude-1/s/{proto._scratchpad_number('owner')}/scratchpad"
        self.assertEqual(proto.classify_privacy_fence(pad), proto.classify_privacy_fence(root))
        self.assertIn("CLAUDE_CONFIG_DIR", proto.build_clean_subprocess_env())

    def test_folder_names_that_hide_titles(self) -> None:
        (self.home / "real").mkdir()
        (self.home / "Secret-Client").symlink_to(self.home / "real", target_is_directory=True)
        os.environ["LLM_INTERCOM_FENCES"] = '["~/Secret-Client/", "~/_"]'
        self.assertEqual(proto.fenced_names(), {"secretclient", "real"})


if __name__ == "__main__":
    unittest.main()
