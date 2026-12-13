"""Black-box checks for installation under an isolated HOME."""
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1]


class InstallTests(unittest.TestCase):
    def setUp(self):
        space = tempfile.TemporaryDirectory(prefix="intercom setup ")
        self.addCleanup(space.cleanup)
        self.home = Path(space.name).resolve() / "isolated home"
        self.home.mkdir()
        self.root = self.home / ".local/share/llm-intercom"
        self.link = self.home / ".local/bin/intercom"
        self.env = {
            "HOME": str(self.home),
            "PATH": str(Path(sys.executable).parent) + os.pathsep + os.defpath,
            "PYTHONDONTWRITEBYTECODE": "1",
        }

    def invoke(self, *args, source=SOURCE, success=True):
        result = subprocess.run(
            [sys.executable, "-B", str(source / "install.py"), *args],
            cwd=self.home, env=self.env, capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0 if success else 1, result.stderr)
        return result

    def checkout(self):
        copy = self.home / "source"
        copy.mkdir()
        shutil.copyfile(SOURCE / "install.py", copy / "install.py")
        for name in runpy.run_path(str(SOURCE / "install.py"))["FILES"]:
            (copy / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(SOURCE / name, copy / name)
        return copy

    def test_install_reinstall_uninstall_and_leave_state(self):
        self.invoke("--dry-run")
        self.assertFalse((self.home / ".local").exists())
        self.invoke()
        self.invoke()
        self.assertEqual(self.link.readlink(), self.root / "intercom/cli.py")
        help_result = subprocess.run(
            [str(self.link), "--help"], env=self.env, cwd=self.home,
            capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(help_result.returncode, 0, help_result.stderr)
        self.assertIn("doctor", help_result.stdout)
        for name in (
            "LICENSE", "mcp-servers/intercom/server.py", "hooks/codex-intercom-hook.py",
            "plugins/claude/.claude-plugin/plugin.json", "plugins/claude/.mcp.json",
            "plugins/claude-display/.claude-plugin/plugin.json", "plugins/agy/mcp_config.json",
            "plugins/agy/skills/intercom/SKILL.md", "plugins/agy/scripts/statusline.py",
        ):
            self.assertEqual((self.root / name).read_bytes(), (SOURCE / name).read_bytes())
        for config in (".codex", ".claude", ".gemini"):
            self.assertFalse((self.home / config).exists())
        state = self.home / ".local/state/llm-intercom/intercom.sqlite3"
        state.parent.mkdir(parents=True, exist_ok=True)
        state.write_bytes(b"preserve")
        self.invoke("--uninstall", "--dry-run")
        self.assertTrue(self.link.is_file())
        self.invoke("--uninstall")
        self.invoke("--uninstall")
        self.assertFalse(self.root.exists())
        self.assertFalse(self.link.is_symlink())
        self.assertEqual(state.read_bytes(), b"preserve")

    def test_upgrade_excludes_local_files_and_preserves_unknown_files(self):
        src = self.checkout()
        for name in ("intercom/private.py", "intercom/test_local.py", "plugins/agy/.env",
                     "plugins/claude/hooks/__pycache__/other.pyc"):
            path = src / name
            path.parent.mkdir(exist_ok=True)
            path.write_text("local")
        self.invoke(source=src)
        self.assertFalse(any(path.name in {"private.py", "test_local.py", ".env", "__pycache__"}
                             for path in self.root.rglob("*")))
        user_file = self.root / "intercom/local.txt"
        user_file.write_text("mine")
        with (src / "intercom/cli.py").open("a") as script:
            script.write("\n# test update\n")
        self.invoke(source=src)
        self.assertEqual(self.link.read_bytes(), (src / "intercom/cli.py").read_bytes())
        self.invoke("--uninstall")
        self.assertEqual(user_file.read_text(), "mine")

    def test_conflicting_command_prevents_install(self):
        self.link.parent.mkdir(parents=True)
        self.link.write_text("unrelated")
        self.invoke(success=False)
        self.assertEqual(self.link.read_text(), "unrelated")
        self.assertFalse(self.root.exists())

    def test_modified_file_blocks_install_and_uninstall_before_any_changes(self):
        self.invoke()
        changed = self.root / "plugins/claude/hooks/register.ts"
        changed.write_text("customized")
        for args in ([], ["--uninstall"]):
            self.invoke(*args, success=False)
            self.assertEqual(changed.read_text(), "customized")
            self.assertTrue(self.link.is_file())

    def test_rejects_source_symlink_and_existing_destination_symlink(self):
        source = self.checkout()
        extra = self.home / "elsewhere"
        extra.write_text("private")
        script = source / "intercom/cli.py"
        script.unlink()
        script.symlink_to(extra)
        self.invoke(source=source, success=False)
        self.assertFalse(self.root.exists())
        self.invoke()
        self.link.unlink()
        self.link.symlink_to(extra)
        self.invoke("--uninstall", success=False)
        self.assertEqual(self.link.readlink(), extra)
        self.assertEqual(extra.read_text(), "private")

    def test_refuses_symlinked_directory(self):
        outside = self.home / "unrelated"
        outside.mkdir()
        local = self.home / ".local"
        local.mkdir()
        (local / "share").symlink_to(outside, target_is_directory=True)
        self.invoke(success=False)
        self.assertEqual(list(outside.iterdir()), [])
        self.assertFalse(self.link.is_symlink())


if __name__ == "__main__":
    unittest.main()
