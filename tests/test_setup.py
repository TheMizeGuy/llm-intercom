import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class SetupTests(unittest.TestCase):
    def test_config_is_copyable_for_home_with_spaces(self):
        with tempfile.TemporaryDirectory(prefix="demo user's home ") as home:
            def generate(name):
                return subprocess.check_output([sys.executable, "-B", str(ROOT / "setup_harness.py"), name],
                                               env={"HOME": home}, text=True).strip()
            install = Path(home) / ".local/share/llm-intercom"
            self.assertEqual(shlex.split(generate("claude")), [
                "claude", "--plugin-dir", str(install / "plugins/claude"),
                "--plugin-dir", str(install / "plugins/claude-display")])
            self.assertEqual(shlex.split(generate("agy")), ["agy", "plugin", "install", str(install / "plugins/agy")])
            config = generate("codex")
            commands = [v.split(" = ", 1)[1] for v in config.splitlines() if v.startswith("command = ")]
            self.assertEqual(len(commands), 5)
            for event, cmd in zip(("SessionStart", "UserPromptSubmit", "PostToolUse", "Stop"), commands[1:]):
                self.assertEqual(shlex.split(json.loads(cmd)),
                                 ["python3", "-B", str(install / "hooks/codex-intercom-hook.py"), "--event", event])
            if sys.version_info >= (3, 11):
                import tomllib
                data = tomllib.loads(config)
                self.assertEqual(len(data["hooks"]), 4)
                self.assertEqual(data["mcp_servers"]["intercom"]["args"][-1],
                                 str(install / "mcp-servers/intercom/server.py"))
            self.assertEqual(list(Path(home).iterdir()), [])
