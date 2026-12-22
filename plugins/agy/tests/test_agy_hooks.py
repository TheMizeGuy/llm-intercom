#!/usr/bin/env python3
"""Standalone Antigravity hook checks using an isolated broker and synthetic sessions."""
from __future__ import annotations

import importlib.util
import io
import json
import os
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from typing import Any, Dict, List, Optional, Tuple
from unittest import mock

TESTS_DIR = os.path.dirname(os.path.realpath(__file__))
PLUGIN_DIR = os.path.dirname(TESTS_DIR)
SCRIPTS_DIR = os.path.join(PLUGIN_DIR, "scripts")
INTERCOM_DIR = os.path.realpath(os.path.expanduser(
    os.environ.get("LLM_INTERCOM_HOME") or os.path.join(PLUGIN_DIR, "..", "..", "intercom")
))
BROKER_SCRIPT = os.path.join(INTERCOM_DIR, "broker.py")

if INTERCOM_DIR not in sys.path:
    sys.path.insert(0, INTERCOM_DIR)
if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)

with mock.patch.dict(os.environ, {"LLM_INTERCOM_HOME": INTERCOM_DIR}):
    import agy_intercom_common as common
import client as intercom_client
import protocol as proto

HOOK_SCRIPTS = {
    "SessionStart": os.path.join(SCRIPTS_DIR, "agy-intercom-session-start.py"),
    "PreInvocation": os.path.join(SCRIPTS_DIR, "agy-intercom-pre-invocation.py"),
    "Stop": os.path.join(SCRIPTS_DIR, "agy-intercom-stop.py"),
}
ALL_PY_SCRIPTS = [
    os.path.join(SCRIPTS_DIR, "agy_intercom_common.py"),
    os.path.join(SCRIPTS_DIR, "statusline.py"),
    HOOK_SCRIPTS["SessionStart"],
    HOOK_SCRIPTS["PreInvocation"],
    HOOK_SCRIPTS["Stop"],
]

FORBIDDEN_KEYS = {"additionalContext", "hookSpecificOutput"}


def _run_hook(
    script_path: str,
    payload: Any,
    env_overrides: Optional[Dict[str, Optional[str]]] = None,
    python_exe: str = sys.executable,
    timeout: float = 5.0,
) -> Tuple[int, str, str, float]:
    env = os.environ.copy()
    # Strip host Antigravity secrets/IDs by default so tests control them explicitly.
    for key in (
        "ANTIGRAVITY_LS_ADDRESS",
        "ANTIGRAVITY_CSRF_TOKEN",
        "ANTIGRAVITY_ROOT_CONVERSATION_ID",
        "ANTIGRAVITY_CONVERSATION_ID",
        "LLM_INTERCOM_AUTO_START",
        "LLM_INTERCOM_SESSION_TOKEN",
    ):
        env.pop(key, None)
    env["LLM_INTERCOM_HOME"] = INTERCOM_DIR
    if env_overrides:
        for k, v in env_overrides.items():
            if v is None:
                env.pop(k, None)
            else:
                env[k] = v

    stdin_str = payload if isinstance(payload, str) else json.dumps(payload)
    t0 = time.monotonic()
    proc = subprocess.run(
        [python_exe, "-B", script_path],
        input=stdin_str,
        cwd=PLUGIN_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    elapsed = time.monotonic() - t0
    return (proc.returncode, proc.stdout, proc.stderr, elapsed)


def _assert_no_forbidden_keys(obj: Any) -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in FORBIDDEN_KEYS:
                raise AssertionError(f"Forbidden Claude-style hook key emitted: {k!r}")
            _assert_no_forbidden_keys(v)
    elif isinstance(obj, list):
        for item in obj:
            _assert_no_forbidden_keys(item)


def _assert_strict_inject_steps(data: Dict[str, Any]) -> str:
    _assert_no_forbidden_keys(data)
    if set(data.keys()) != {"injectSteps"}:
        raise AssertionError(f"Expected only {{'injectSteps'}}, got {set(data.keys())!r}")
    steps = data["injectSteps"]
    if not isinstance(steps, list) or len(steps) != 1:
        raise AssertionError(f"Expected 1 injectStep, got {steps!r}")
    step = steps[0]
    if not isinstance(step, dict) or set(step.keys()) != {"systemMessage"}:
        raise AssertionError(f"Expected only {{'systemMessage'}} step, got {step!r}")
    inner = step["systemMessage"]
    if not isinstance(inner, dict) or set(inner.keys()) != {"systemMessage"}:
        raise AssertionError(f"Expected nested {{'systemMessage': str}}, got {inner!r}")
    text = inner["systemMessage"]
    if not isinstance(text, str) or not text:
        raise AssertionError(f"Expected non-empty systemMessage text, got {text!r}")
    return text


def _read_session_row(db_path: str, session_id: str) -> Optional[Dict[str, Any]]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
        ).fetchone()
        return dict(row) if row is not None else None
    finally:
        conn.close()


def _terminate_relay_pidfile(pid_path: str, expected_conv_id: str) -> Optional[int]:
    """Read test-owned relay PID file, verify ownership, and terminate by PID."""
    if not os.path.isfile(pid_path):
        return None
    try:
        with open(pid_path, "r", encoding="utf-8") as fh:
            raw = fh.read().strip().splitlines()
        pid = int(raw[0].strip()) if raw and raw[0].strip().isdigit() else 0
    except Exception:
        return None
    if pid <= 1:
        return None
    if not proto.is_pid_alive(pid):
        return pid
    try:
        ps = subprocess.run(
            ["ps", "-o", "args=", "-p", str(pid)],
            capture_output=True,
            text=True,
            timeout=2.0,
        )
        cmdline = ps.stdout or ""
    except Exception:
        cmdline = ""
    if "agy_wake_relay.py" in cmdline and expected_conv_id in cmdline:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            return pid
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and proto.is_pid_alive(pid):
            time.sleep(0.05)
    return pid


class StaticPluginTests(unittest.TestCase):
    def test_py_compile_runner_and_path_python(self) -> None:
        interpreters = [sys.executable, shutil.which("python3") or ""]
        for interp in interpreters:
            self.assertTrue(
                os.path.isfile(interp) and os.access(interp, os.X_OK),
                f"Expected executable interpreter at {interp}",
            )
        with tempfile.TemporaryDirectory(prefix="ic-pyc-", dir="/tmp") as pyc_dir:
            env = os.environ.copy()
            env["PYTHONPYCACHEPREFIX"] = pyc_dir
            for interp in interpreters:
                for script in ALL_PY_SCRIPTS:
                    proc = subprocess.run(
                        [interp, "-B", "-m", "py_compile", script],
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    self.assertEqual(
                        proc.returncode,
                        0,
                        f"py_compile failed under {interp} for {script}: {proc.stderr}",
                    )

    def test_plugin_manifest_and_hooks_json(self) -> None:
        manifest_path = os.path.join(PLUGIN_DIR, "plugin.json")
        hooks_path = os.path.join(PLUGIN_DIR, "hooks.json")
        skill_path = os.path.join(PLUGIN_DIR, "skills", "intercom", "SKILL.md")

        with open(manifest_path, "r", encoding="utf-8") as fh:
            manifest = json.load(fh)
        self.assertEqual(manifest.get("name"), "llm-intercom")
        self.assertEqual(manifest.get("displayName"), "LLM Intercom")
        self.assertEqual(manifest.get("version"), "0.2.0")
        self.assertEqual(manifest.get("skills"), "./skills")
        self.assertTrue(isinstance(manifest.get("description"), str) and manifest["description"])
        self.assertTrue(isinstance(manifest.get("author"), str) and manifest["author"])
        self.assertEqual(
            set(manifest.keys()),
            {"name", "displayName", "version", "description", "skills", "author"},
        )

        with open(hooks_path, "r", encoding="utf-8") as fh:
            hooks = json.load(fh)
        self.assertEqual(set(hooks.keys()), {"llm-intercom"})
        spec = hooks["llm-intercom"]
        self.assertEqual(set(spec.keys()), {"SessionStart", "PreInvocation", "Stop"})

        expected_specs = {
            "SessionStart": ("python3 -B ./scripts/agy-intercom-session-start.py", 8),
            "PreInvocation": ("python3 -B ./scripts/agy-intercom-pre-invocation.py", 5),
            "Stop": ("python3 -B ./scripts/agy-intercom-stop.py", 5),
        }
        for event, (cmd, timeout) in expected_specs.items():
            handlers = spec[event]
            self.assertIsInstance(handlers, list)
            self.assertEqual(len(handlers), 1)
            h = handlers[0]
            self.assertEqual(set(h.keys()), {"type", "command", "timeout"})
            self.assertEqual(h["type"], "command")
            self.assertEqual(h["command"], cmd)
            self.assertEqual(h["timeout"], timeout)
            self.assertTrue(os.access(HOOK_SCRIPTS[event], os.X_OK), f"{event} script must be 0755")

        self.assertTrue(os.path.isfile(skill_path))
        with open(skill_path, "r", encoding="utf-8") as fh:
            skill_text = fh.read()
        self.assertTrue(skill_text.startswith("---\n"))
        self.assertIn("name: intercom", skill_text)
        self.assertIn("from_session", skill_text)
        self.assertIn("notify_when_idle", skill_text)
        self.assertIn("intercom inbox --recent --brief", skill_text)
        self.assertIn("owner-only", skill_text.lower())
        self.assertNotIn("--policy", skill_text)
        self.assertNotIn("intercom approve", skill_text)
        self.assertNotIn("intercom reject", skill_text)
        self.assertNotIn('"approve"', skill_text)
        self.assertNotIn('"reject"', skill_text)
        self.assertNotIn("and Pi", skill_text)
        self.assertNotIn("`pi`", skill_text)
        self.assertNotIn("|pi", skill_text)

    def test_plugin_mcp_stdio(self) -> None:
        with open(os.path.join(PLUGIN_DIR, "mcp_config.json"), encoding="utf-8") as fh:
            config = json.load(fh)["mcpServers"]["intercom"]
        self.assertEqual(config["command"], "python3")
        self.assertEqual(config["env"], {"LLM_INTERCOM_HARNESS": "agy"})
        with tempfile.TemporaryDirectory() as home:
            env = dict(os.environ, **config["env"], HOME=home, LLM_INTERCOM_HOME=INTERCOM_DIR,
                       LLM_INTERCOM_SOCKET=os.path.join(home, "broker.sock"), LLM_INTERCOM_NO_AUTO_START="1")
            result = subprocess.run(
                [config["command"], *config["args"]], cwd=home, env=env, timeout=5,
                input=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}) + "\n",
                capture_output=True, text=True, check=True,
            )
            self.assertEqual(json.loads(result.stdout), {"jsonrpc": "2.0", "id": 1, "result": {}})

    def test_is_peer_wake_input(self) -> None:
        self.assertTrue(
            common.is_peer_wake_input(
                'Another Claude Code session sent a message:\n<cross-session-message from="x">hi</cross-session-message>'
            )
        )
        self.assertTrue(common.is_peer_wake_input('  <peer-idle-notice peer="a">idle</peer-idle-notice>'))
        self.assertTrue(common.is_peer_wake_input('<cross-session-message from="a">ping</cross-session-message>'))
        self.assertTrue(common.is_peer_wake_input("Another Codex session sent a message: ping"))
        self.assertTrue(
            common.is_peer_wake_input("Another Antigravity session sent a message while you were working: ping")
        )
        self.assertTrue(
            common.is_peer_wake_input(
                proto.format_pointer_wake_signal(count=1, priority="next")
            )
        )
        self.assertTrue(
            common.is_peer_wake_input(
                "Intercom wake: 2 pending cross-session messages (priority=now)."
            )
        )
        self.assertFalse(common.is_peer_wake_input(""))
        self.assertFalse(common.is_peer_wake_input(None))
        self.assertFalse(common.is_peer_wake_input("Fix the failing unit test"))
        self.assertFalse(common.is_peer_wake_input("Check what another session is working on"))
        # Anchored check: human prose mentioning wake tags/phrases mid-prompt must NOT be treated as a wake.
        self.assertFalse(
            common.is_peer_wake_input("Please explain how <cross-session-message> framing works in protocol.py")
        )
        self.assertFalse(
            common.is_peer_wake_input("Why did I see <peer-idle-notice> in the logs?")
        )
        self.assertFalse(
            common.is_peer_wake_input("Quote: Another Claude Code session sent a message: test")
        )
        self.assertFalse(
            common.is_peer_wake_input("Why did the log say Intercom wake: 1 pending cross-session message?")
        )

    def test_is_root_conversation(self) -> None:
        old = os.environ.get("ANTIGRAVITY_ROOT_CONVERSATION_ID")
        try:
            os.environ.pop("ANTIGRAVITY_ROOT_CONVERSATION_ID", None)
            self.assertTrue(common.is_root_conversation("conv-any"))
            os.environ["ANTIGRAVITY_ROOT_CONVERSATION_ID"] = "conv-root"
            self.assertTrue(common.is_root_conversation("conv-root"))
            self.assertFalse(common.is_root_conversation("conv-sub"))
            # The hook payload wins over an inherited variable; the parent decides only without a root.
            self.assertTrue(common.is_root_conversation(
                "conv-main", {"rootConversationId": "conv-main", "parentConversationId": "conv-forked-from"}))
            os.environ.pop("ANTIGRAVITY_ROOT_CONVERSATION_ID", None)
            self.assertFalse(common.is_root_conversation("conv-sub", {"rootConversationId": "conv-main"}))
            self.assertFalse(common.is_root_conversation("conv-sub", {"parentConversationId": "conv-main"}))
            self.assertTrue(common.is_root_conversation("conv-main", {"rootConversationId": "", "parentConversationId": None}))
        finally:
            if old is None:
                os.environ.pop("ANTIGRAVITY_ROOT_CONVERSATION_ID", None)
            else:
                os.environ["ANTIGRAVITY_ROOT_CONVERSATION_ID"] = old

    def test_state_path_fallback(self) -> None:
        p = common.state_path("conv/with:special chars", None)
        self.assertTrue(p.startswith(proto.STATE_DIR + os.sep))
        self.assertTrue(os.path.basename(p).startswith("agy-hook-"))
        self.assertTrue(p.endswith(".json"))
        self.assertNotIn("/", os.path.basename(p))


class NativePluginTests(unittest.TestCase):
    def test_agy_plugin_validate_strict(self) -> None:
        proc = subprocess.run(
            ["agy", "plugin", "validate", "--strict", "--json", PLUGIN_DIR],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(proc.returncode, 0, f"agy plugin validate failed: {proc.stdout}\n{proc.stderr}")
        report = json.loads(proc.stdout)
        self.assertEqual(report.get("name"), "llm-intercom")
        comps = report.get("components") or {}
        self.assertEqual(comps.get("hooks"), 1)
        self.assertEqual(comps.get("skills"), 1)
        bad = [
            f
            for f in (report.get("findings") or [])
            if f.get("severity") in ("error", "warning")
        ]
        self.assertEqual(bad, [], f"Unexpected validator errors/warnings: {bad}")


class LiveBrokerHookTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory(prefix="ic-agy-", dir="/tmp")
        self.sock_path = os.path.join(self.tmpdir.name, "broker.sock")
        self.db_path = os.path.join(self.tmpdir.name, "intercom.sqlite3")
        self.work_cwd = os.path.join(self.tmpdir.name, "workspace")
        os.makedirs(self.work_cwd, exist_ok=True)
        self.spawned_relays: List[Tuple[str, str]] = []

        self.private_root = os.path.join(self.tmpdir.name, "PrivateAlpha")
        self.second_root = os.path.join(self.tmpdir.name, "PrivateBeta")
        os.makedirs(self.private_root)
        test_environment = mock.patch.dict(os.environ, {
            "HOME": self.tmpdir.name,
            "LLM_INTERCOM_HOME": INTERCOM_DIR,
            "LLM_INTERCOM_SOCKET": self.sock_path,
            "LLM_INTERCOM_DB": self.db_path,
            "LLM_INTERCOM_CODEX_BIN": "none",
            "LLM_INTERCOM_FENCES": json.dumps([self.private_root, self.second_root]),
        })
        test_environment.start()
        self.addCleanup(test_environment.stop)
        for name in ("LLM_INTERCOM_SESSION_ID", "LLM_INTERCOM_SESSION_TOKEN", "ANTIGRAVITY_CONVERSATION_ID",
                     "ANTIGRAVITY_ROOT_CONVERSATION_ID", "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN"):
            os.environ.pop(name, None)
        self.fence = proto.classify_privacy_fence(self.private_root)
        self.assertIsNotNone(self.fence)
        env = os.environ.copy()

        self.broker_proc = subprocess.Popen(
            [sys.executable, "-B", BROKER_SCRIPT],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + 6.0
        healthy = False
        while time.monotonic() < deadline:
            if self.broker_proc.poll() is not None:
                err = self.broker_proc.stderr.read().decode("utf-8", "replace") if self.broker_proc.stderr else ""
                raise RuntimeError(f"Test broker exited early ({self.broker_proc.returncode}): {err}")
            if intercom_client.probe_broker(self.sock_path, timeout=0.3) is not None:
                healthy = True
                break
            time.sleep(0.05)
        if not healthy:
            self.broker_proc.terminate()
            raise RuntimeError("Timed out waiting for isolated test broker")

        self.cli = intercom_client.IntercomClient(
            socket_path=self.sock_path, timeout=3.0, auto_start=False
        )

    def tearDown(self) -> None:
        for pid_path, conv_id in self.spawned_relays:
            _terminate_relay_pidfile(pid_path, conv_id)
        if self.broker_proc.poll() is None:
            self.broker_proc.terminate()
            try:
                self.broker_proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                self.broker_proc.kill()
                self.broker_proc.wait(timeout=2.0)
        for fh in (self.broker_proc.stdout, self.broker_proc.stderr):
            if fh is not None:
                try:
                    fh.close()
                except Exception:
                    pass
        self.tmpdir.cleanup()

    def _base_env(self, extra: Optional[Dict[str, Optional[str]]] = None) -> Dict[str, Optional[str]]:
        env: Dict[str, Optional[str]] = {
            "LLM_INTERCOM_SOCKET": self.sock_path,
            "LLM_INTERCOM_DB": self.db_path,
        }
        if extra:
            env.update(extra)
        return env

    def test_session_start_registers_and_spawns_relay_without_pipe_hang(self) -> None:
        conv_id = "agy-root-conv-001"
        art_dir = os.path.join(self.tmpdir.name, "art-root")
        secret_csrf = "fixture-session-start"
        pid_path = os.path.join(self.tmpdir.name, "relays", f"agy-{conv_id}.pid")
        self.spawned_relays.append((pid_path, conv_id))

        rc, out, err, elapsed = _run_hook(
            HOOK_SCRIPTS["SessionStart"],
            {
                "conversationId": conv_id,
                "cwd": self.work_cwd,
                "workspacePaths": [self.work_cwd],
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(
                {
                    "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19999",
                    "ANTIGRAVITY_CSRF_TOKEN": secret_csrf,
                    "ANTIGRAVITY_ROOT_CONVERSATION_ID": conv_id,
                }
            ),
        )
        self.assertEqual(rc, 0, f"stderr={err}")
        self.assertLess(elapsed, 1.0, f"SessionStart hung stdout pipe ({elapsed:.3f}s)")
        self.assertNotIn(secret_csrf, out)
        self.assertNotIn(secret_csrf, err)

        data = json.loads(out)
        msg = _assert_strict_inject_steps(data)
        expected_ref = proto.session_ref(conv_id)
        self.assertEqual(
            msg,
            f"[intercom] session={conv_id} ref={expected_ref} harness=agy tier=push "
            f'(pass from_session="{conv_id}" to intercom MCP tools)',
        )

        # Wait briefly for detached relay to lock pid file and subscribe.
        deadline = time.monotonic() + 3.0
        relay_subscribed = False
        while time.monotonic() < deadline:
            row = _read_session_row(self.db_path, conv_id)
            if os.path.isfile(pid_path) and row and int(row.get("connected") or 0) == 1:
                relay_subscribed = True
                break
            time.sleep(0.05)
        self.assertTrue(os.path.isfile(pid_path), "agy_wake_relay.py did not create pid file")
        self.assertTrue(relay_subscribed, "agy_wake_relay.py did not subscribe to test broker")

        row = _read_session_row(self.db_path, conv_id)
        self.assertIsNotNone(row)
        assert row is not None
        self.assertEqual(row["harness"], "agy")
        self.assertEqual(row["delivery_tier"], "push")
        self.assertEqual(row["model"], "test-model")

        # Verify state file permissions (0600) and strict zero-secret persistence.
        state_file = os.path.join(art_dir, "scratch", ".intercom_hook_state.json")
        self.assertTrue(os.path.isfile(state_file))
        mode = stat.S_IMODE(os.stat(state_file).st_mode)
        self.assertEqual(mode, 0o600)
        with open(state_file, "r", encoding="utf-8") as fh:
            state_raw = fh.read()
        self.assertNotIn(secret_csrf, state_raw)
        self.assertNotIn("127.0.0.1:19999", state_raw)
        state_obj = json.loads(state_raw)
        self.assertTrue(state_obj["relay_spawned"])

        # Confirm CSRF token never landed in SQLite DB.
        with open(self.db_path, "rb") as fh:
            db_bytes = fh.read()
        self.assertNotIn(secret_csrf.encode("utf-8"), db_bytes)

        # Re-running SessionStart while the relay holds the session stays idempotent and emits the banner.
        rc_dup, out_dup, err_dup, elapsed_dup = _run_hook(
            HOOK_SCRIPTS["SessionStart"],
            {
                "conversationId": conv_id,
                "cwd": self.work_cwd,
                "workspacePaths": [self.work_cwd],
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(
                {
                    "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19999",
                    "ANTIGRAVITY_CSRF_TOKEN": secret_csrf,
                    "ANTIGRAVITY_ROOT_CONVERSATION_ID": conv_id,
                }
            ),
        )
        self.assertEqual(rc_dup, 0, f"stderr={err_dup}")
        self.assertLess(elapsed_dup, 1.0)
        self.assertEqual(_assert_strict_inject_steps(json.loads(out_dup)), msg)

        # Subagent (non-root) must be skipped completely on SessionStart, PreInvocation, and Stop:
        # emit {}, do NOT register in SQLite, do NOT spawn a relay, do NOT claim inbox.
        sub_conv = "agy-sub-conv-002"
        sub_art = os.path.join(self.tmpdir.name, "art-sub")
        sub_pid_path = os.path.join(self.tmpdir.name, "relays", f"agy-{sub_conv}.pid")
        sub_env = self._base_env(
            {
                "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19999",
                "ANTIGRAVITY_CSRF_TOKEN": secret_csrf,
            }
        )
        sub_ids = {"conversationId": sub_conv, "rootConversationId": conv_id, "parentConversationId": conv_id}
        rc2, out2, err2, elapsed2 = _run_hook(
            HOOK_SCRIPTS["SessionStart"],
            {
                **sub_ids,
                "cwd": self.work_cwd,
                "workspacePaths": [self.work_cwd],
                "modelName": "test-model",
                "artifactDirectoryPath": sub_art,
            },
            env_overrides=sub_env,
        )
        self.assertEqual(rc2, 0, f"stderr={err2}")
        self.assertLess(elapsed2, 1.0)
        self.assertEqual(json.loads(out2), {})
        time.sleep(0.15)
        self.assertFalse(os.path.exists(sub_pid_path))
        self.assertIsNone(_read_session_row(self.db_path, sub_conv))

        rc2_pre, out2_pre, err2_pre, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                **sub_ids,
                "invocationNum": 0,
                "lastUserInput": "subagent work",
                "cwd": self.work_cwd,
                "artifactDirectoryPath": sub_art,
            },
            env_overrides=sub_env,
        )
        self.assertEqual(rc2_pre, 0, f"stderr={err2_pre}")
        self.assertEqual(json.loads(out2_pre), {})
        self.assertIsNone(_read_session_row(self.db_path, sub_conv))

        rc2_stop, out2_stop, err2_stop, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                **sub_ids,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": False,
                "artifactDirectoryPath": sub_art,
            },
            env_overrides=sub_env,
        )
        self.assertEqual(rc2_stop, 0, f"stderr={err2_stop}")
        self.assertEqual(json.loads(out2_stop), {})
        self.assertIsNone(_read_session_row(self.db_path, sub_conv))

    def _run_under_agy(self, argv: List[str], calls: List[Tuple[str, Dict[str, Any]]], home: str) -> List[Any]:
        """Run hooks in order as children of one process with this argv, and return what each printed."""
        driver = os.path.join(self.tmpdir.name, "agy_driver.py")
        with open(driver, "w", encoding="utf-8") as fh:
            fh.write(
                "import json, subprocess, sys\n"
                "for script, payload in json.load(sys.stdin):\n"
                "    r = subprocess.run([sys.executable, '-B', script], input=json.dumps(payload),\n"
                "                       capture_output=True, text=True, timeout=8)\n"
                "    print(r.stdout.strip() or '{}', flush=True)\n"
            )
        env = {k: v for k, v in os.environ.items() if not k.startswith("ANTIGRAVITY_")}
        env.update({k: v for k, v in self._base_env().items() if v is not None})
        env.update({"HOME": home, "LLM_INTERCOM_HOME": INTERCOM_DIR})
        proc = subprocess.run(
            [sys.executable, "-B", driver, *argv], input=json.dumps([[HOOK_SCRIPTS[e], p] for e, p in calls]),
            env=env, capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return [json.loads(line) for line in proc.stdout.splitlines()]

    def test_one_shot_run_is_registered_hidden_and_keeps_its_answer(self) -> None:
        home = os.path.join(self.tmpdir.name, "home")
        os.makedirs(os.path.join(home, ".gemini", "antigravity-cli", "daemon"))
        self.cli.register(session_id="peer", harness="claude", cwd=self.work_cwd)

        def listed() -> List[str]:
            return [p["session_id"] for p in self.cli.list_peers(session_id="peer")["peers"]]

        def base(conv_id: str) -> Dict[str, Any]:
            return {"conversationId": conv_id, "rootConversationId": conv_id, "cwd": self.work_cwd,
                    "artifactDirectoryPath": os.path.join(self.tmpdir.name, "art-" + conv_id)}

        stop = {"terminationReason": "NO_TOOL_CALL", "continuationActive": False}
        first_calls = {"SessionStart": {}, "PreInvocation": {"invocationNum": 0, "lastUserInput": "review"}}
        for flag, (event, extra) in zip(("--print=review", "-p"), first_calls.items()):
            with self.subTest(flag=flag, event=event):
                conv_id = "one-shot-" + event
                self._run_under_agy([flag, "review"], [(event, {**base(conv_id), **extra})], home)
                self.assertIsNotNone(_read_session_row(self.db_path, conv_id), "the owner gate needs the row")
                self.assertNotIn(conv_id, listed())
                self.cli.send("peer", conv_id, "PEERNOTE")
                self.assertEqual(
                    self._run_under_agy([flag, "review"], [("Stop", {**base(conv_id), **stop})], home), [{}])
                self.assertEqual(self.cli.peek_inbox(conv_id)["unread_count"], 1)

        self._run_under_agy(["--prompt-interactive", "hi"], [("SessionStart", base("interactive"))], home)
        self.assertIn("interactive", listed())
        self.cli.send("peer", "interactive", "PEERNOTE")
        out = self._run_under_agy([], [("Stop", {**base("interactive"), **stop})], home)
        self.assertIn("PEERNOTE", out[0]["reason"])

        # The same conversation resumed interactively is listed again.
        self._run_under_agy(["-p", "x"], [("SessionStart", base("resumed"))], home)
        self.assertNotIn("resumed", listed())
        self._run_under_agy([], [("SessionStart", base("resumed"))], home)
        self.assertIn("resumed", listed())

    def test_subagent_in_a_private_folder_makes_its_main_session_private(self) -> None:
        self.cli.register(session_id="main", harness="agy", cwd=self.work_cwd, status="busy")
        base = {"conversationId": "sub", "rootConversationId": "main", "workspacePaths": [self.private_root]}
        out = self._run_under_agy([], [("PreInvocation", {**base, "invocationNum": 0, "lastUserInput": "x"})], proto.HOME)
        self.assertEqual(out, [{}])
        self.assertIsNone(_read_session_row(self.db_path, "sub"))
        self.assertEqual(_read_session_row(self.db_path, "main")["privacy_fence"], self.fence)
        self.cli.register(session_id="both", harness="agy", cwd=self.work_cwd, status="busy")
        base.update(rootConversationId="both", workspacePaths=[self.private_root, self.second_root])
        self._run_under_agy([], [("PreInvocation", {**base, "invocationNum": 0, "lastUserInput": "x"})], proto.HOME)
        both = proto.classify_privacy_fence(self.private_root, [self.second_root])
        self.assertEqual(_read_session_row(self.db_path, "both")["privacy_fence"], both)

    def test_long_turn_stays_listed_and_a_reopened_conversation_moves_to_its_new_process(self) -> None:
        payload = {"conversationId": "main", "rootConversationId": "main", "cwd": self.work_cwd}
        first = {**payload, "invocationNum": 0, "lastUserInput": "x"}
        self.cli.register(session_id="main", harness="agy", cwd=self.work_cwd, status="idle")
        before = _read_session_row(self.db_path, "main")["pid"]
        self._run_under_agy([], [("PreInvocation", first)], self.tmpdir.name)
        self.assertNotEqual(_read_session_row(self.db_path, "main")["pid"], before)
        self.cli.presence("main", status="idle")
        self._run_under_agy([], [("PreInvocation", {**payload, "invocationNum": 7})], self.tmpdir.name)
        self.assertEqual(_read_session_row(self.db_path, "main")["status"], "busy")

    def test_is_headless_needs_both_signals(self) -> None:
        home = os.path.join(self.tmpdir.name, "home")
        daemon = os.path.join(home, ".gemini", "antigravity-cli", "daemon")
        os.makedirs(daemon)
        proc = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()", "--print=x"],
                                stdin=subprocess.PIPE)
        try:
            with mock.patch.object(proto, "HOME", home):
                self.assertTrue(common.is_headless(proc.pid))
                self.assertFalse(common.is_headless(os.getpid()))
                with open(os.path.join(daemon, "cli_1.json"), "w", encoding="utf-8") as fh:
                    json.dump({"pid": proc.pid + 1}, fh)
                self.assertTrue(common.is_headless(proc.pid))
                with open(os.path.join(daemon, "cli_2.json"), "w", encoding="utf-8") as fh:
                    json.dump({"pid": proc.pid}, fh)
                self.assertFalse(common.is_headless(proc.pid))
        finally:
            proc.communicate(timeout=5)

    def test_fenced_session_start_includes_token_in_banner_only_never_on_disk(self) -> None:
        conv_id = "agy-fenced-conv-001"
        art_dir = os.path.join(self.tmpdir.name, "art-fenced")
        fenced_cwd = self.private_root

        rc, out, err, _ = _run_hook(
            HOOK_SCRIPTS["SessionStart"],
            {
                "conversationId": conv_id,
                "cwd": fenced_cwd,
                "workspacePaths": [fenced_cwd],
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env({"ANTIGRAVITY_ROOT_CONVERSATION_ID": conv_id}),
        )
        self.assertEqual(rc, 0, f"stderr={err}")
        msg = _assert_strict_inject_steps(json.loads(out))
        row = _read_session_row(self.db_path, conv_id)
        self.assertIsNotNone(row)
        assert row is not None
        self.assertEqual(row["privacy_fence"], self.fence)
        tok = row["session_token"]
        self.assertTrue(isinstance(tok, str) and len(tok) >= 16)
        self.assertIn(f"fence={self.fence} token={tok}", msg)

        # session_token must NEVER be persisted into the hook state file on disk.
        state_file = os.path.join(art_dir, "scratch", ".intercom_hook_state.json")
        self.assertTrue(os.path.isfile(state_file))
        with open(state_file, "r", encoding="utf-8") as fh:
            state_raw = fh.read()
        self.assertNotIn(tok, state_raw)
        self.assertNotIn("session_token", state_raw)

        # Verify SessionStart passes LLM_INTERCOM_SESSION_TOKEN privately via child env
        # (NEVER in argv, NEVER on disk) when spawning agy_wake_relay.py for a fenced session.
        conv_env_id = "agy-fenced-env-002"
        art_env_dir = os.path.join(self.tmpdir.name, "art-fenced-env")
        spec = importlib.util.spec_from_file_location(
            "agy_session_start_mod", HOOK_SCRIPTS["SessionStart"]
        )
        assert spec is not None and spec.loader is not None
        ss_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(ss_mod)

        captured_popen: Dict[str, Any] = {}

        def _fake_popen(cmd: List[str], **kwargs: Any) -> Any:
            captured_popen["cmd"] = list(cmd)
            captured_popen["env"] = dict(kwargs.get("env") or {})
            return mock.MagicMock()

        stdin_payload = json.dumps(
            {
                "conversationId": conv_env_id,
                "cwd": fenced_cwd,
                "workspacePaths": [fenced_cwd],
                "modelName": "test-model",
                "artifactDirectoryPath": art_env_dir,
            }
        )
        stdout_buf = io.StringIO()
        patch_env = {
            "LLM_INTERCOM_SOCKET": self.sock_path,
            "LLM_INTERCOM_DB": self.db_path,
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19998",
            "ANTIGRAVITY_CSRF_TOKEN": "fixture-relay",
            "ANTIGRAVITY_ROOT_CONVERSATION_ID": conv_env_id,
            "UNRELATED_HOOK_ENV": "test-only",
        }
        with mock.patch.dict(os.environ, patch_env, clear=False), \
            mock.patch.object(sys, "stdin", io.StringIO(stdin_payload)), \
            mock.patch.object(sys, "stdout", stdout_buf), \
            mock.patch.object(subprocess, "Popen", side_effect=_fake_popen):
            rc_env = ss_mod.main()

        self.assertEqual(rc_env, 0)
        row_env = _read_session_row(self.db_path, conv_env_id)
        self.assertIsNotNone(row_env)
        assert row_env is not None
        tok_env = row_env["session_token"]
        self.assertTrue(isinstance(tok_env, str) and len(tok_env) >= 16)
        self.assertIn("cmd", captured_popen)
        self.assertNotIn("UNRELATED_HOOK_ENV", captured_popen["env"])
        self.assertIn("ANTIGRAVITY_LS_ADDRESS", captured_popen["env"])
        self.assertIn("ANTIGRAVITY_CSRF_TOKEN", captured_popen["env"])
        self.assertEqual(captured_popen["env"].get("LLM_INTERCOM_SESSION_TOKEN"), tok_env)
        self.assertFalse(
            any(tok_env in str(arg) for arg in captured_popen["cmd"]),
            f"session_token leaked into relay argv: {captured_popen['cmd']}",
        )
        state_env_file = os.path.join(art_env_dir, "scratch", ".intercom_hook_state.json")
        with open(state_env_file, "r", encoding="utf-8") as fh:
            state_env_raw = fh.read()
        self.assertNotIn(tok_env, state_env_raw)
        self.assertNotIn("session_token", state_env_raw)

        # Also verify live spawned relay for a fenced session does not leak session_token in ps argv
        conv_live_id = "agy-fenced-live-003"
        art_live_dir = os.path.join(self.tmpdir.name, "art-fenced-live")
        live_pid_path = os.path.join(self.tmpdir.name, "relays", f"agy-{conv_live_id}.pid")
        self.spawned_relays.append((live_pid_path, conv_live_id))
        rc_live, out_live, err_live, _ = _run_hook(
            HOOK_SCRIPTS["SessionStart"],
            {
                "conversationId": conv_live_id,
                "cwd": fenced_cwd,
                "workspacePaths": [fenced_cwd],
                "modelName": "test-model",
                "artifactDirectoryPath": art_live_dir,
            },
            env_overrides=self._base_env(
                {
                    "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19997",
                    "ANTIGRAVITY_CSRF_TOKEN": "fixture-fenced-relay",
                    "ANTIGRAVITY_ROOT_CONVERSATION_ID": conv_live_id,
                }
            ),
        )
        self.assertEqual(rc_live, 0, f"stderr={err_live}")
        row_live = _read_session_row(self.db_path, conv_live_id)
        assert row_live is not None
        tok_live = row_live["session_token"]
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and not os.path.isfile(live_pid_path):
            time.sleep(0.05)
        self.assertTrue(os.path.isfile(live_pid_path))
        with open(live_pid_path, "r", encoding="utf-8") as fh:
            relay_pid = int(fh.read().strip().splitlines()[0])
        ps_out = subprocess.run(
            ["ps", "-o", "args=", "-p", str(relay_pid)],
            capture_output=True,
            text=True,
            timeout=2.0,
        ).stdout
        self.assertNotIn(tok_live, ps_out)
        self.assertNotIn("fixture-fenced-relay", ps_out)

    def test_pre_invocation_priorities_human_turn_and_no_double_delivery(self) -> None:
        conv_id = "agy-pre-conv-001"
        art_dir = os.path.join(self.tmpdir.name, "art-pre")
        peer_id = "claude-peer-001"

        self.cli.register(
            session_id=peer_id,
            harness="claude",
            cwd=self.work_cwd,
            name="claude-peer",
            status="busy",
            delivery_tier="hook",
            session_pid=os.getpid(),
        )
        # Do NOT pre-register conv_id: verify PreInvocation silently registers on invocationNum == 0.
        rc0, out0, err0, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "Run the focused unit tests",
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc0, 0, f"stderr={err0}")
        self.assertEqual(json.loads(out0), {})

        row = _read_session_row(self.db_path, conv_id)
        self.assertIsNotNone(row)
        assert row is not None
        self.assertEqual(row["status"], "busy")
        self.assertEqual(row["model"], "test-model")
        self.assertEqual(int(row["human_turn_seq"]), 1)
        self.assertEqual(int(row["peer_turns_since_human"]), 0)

        # Queue later, next, and now messages from peer.
        self.cli.send(peer_id, conv_id, "low-priority-later-msg", priority="later")
        self.cli.send(peer_id, conv_id, "normal-priority-next-msg", priority="next")
        self.cli.send(peer_id, conv_id, "urgent-priority-now-msg", priority="now")

        # Mid-turn (invocationNum == 1): claims now + next only; leaves later queued.
        rc1, out1, err1, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 1,
                "lastUserInput": "Run the focused unit tests",
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc1, 0, f"stderr={err1}")
        injected_mid = _assert_strict_inject_steps(json.loads(out1))
        self.assertIn("urgent-priority-now-msg", injected_mid)
        self.assertIn("normal-priority-next-msg", injected_mid)
        self.assertLess(
            injected_mid.index("urgent-priority-now-msg"),
            injected_mid.index("normal-priority-next-msg"),
        )
        self.assertNotIn("low-priority-later-msg", injected_mid)

        # Mid-turn follow-up (invocationNum == 2): no double delivery, later still untouched.
        rc2, out2, err2, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 2,
                "lastUserInput": "Run the focused unit tests",
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc2, 0, f"stderr={err2}")
        self.assertEqual(json.loads(out2), {})

        peek = self.cli.peek_inbox(conv_id)
        self.assertEqual(len(peek["messages"]), 1)
        self.assertEqual(peek["messages"][0]["text"], "low-priority-later-msg")

        # Peer-wake input at invocationNum == 0: drains later, MUST NOT call human_turn!
        row_before_wake = _read_session_row(self.db_path, conv_id)
        assert row_before_wake is not None
        self.assertGreaterEqual(int(row_before_wake["peer_turns_since_human"]), 1)
        seq_before_wake = int(row_before_wake["human_turn_seq"])

        wake_text = (
            "Another Claude Code session sent a message:\n"
            '<cross-session-message from="claude-peer" priority="next" untrusted="true">\n'
            "Wake up peer!\n"
            "</cross-session-message>"
        )
        rc3, out3, err3, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": wake_text,
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc3, 0, f"stderr={err3}")
        injected_turn0 = _assert_strict_inject_steps(json.loads(out3))
        self.assertIn("low-priority-later-msg", injected_turn0)

        row_after_wake = _read_session_row(self.db_path, conv_id)
        assert row_after_wake is not None
        self.assertEqual(int(row_after_wake["human_turn_seq"]), seq_before_wake)
        self.assertGreater(int(row_after_wake["peer_turns_since_human"]), 0)

        # Pointer-wake input ("Intercom wake: ...") at invocationNum == 0 must NOT reset human_turn
        # and MUST claim pending messages over UDS cleanly.
        self.cli.send(peer_id, conv_id, "pointer-wake-claimed-body", priority="next")
        rc_pw, out_pw, err_pw, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": proto.format_pointer_wake_signal(count=1, priority="next"),
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc_pw, 0, f"stderr={err_pw}")
        self.assertIn("pointer-wake-claimed-body", _assert_strict_inject_steps(json.loads(out_pw)))
        row_after_pw = _read_session_row(self.db_path, conv_id)
        assert row_after_pw is not None
        self.assertEqual(int(row_after_pw["human_turn_seq"]), seq_before_wake)
        self.assertGreater(int(row_after_pw["peer_turns_since_human"]), 0)

        # Peer idle notice at invocationNum == 0 must also NOT reset human_turn.
        rc4, out4, err4, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": '<peer-idle-notice peer="claude-peer">Peer is now idle.</peer-idle-notice>',
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc4, 0, f"stderr={err4}")
        self.assertEqual(json.loads(out4), {})
        row_after_idle_notice = _read_session_row(self.db_path, conv_id)
        assert row_after_idle_notice is not None
        self.assertEqual(int(row_after_idle_notice["human_turn_seq"]), seq_before_wake)
        self.assertGreater(int(row_after_idle_notice["peer_turns_since_human"]), 0)

        # Genuine human prompt quoting <cross-session-message> mid-sentence MUST still reset human_turn.
        rc5, out5, err5, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "Thanks, now explain how <cross-session-message> framing works.",
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc5, 0, f"stderr={err5}")
        self.assertEqual(json.loads(out5), {})
        row_after_human = _read_session_row(self.db_path, conv_id)
        assert row_after_human is not None
        self.assertEqual(int(row_after_human["human_turn_seq"]), seq_before_wake + 1)
        self.assertEqual(int(row_after_human["peer_turns_since_human"]), 0)

        # Repeating the exact same lastUserInput at invocationNum == 0 must NOT double-count human_turn.
        rc6, out6, err6, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "Thanks, now explain how <cross-session-message> framing works.",
                "cwd": self.work_cwd,
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc6, 0, f"stderr={err6}")
        self.assertEqual(json.loads(out6), {})
        row_repeat = _read_session_row(self.db_path, conv_id)
        assert row_repeat is not None
        self.assertEqual(int(row_repeat["human_turn_seq"]), seq_before_wake + 1)

    def test_transient_hook_errors_preserve_human_reset_and_end_busy_state(self) -> None:
        sid = "agy-retry"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        payload = {
            "conversationId": sid, "invocationNum": 0, "lastUserInput": "Resume",
            "terminationReason": "NO_TOOL_CALL", "cwd": self.work_cwd,
            "artifactDirectoryPath": os.path.join(self.tmpdir.name, "art-retry"),
        }

        def fail_call(event, method, error):
            spec = importlib.util.spec_from_file_location(event, HOOK_SCRIPTS[event])
            assert spec is not None and spec.loader is not None
            hook = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(hook)
            with mock.patch.dict(os.environ, self._base_env()), \
                 mock.patch.object(sys, "stdin", io.StringIO(json.dumps(payload))), \
                 mock.patch.object(sys, "stdout", io.StringIO()) as output, \
                 mock.patch.object(intercom_client.IntercomClient, method, side_effect=error) as rpc:
                self.assertEqual(hook.main(), 0)
                rpc.assert_called_once()
                self.assertEqual(json.loads(output.getvalue()), {})

        fail_call("PreInvocation", "human_turn", intercom_client.IntercomClientError("E_RATE_LIMITED", "busy"))
        self.assertEqual(_read_session_row(self.db_path, sid)["human_turn_seq"], 0)
        rc, out, err, _ = _run_hook(HOOK_SCRIPTS["PreInvocation"], payload, self._base_env())
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out), {})
        row = _read_session_row(self.db_path, sid)
        self.assertEqual(row["human_turn_seq"], 1)
        self.assertEqual(row["status"], "busy")
        fail_call("Stop", "claim_inbox", intercom_client.BrokerUnavailableError("timeout"))
        self.assertEqual(_read_session_row(self.db_path, sid)["status"], "idle")

    def test_wake_and_stop_skip_silent_mail_until_regular_invocation(self) -> None:
        sid = "agy-quiet"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        self.cli.register(session_id="peer", harness="claude", cwd=self.work_cwd)
        for i in range(10):
            self.cli.send("peer", sid, f"quiet-{i}", priority="now", no_wake=True)
        self.cli.send("peer", sid, "wake-me", priority="later")
        payload = {
            "conversationId": sid, "invocationNum": 0, "cwd": self.work_cwd,
            "artifactDirectoryPath": os.path.join(self.tmpdir.name, "art-quiet"),
            "lastUserInput": proto.format_pointer_wake_signal(priority="later"),
        }
        rc, out, err, _ = _run_hook(HOOK_SCRIPTS["PreInvocation"], payload, self._base_env())
        self.assertEqual(rc, 0, err)
        self.assertIn("wake-me", _assert_strict_inject_steps(json.loads(out)))
        self.assertNotIn("quiet-", out)
        payload["terminationReason"] = "NO_TOOL_CALL"
        rc, out, err, _ = _run_hook(HOOK_SCRIPTS["Stop"], payload, self._base_env())
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out), {})
        self.assertEqual(_read_session_row(self.db_path, sid)["status"], "idle")
        self.assertEqual(self.cli.peek_inbox(sid)["unread_count"], 10)
        payload["lastUserInput"] = "Check pending messages"
        rc, out, err, _ = _run_hook(HOOK_SCRIPTS["PreInvocation"], payload, self._base_env())
        self.assertEqual(rc, 0, err)
        self.assertIn("quiet-9", _assert_strict_inject_steps(json.loads(out)))
        self.assertEqual(self.cli.peek_inbox(sid)["unread_count"], 0)

    def test_stop_idle_continue_guards_and_cap(self) -> None:
        conv_id = "agy-stop-conv-001"
        art_dir = os.path.join(self.tmpdir.name, "art-stop")
        peer_id = "codex-peer-001"

        self.cli.register(
            session_id=peer_id,
            harness="codex",
            cwd=self.work_cwd,
            name="codex-peer",
            status="busy",
            delivery_tier="hook",
            session_pid=os.getpid(),
        )
        self.cli.register(
            session_id=conv_id,
            harness="agy",
            cwd=self.work_cwd,
            status="busy",
            delivery_tier="hook",
            session_pid=os.getpid(),
        )

        # 1. Empty inbox on NO_TOOL_CALL -> sets idle, returns {}.
        rc0, out0, err0, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                "conversationId": conv_id,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": False,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc0, 0, f"stderr={err0}")
        self.assertEqual(json.loads(out0), {})
        row0 = _read_session_row(self.db_path, conv_id)
        assert row0 is not None
        self.assertEqual(row0["status"], "idle")

        # 2. Message arrived during synthesis -> emits strict continue AND stays busy (no premature idle!).
        self.cli.presence(conv_id, status="busy")
        self.cli.send(peer_id, conv_id, "late-synthesis-msg-1", priority="later")
        rc1, out1, err1, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                "conversationId": conv_id,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": False,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc1, 0, f"stderr={err1}")
        resp1 = json.loads(out1)
        _assert_no_forbidden_keys(resp1)
        self.assertEqual(set(resp1.keys()), {"decision", "reason"})
        self.assertEqual(resp1["decision"], "continue")
        self.assertIn("late-synthesis-msg-1", resp1["reason"])
        row1 = _read_session_row(self.db_path, conv_id)
        assert row1 is not None
        self.assertEqual(row1["status"], "busy")

        # 3. continuationActive=True -> transitions to idle, returns {}, leaves new message unclaimed.
        self.cli.send(peer_id, conv_id, "during-continuation-msg-2", priority="next")
        rc2, out2, err2, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                "conversationId": conv_id,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": True,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc2, 0, f"stderr={err2}")
        self.assertEqual(json.loads(out2), {})
        row2 = _read_session_row(self.db_path, conv_id)
        assert row2 is not None
        self.assertEqual(row2["status"], "idle")
        self.assertEqual(len(self.cli.peek_inbox(conv_id)["messages"]), 1)

        # 4. terminationReason != NO_TOOL_CALL -> sets idle, returns {}, leaves message unclaimed.
        self.cli.presence(conv_id, status="busy")
        rc3, out3, err3, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                "conversationId": conv_id,
                "terminationReason": "USER_CANCELED",
                "continuationActive": False,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc3, 0, f"stderr={err3}")
        self.assertEqual(json.loads(out3), {})
        row3 = _read_session_row(self.db_path, conv_id)
        assert row3 is not None
        self.assertEqual(row3["status"], "idle")
        self.assertEqual(len(self.cli.peek_inbox(conv_id)["messages"]), 1)

        # 5. Second continuation allowed (count 1 -> 2, stays busy), third blocked by cap (< 2, goes idle).
        self.cli.presence(conv_id, status="busy")
        rc4, out4, err4, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                "conversationId": conv_id,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": False,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc4, 0, f"stderr={err4}")
        resp4 = json.loads(out4)
        self.assertEqual(resp4.get("decision"), "continue")
        self.assertIn("during-continuation-msg-2", resp4.get("reason", ""))
        row4 = _read_session_row(self.db_path, conv_id)
        assert row4 is not None
        self.assertEqual(row4["status"], "busy")

        self.cli.send(peer_id, conv_id, "capped-msg-3", priority="next")
        rc5, out5, err5, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                "conversationId": conv_id,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": False,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc5, 0, f"stderr={err5}")
        self.assertEqual(json.loads(out5), {})
        row5 = _read_session_row(self.db_path, conv_id)
        assert row5 is not None
        self.assertEqual(row5["status"], "idle")
        self.assertEqual(len(self.cli.peek_inbox(conv_id)["messages"]), 1)

        # 6. PreInvocation(invocationNum=0) resets stop_continuations -> Stop can continue again.
        rc6, out6, err6, _ = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "New human turn resets stop counter",
                "cwd": self.work_cwd,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc6, 0, f"stderr={err6}")
        self.assertIn("capped-msg-3", _assert_strict_inject_steps(json.loads(out6)))

        self.cli.send(peer_id, conv_id, "post-reset-msg-4", priority="next")
        rc7, out7, err7, _ = _run_hook(
            HOOK_SCRIPTS["Stop"],
            {
                "conversationId": conv_id,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": False,
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(),
        )
        self.assertEqual(rc7, 0, f"stderr={err7}")
        resp7 = json.loads(out7)
        self.assertEqual(resp7.get("decision"), "continue")
        self.assertIn("post-reset-msg-4", resp7.get("reason", ""))

    def test_agy_wake_relay_pointer_wake_cooldown_and_replaced(self) -> None:
        import agy_wake_relay  # type: ignore

        conv_id = "agy-relay-unit-001"
        peer_id = "claude-relay-sender"
        self.cli.register(
            session_id=peer_id,
            harness="claude",
            cwd=self.work_cwd,
            name="claude-sender",
            status="busy",
            delivery_tier="hook",
            session_pid=os.getpid(),
        )
        self.cli.register(
            session_id=conv_id,
            harness="agy",
            cwd=self.work_cwd,
            name="agy-target",
            status="idle",
            delivery_tier="push",
            session_pid=os.getpid(),
        )

        secret_body = "CONFIDENTIAL_BODY_MUST_NEVER_APPEAR_IN_ARGV"
        sent1 = self.cli.send(peer_id, conv_id, secret_body, priority="now")
        sent2 = self.cli.send(peer_id, conv_id, "second-burst-body", priority="later")

        relay = agy_wake_relay.AgyWakeRelay(
            session_id=conv_id,
            cwd=self.work_cwd,
            parent_pid=os.getpid(),
            socket_path=self.sock_path,
            ls_address="127.0.0.1:19996",
            csrf_token="fixture-unit",
        )
        wakes: List[Tuple[str, str]] = []

        def _fake_agentapi(title: str, body: str) -> Tuple[int, str]:
            wakes.append((title, body))
            return (0, "")

        with mock.patch.object(relay, "query_run_state", return_value=("OK", "RUN_STATE_IDLE")), \
            mock.patch.object(relay, "_invoke_agentapi", side_effect=_fake_agentapi):
            # 1. Pure pointer wake on deliver: zero body in argv, zero pre-claim!
            relay._dispatch_frame({"event": "deliver", "message": {"message_id": sent1["message_id"], "priority": "now"}})
            relay._drain_pending_inbox()
            self.assertEqual(len(wakes), 1)
            title, body = wakes[0]
            self.assertEqual(title, "Intercom message")
            self.assertTrue(common.is_peer_wake_input(body))
            self.assertIn("Intercom wake: 2 pending cross-session messages (priority=now)", body)
            self.assertNotIn(secret_body, body)
            self.assertNotIn("second-burst-body", body)

            # Messages MUST remain unclaimed in the broker for PreInvocation(invocationNum=0)!
            peek = self.cli.peek_inbox(conv_id)
            self.assertEqual(len(peek["messages"]), 2)

            # 2. Rapid burst within cooldown (2.5s) does NOT spam agentapi
            relay._dispatch_frame({"event": "deliver", "message": {"message_id": sent2["message_id"], "priority": "later"}})
            relay._drain_pending_inbox()
            self.assertEqual(len(wakes), 1)
            self.assertTrue(relay._pending_drain.is_set())

        # 3. {"event": "replaced"} sets _replaced + _stop_event and does NOT unregister
        relay._subscribed = True
        relay._unregister_on_exit = True
        relay._dispatch_frame({"event": "replaced"})
        self.assertTrue(relay._replaced)
        self.assertTrue(relay._stop_event.is_set())
        relay._unregister_best_effort()
        row = _read_session_row(self.db_path, conv_id)
        assert row is not None
        self.assertNotEqual(row["status"], "disconnected")

    def test_relay_coalesces_and_preserves_arrivals_during_wake(self) -> None:
        import agy_wake_relay

        sid = "agy-burst"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        self.cli.register(session_id="sender", harness="claude", cwd=self.work_cwd)
        for i in range(20):
            self.cli.send("sender", sid, f"silent-{i}", priority="now", no_wake=True)
        sent = self.cli.send("sender", sid, "eligible", priority="later")
        relay = agy_wake_relay.AgyWakeRelay(sid, self.work_cwd, socket_path=self.sock_path)
        event = {"event": "deliver", "message": {"message_id": sent["message_id"]}}

        def during_wake(title: str, body: str) -> Tuple[int, str]:
            relay._dispatch_frame(event)
            return 0, ""

        relay._dispatch_frame({"event": "deliver", "message": {"message_id": "x", "no_wake": True}})
        self.assertFalse(relay._pending_drain.is_set())
        with mock.patch.object(relay, "query_run_state", return_value=("OK", "RUN_STATE_IDLE")) as ls, \
             mock.patch.object(relay, "_invoke_agentapi", side_effect=during_wake) as api:
            for _ in range(100):
                relay._dispatch_frame(event)
            ls.assert_not_called()
            relay._drain_pending_inbox()
            ls.assert_called_once()
            api.assert_called_once()
            self.assertEqual(api.call_args.args[0], f"Message from Claude Code [{proto.session_ref('sender')}]")
            self.assertNotIn("eligible", api.call_args.args[1])
            self.assertIn("1 pending cross-session message (priority=later)", api.call_args.args[1])
            self.assertTrue(relay._pending_drain.is_set())
            relay._wake_cooldown_s = 0
            for _ in range(2):
                self.assertEqual(self.cli.claim_inbox(sid)["count"], 10)
                relay._drain_pending_inbox()
            self.assertEqual(api.call_count, 3)
            self.assertEqual(self.cli.claim_inbox(sid)["messages"][0]["text"], "eligible")
            relay._drain_pending_inbox()
            self.assertFalse(relay._pending_drain.is_set())

    def test_pre_invocation_workspace_change_and_fenced_relay_recovery(self) -> None:
        sid = "agy-resume"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        self.cli.register(session_id="public-sender", harness="claude", cwd=self.work_cwd)
        self.cli.send("public-sender", sid, "old-public-context")
        fenced = self.private_root
        payload = {
            "conversationId": sid, "invocationNum": 0, "cwd": self.work_cwd,
            "workspacePaths": [self.work_cwd, fenced],
            "artifactDirectoryPath": os.path.join(self.tmpdir.name, "art-resume"),
        }
        script = HOOK_SCRIPTS["PreInvocation"]
        rc, out, err, _ = _run_hook(script, payload, env_overrides=self._base_env())
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out), {})
        self.assertEqual(_read_session_row(self.db_path, sid)["privacy_fence"], self.fence)

        self.spawned_relays.append((common.relay_pid_path(sid, self.sock_path), sid))
        env = self._base_env({
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19996",
            "ANTIGRAVITY_CSRF_TOKEN": "test-only",
        })
        rc, out, err, _ = _run_hook(script, payload, env_overrides=env)
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out), {})
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if _read_session_row(self.db_path, sid)["connected"]:
                break
            time.sleep(0.05)
        self.assertTrue(_read_session_row(self.db_path, sid)["connected"])

    def test_workspace_change_blocks_midturn_and_stop_delivery(self) -> None:
        self.cli.register(session_id="source", harness="claude", cwd=self.work_cwd)
        fenced = self.private_root
        for event in ("PreInvocation", "Stop"):
            with self.subTest(event=event):
                sid = "switch-" + event
                self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd, status="busy")
                self.cli.send("source", sid, "old context")
                rc, out, err, _ = _run_hook(HOOK_SCRIPTS[event], {
                    "conversationId": sid, "invocationNum": 1, "cwd": self.work_cwd,
                    "terminationReason": "NO_TOOL_CALL", "workspacePaths": [self.work_cwd, fenced],
                    "artifactDirectoryPath": os.path.join(self.tmpdir.name, sid),
                }, env_overrides=self._base_env())
                self.assertEqual(rc, 0, err)
                self.assertEqual(json.loads(out), {})
                row = _read_session_row(self.db_path, sid)
                self.assertEqual(row["privacy_fence"], self.fence)
                self.assertEqual(row["status"], "idle" if event == "Stop" else "busy")

    def test_relay_wakes_until_claims_drain_but_bounds_stuck_page(self) -> None:
        import agy_wake_relay

        sid = "relay-pages"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        self.cli.register(session_id="peer", harness="claude", cwd=self.work_cwd)
        for index in range(11):
            msg = self.cli.send("peer", sid, f"page-{index}")
        relay = agy_wake_relay.AgyWakeRelay(sid, self.work_cwd, socket_path=self.sock_path)
        relay._wake_cooldown_s = 0
        relay._dispatch_frame({"event": "deliver", "message": msg})
        with mock.patch.object(relay, "query_run_state", return_value=("OK", "RUN_STATE_IDLE")), \
             mock.patch.object(relay, "_invoke_agentapi", return_value=(0, "")) as wake:
            relay._drain_pending_inbox()
            self.assertEqual(self.cli.claim_inbox(sid)["count"], 10)
            relay._drain_pending_inbox()
            self.assertEqual(wake.call_count, 2)
            self.assertIn("1 pending cross-session message", wake.call_args.args[1])
            relay._drain_pending_inbox()
            relay._drain_pending_inbox()
            self.assertEqual(wake.call_count, 3)
            self.assertFalse(relay._pending_drain.is_set())
            self.assertEqual(self.cli.claim_inbox(sid)["count"], 1)

    def test_relay_handles_large_conversations_and_retired_ls_credentials(self) -> None:
        import agy_wake_relay
        import urllib.error

        relay = agy_wake_relay.AgyWakeRelay(
            "long-thread", self.work_cwd, socket_path=self.sock_path,
            ls_address="127.0.0.1:19996", csrf_token="fixture",
        )
        data = {"conversation": {"body": "x" * proto.MAX_FRAME_BYTES,
                                 "state": {"runState": "RUN_STATE_IDLE"}}}
        with mock.patch.object(agy_wake_relay._NO_PROXY_OPENER, "open",
                               return_value=io.BytesIO(json.dumps(data).encode())) as request:
            self.assertEqual(relay.query_run_state(), ("OK", "RUN_STATE_IDLE"))
        self.assertNotIn("X-antigravity-csrf-token", request.call_args.args[0].headers)
        for code in (401, 403):
            error = urllib.error.HTTPError("http://localhost", code, "denied", {}, io.BytesIO())
            with mock.patch.object(agy_wake_relay._NO_PROXY_OPENER, "open", side_effect=error), \
                 mock.patch.object(sys, "stderr", io.StringIO()):
                self.assertEqual(relay.query_run_state(), ("DEAD", None))
            if code == 401:
                self.assertFalse(relay._stop_event.is_set())
                relay._ls_dead_since = time.monotonic() - 10
        self.assertTrue(relay._stop_event.is_set())
        self.assertFalse(relay._unregister_on_exit)

    def test_relay_backs_off_then_falls_back_to_hooks_on_oversized_conversation(self) -> None:
        import agy_wake_relay

        relay = agy_wake_relay.AgyWakeRelay(
            "oversize", self.work_cwd, socket_path=self.sock_path, ls_address="127.0.0.1:19996",
        )
        with mock.patch.object(agy_wake_relay, "_MAX_CONVERSATION_BYTES", 32), \
             mock.patch.object(agy_wake_relay._NO_PROXY_OPENER, "open",
                               side_effect=lambda *a, **kw: io.BytesIO(b"x" * 33)) as request, \
             mock.patch.object(sys, "stderr", io.StringIO()):
            self.assertEqual(relay.query_run_state(), ("ERROR", None))
            self.assertEqual(relay.query_run_state(), ("ERROR", None))
            request.assert_called_once()
            self.assertFalse(relay._stop_event.is_set())
            relay._oversize_retry_at = time.monotonic() - 1
            self.assertEqual(relay.query_run_state(), ("ERROR", None))
            self.assertEqual(request.call_count, 2)
            self.assertTrue(relay._stop_event.is_set())
            self.assertFalse(relay._unregister_on_exit)

    def test_relay_validates_ack_before_accepting_ownership(self) -> None:
        import agy_wake_relay

        relay = agy_wake_relay.AgyWakeRelay("receiver", self.work_cwd, socket_path=self.sock_path)
        key = relay._subscribe_payload()["id"]
        session = {"session_id": "receiver", "endpoint_epoch": "epoch"}
        ready = {"id": key, "ok": True, "session": session}
        for reply in (dict(ready, id="other"), dict(ready, ok="false"),
                      dict(ready, session=dict(session, session_id="sibling")),
                      dict(ready, session={"session_id": "receiver"})):
            with self.assertRaises(ValueError):
                relay._accept_subscription(key, reply)
            self.assertFalse(relay._subscribed)
            self.assertIsNone(relay.endpoint_epoch)
        self.assertTrue(relay._accept_subscription(key, ready))
        self.assertEqual(relay.endpoint_epoch, "epoch")

    def test_relay_reconnect_preserves_current_hook_context(self) -> None:
        import agy_wake_relay
        import socket

        sid = "relay-reconnect"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        relay = agy_wake_relay.AgyWakeRelay(
            sid, self.work_cwd, model="initial", initial_status="idle", socket_path=self.sock_path,
        )
        self.assertEqual(relay._subscribe_payload()["status"], "idle")
        relay.endpoint_epoch = "previous"
        self.cli.presence(sid, cwd=self.tmpdir.name, model="current", status="busy")
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(3)
            sock.connect(self.sock_path)
            sock.sendall(proto.encode_ndjson(relay._subscribe_payload()))
            with sock.makefile("rb") as stream:
                reply = proto.decode_ndjson(stream.readline())
            self.assertTrue(reply["ok"])
            self.assertEqual(reply["session"]["cwd"], proto.normalize_path(self.tmpdir.name))
            self.assertEqual(reply["session"]["model"], "current")
            self.assertEqual(reply["session"]["status"], "busy")

    def test_failed_hook_output_rolls_back_claim(self) -> None:
        sid = "agy-output"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        self.cli.register(session_id="sender", harness="claude", cwd=self.work_cwd)
        for busy in (True, False):
            sent = self.cli.send("sender", sid, f"payload-{busy}")
            with mock.patch.object(sys, "stdout", io.StringIO()) as stream:
                stream.close()
                with self.assertRaises(ValueError):
                    common.emit_claim(self.cli, sid, "agy-test", ("next",), busy)
            retried = self.cli.claim_inbox(sid)
            self.assertEqual([m["message_id"] for m in retried["messages"]], [sent["message_id"]])

    def test_pre_invocation_self_heals_relay_when_ls_env_present(self) -> None:
        conv_id = "agy-selfheal-conv-001"
        art_dir = os.path.join(self.tmpdir.name, "art-selfheal")
        pid_path = os.path.join(self.tmpdir.name, "relays", f"agy-{conv_id}.pid")
        self.spawned_relays.append((pid_path, conv_id))

        rc, out, err, elapsed = _run_hook(
            HOOK_SCRIPTS["PreInvocation"],
            {
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "Resume work after restart",
                "cwd": self.work_cwd,
                "workspacePaths": [self.work_cwd],
                "modelName": "test-model",
                "artifactDirectoryPath": art_dir,
            },
            env_overrides=self._base_env(
                {
                    "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19996",
                    "ANTIGRAVITY_CSRF_TOKEN": "fixture-selfheal",
                    "ANTIGRAVITY_ROOT_CONVERSATION_ID": conv_id,
                }
            ),
        )
        self.assertEqual(rc, 0, f"stderr={err}")
        self.assertLess(elapsed, 1.0)
        self.assertEqual(json.loads(out), {})

        deadline = time.monotonic() + 3.0
        connected = False
        while time.monotonic() < deadline:
            row = _read_session_row(self.db_path, conv_id)
            if os.path.isfile(pid_path) and row and int(row.get("connected") or 0) == 1:
                connected = True
                break
            time.sleep(0.05)
        self.assertTrue(connected, "PreInvocation(0) did not self-heal agy_wake_relay")
        row = _read_session_row(self.db_path, conv_id)
        assert row is not None
        self.assertEqual(row["delivery_tier"], "push")
        self.assertEqual(row["status"], "busy")

    def test_statusline_previews_only_delivered_mail(self) -> None:
        sid = "agy-preview"
        self.cli.register(session_id=sid, harness="agy", cwd=self.work_cwd)
        self.cli.register(session_id="writer", harness="codex", cwd=self.work_cwd)
        self.cli.send("writer", sid, "ready for review\nsecond line " + "x" * 200)

        def preview() -> str:
            result = subprocess.run(
                [sys.executable, "-B", os.path.join(SCRIPTS_DIR, "statusline.py")],
                env=dict(os.environ, ANTIGRAVITY_CONVERSATION_ID=sid),
                capture_output=True, text=True, timeout=3, check=True,
            )
            self.assertEqual(result.stderr, "")
            return result.stdout.strip()

        self.assertEqual(preview(), "")
        self.assertEqual(self.cli.claim_inbox(sid)["count"], 1)
        line = preview()
        self.assertIn("ready for review", line)
        self.assertNotIn("\n", line)
        self.assertLessEqual(len(line), 120)
        self.assertEqual(preview(), line)
        clean = dict(os.environ)
        for key in ("ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_ROOT_CONVERSATION_ID", "LLM_INTERCOM_SESSION_ID"):
            clean.pop(key, None)
        from_stdin = subprocess.check_output(
            [sys.executable, "-B", os.path.join(SCRIPTS_DIR, "statusline.py")],
            input=json.dumps({"conversation_id": sid}), text=True, env=clean, timeout=3,
        )
        self.assertEqual(from_stdin.strip(), line)

    def test_cli_passes_only_required_relay_credentials(self) -> None:
        import cli
        env = {
            "ANTIGRAVITY_CONVERSATION_ID": "test-relay-env",
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:19995",
            "ANTIGRAVITY_CSRF_TOKEN": "dummy",
            "ANTIGRAVITY_AGENTAPI_EXE": os.path.join(self.tmpdir.name, "fake-agentapi"),
            "UNRELATED_SECRET": "dummy",
        }
        args = cli.build_parser().parse_args([
            "--socket", self.sock_path, "relay", "start", "--cwd", self.work_cwd,
            "--parent-pid", str(os.getpid()), "--json",
        ])
        with mock.patch.dict(os.environ, env), mock.patch("sys.stdout", io.StringIO()), \
             mock.patch("subprocess.Popen", side_effect=OSError("stop at spawn")) as launch:
            self.assertEqual(cli._cmd_relay(args), 1)
        child = launch.call_args.kwargs["env"]
        for key in ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE"):
            self.assertEqual(child[key], env[key])
        self.assertNotIn("UNRELATED_SECRET", child)

    def test_cli_relay_start_status_stop(self) -> None:
        conv_id = "agy-cli-relay-001"
        pid_path = os.path.join(self.tmpdir.name, "relays", f"agy-{conv_id}.pid")
        self.spawned_relays.append((pid_path, conv_id))
        cli_script = os.path.join(INTERCOM_DIR, "cli.py")

        env = os.environ.copy()
        env["LLM_INTERCOM_SOCKET"] = self.sock_path
        env["ANTIGRAVITY_CONVERSATION_ID"] = conv_id
        env["ANTIGRAVITY_ROOT_CONVERSATION_ID"] = conv_id
        env["ANTIGRAVITY_LS_ADDRESS"] = "127.0.0.1:19995"
        env["ANTIGRAVITY_CSRF_TOKEN"] = "fixture-cli"

        p_start = subprocess.run(
            [sys.executable, "-B", cli_script, "--socket", self.sock_path, "relay", "start", "--cwd", self.work_cwd, "--parent-pid", str(os.getpid()), "--json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=6.0,
        )
        self.assertEqual(p_start.returncode, 0, f"stderr={p_start.stderr} stdout={p_start.stdout}")
        start_obj = json.loads(p_start.stdout)
        self.assertTrue(start_obj["ok"])
        self.assertFalse(start_obj["already_running"])
        self.assertEqual(start_obj["delivery_tier"], "push")
        self.assertNotIn("fixture-cli", p_start.stdout + p_start.stderr)

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            row = _read_session_row(self.db_path, conv_id)
            if row and int(row.get("connected") or 0) == 1:
                break
            time.sleep(0.05)
        row = _read_session_row(self.db_path, conv_id)
        assert row is not None
        self.assertEqual(int(row["connected"]), 1)
        self.assertEqual(row["delivery_tier"], "push")
        self.assertEqual(row["status"], "busy")

        p_stat = subprocess.run(
            [sys.executable, "-B", cli_script, "--socket", self.sock_path, "relay", "status", "--json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=4.0,
        )
        self.assertEqual(p_stat.returncode, 0, f"stderr={p_stat.stderr}")
        self.assertTrue(json.loads(p_stat.stdout)["running"])

        p_stop = subprocess.run(
            [sys.executable, "-B", cli_script, "--socket", self.sock_path, "relay", "stop", "--json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=6.0,
        )
        self.assertEqual(p_stop.returncode, 0, f"stderr={p_stop.stderr}")
        self.assertTrue(json.loads(p_stop.stdout)["stopped"])


class FailOpenTests(unittest.TestCase):
    def test_all_three_hooks_fail_open_under_500ms_without_broker(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ic-failopen-", dir="/tmp") as tmpdir:
            missing_sock = os.path.join(tmpdir, "does-not-exist.sock")
            unreachable_sock = "/dev/null/no-intercom-broker/broker.sock"
            art_dir = os.path.join(tmpdir, "art")

            cases = [
                (
                    "SessionStart (default auto_start, unreachable path)",
                    HOOK_SCRIPTS["SessionStart"],
                    {
                        "conversationId": "failopen-ss-1",
                        "cwd": tmpdir,
                        "workspacePaths": [tmpdir],
                        "modelName": "test-model",
                        "artifactDirectoryPath": art_dir,
                    },
                    {"LLM_INTERCOM_SOCKET": unreachable_sock},
                ),
                (
                    "SessionStart (missing socket, auto_start=0)",
                    HOOK_SCRIPTS["SessionStart"],
                    {
                        "conversationId": "failopen-ss-2",
                        "cwd": tmpdir,
                        "workspacePaths": [tmpdir],
                        "artifactDirectoryPath": art_dir,
                    },
                    {
                        "LLM_INTERCOM_SOCKET": missing_sock,
                        "LLM_INTERCOM_AUTO_START": "0",
                    },
                ),
                (
                    "PreInvocation (invocationNum=0, missing socket)",
                    HOOK_SCRIPTS["PreInvocation"],
                    {
                        "conversationId": "failopen-pre-1",
                        "invocationNum": 0,
                        "lastUserInput": "Hello",
                        "cwd": tmpdir,
                        "artifactDirectoryPath": art_dir,
                    },
                    {"LLM_INTERCOM_SOCKET": missing_sock},
                ),
                (
                    "PreInvocation (invocationNum=1, missing socket)",
                    HOOK_SCRIPTS["PreInvocation"],
                    {
                        "conversationId": "failopen-pre-1",
                        "invocationNum": 1,
                        "lastUserInput": "Hello",
                        "cwd": tmpdir,
                        "artifactDirectoryPath": art_dir,
                    },
                    {"LLM_INTERCOM_SOCKET": missing_sock},
                ),
                (
                    "Stop (missing socket)",
                    HOOK_SCRIPTS["Stop"],
                    {
                        "conversationId": "failopen-stop-1",
                        "terminationReason": "NO_TOOL_CALL",
                        "continuationActive": False,
                        "artifactDirectoryPath": art_dir,
                    },
                    {"LLM_INTERCOM_SOCKET": missing_sock},
                ),
            ]

            for label, script, payload, env_over in cases:
                with self.subTest(label=label):
                    rc, out, err, elapsed = _run_hook(script, payload, env_overrides=env_over)
                    self.assertEqual(rc, 0, f"{label}: rc={rc} stderr={err}")
                    self.assertEqual(json.loads(out), {}, f"{label}: unexpected output {out!r}")
                    self.assertLess(elapsed, 0.5, f"{label}: took {elapsed:.3f}s (>= 0.5s)")

            # Malformed stdin also fails open cleanly.
            for event, script in HOOK_SCRIPTS.items():
                with self.subTest(malformed_stdin=event):
                    rc, out, err, elapsed = _run_hook(
                        script,
                        "not-valid-json{",
                        env_overrides={"LLM_INTERCOM_SOCKET": missing_sock},
                    )
                    self.assertEqual(rc, 0, f"{event}: stderr={err}")
                    self.assertEqual(json.loads(out), {})
                    self.assertLess(elapsed, 0.5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
