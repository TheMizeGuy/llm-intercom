#!/usr/bin/env python3
"""Shared helpers for Antigravity LLM Intercom lifecycle hooks.

Python 3.9+ compatible, zero third-party dependencies.
Never persists ANTIGRAVITY_CSRF_TOKEN or ANTIGRAVITY_LS_ADDRESS to disk.
"""
from __future__ import annotations

import errno
import fcntl
import glob
import hashlib
import json
import os
import re
import subprocess
import sys
from typing import Any, Dict, List, Optional, Sequence

INTERCOM_DIR = os.path.expanduser(
    os.environ.get("LLM_INTERCOM_HOME") or "~/.local/share/llm-intercom/intercom"
)
if not all(os.path.isfile(os.path.join(INTERCOM_DIR, module)) for module in ("client.py", "protocol.py")):
    raise ImportError("LLM Intercom runtime is missing")
if INTERCOM_DIR not in sys.path:
    sys.path.insert(0, INTERCOM_DIR)

import client as intercom_client
import protocol as proto

RELAY_SCRIPT = os.path.join(INTERCOM_DIR, "agy_wake_relay.py")

_SAFE_CONV_RE = re.compile(r"[^A-Za-z0-9._-]")


def socket_path() -> str:
    raw = (os.environ.get("LLM_INTERCOM_SOCKET") or "").strip()
    return raw if raw else proto.NATIVE_SOCKET_PATH


def is_root_conversation(conv_id: str, payload: Optional[Dict[str, Any]] = None) -> bool:
    payload = payload or {}
    root = payload.get("rootConversationId") or os.environ.get("ANTIGRAVITY_ROOT_CONVERSATION_ID") or ""
    if str(root).strip():
        return str(root).strip() == conv_id
    return not payload.get("parentConversationId")


def latch_root_fence(payload: Dict[str, Any]) -> None:
    """A subagent working in a private folder makes its main session private too."""
    root = str(payload.get("rootConversationId") or "").strip()
    paths = extract_workspace_paths(payload)
    fenced = [p for p in (extract_cwd(payload, paths), *paths) if proto.may_be_fenced(p)]
    if root and fenced:
        cli = intercom_client.IntercomClient(socket_path=socket_path(), timeout=0.45, auto_start=False)
        cli.presence(root, cwd=fenced[0], fence_paths=fenced)


def safe_conv_id(conv_id: str) -> str:
    cleaned = _SAFE_CONV_RE.sub("_", (conv_id or "").strip())
    return cleaned[:120] or "unknown"


def find_agy_pid() -> int:
    return proto.find_ancestor_pid(["agy", "antigravity", "language_server", "electron"])


def is_headless(agy_pid: int) -> bool:
    """True for a one-shot `agy --print` run: a print flag, and none of the discovery files interactive runs write."""
    try:
        args = subprocess.run(
            ["ps", "-ww", "-o", "args=", "-p", str(agy_pid)], capture_output=True, text=True, timeout=1.0
        ).stdout.split()
        if not any(a.split("=", 1)[0] in ("-p", "--print", "--prompt") for a in args):
            return False
        for path in glob.glob(os.path.join(proto.HOME, ".gemini", "*", "daemon", "*.json")):
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    found = json.load(fh)
            except (OSError, ValueError):
                continue  # another process's file, removed or half written
            if isinstance(found, dict) and found.get("pid") == agy_pid:
                return False
        return True
    except Exception:
        return False


def state_path(conv_id: str, artifact_dir: Optional[str] = None) -> str:
    if isinstance(artifact_dir, str) and artifact_dir.strip():
        return os.path.join(
            os.path.expanduser(artifact_dir.strip()),
            "scratch",
            ".intercom_hook_state.json",
        )
    return os.path.join(proto.STATE_DIR, f"agy-hook-{safe_conv_id(conv_id)}.json")


def default_state() -> Dict[str, Any]:
    return {
        "last_input_hash": "",
        "relay_spawned": False,
        "stop_continuations": 0,
        "headless": False,
    }


def _sanitize_state(raw: Any) -> Dict[str, Any]:
    out = default_state()
    if not isinstance(raw, dict):
        return out
    last_hash = raw.get("last_input_hash")
    if isinstance(last_hash, str):
        out["last_input_hash"] = last_hash[:128]
    out["relay_spawned"] = bool(raw.get("relay_spawned", False))
    out["headless"] = bool(raw.get("headless", False))
    try:
        out["stop_continuations"] = max(0, int(raw.get("stop_continuations", 0)))
    except (TypeError, ValueError):
        out["stop_continuations"] = 0
    return out


def load_state(conv_id: str, artifact_dir: Optional[str] = None) -> Dict[str, Any]:
    path = state_path(conv_id, artifact_dir)
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return _sanitize_state(json.load(fh))
    except Exception:
        return default_state()


def save_state(
    conv_id: str, state: Dict[str, Any], artifact_dir: Optional[str] = None
) -> None:
    path = state_path(conv_id, artifact_dir)
    parent = os.path.dirname(os.path.abspath(path))
    sanitized = _sanitize_state(state)
    payload = (json.dumps(sanitized, sort_keys=True) + "\n").encode("utf-8")
    try:
        if isinstance(artifact_dir, str) and artifact_dir.strip():
            os.makedirs(parent, mode=0o700, exist_ok=True)
        else:
            proto.ensure_private_dir(parent)
        tmp_path = os.path.join(
            parent, f".{os.path.basename(path)}.{os.getpid()}.tmp"
        )
        fd = os.open(tmp_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        try:
            try:
                os.fchmod(fd, 0o600)
            except OSError:
                pass
            os.write(fd, payload)
        finally:
            os.close(fd)
        os.replace(tmp_path, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    except OSError:
        pass


def is_peer_wake_input(text: Optional[str]) -> bool:
    """Return True if text begins with an intercom-injected wake banner."""
    if not isinstance(text, str) or not text:
        return False
    return proto.is_peer_wake_text(text)


def hash_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", "replace")).hexdigest()


def read_stdin_json() -> Optional[Dict[str, Any]]:
    try:
        raw = sys.stdin.read()
        if not raw or not raw.strip():
            return None
        data = json.loads(raw)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def emit_json(obj: Dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def emit_system_message(message: str) -> None:
    emit_json({"injectSteps": [{"systemMessage": {"systemMessage": message}}]})


def emit_claim(
    cli: intercom_client.IntercomClient, conv_id: str, claimer: str, priorities: Sequence[str],
    is_busy: bool, *, wake_only: bool = False,
) -> bool:
    msgs = []
    try:
        claimed = cli.claim_inbox(
            conv_id, priorities=priorities, claimer=claimer, wake_only=wake_only,
            format_mode="busy" if is_busy else "idle", timeout=0.45,
        )
        msgs = claimed.get("messages") or []
        if not msgs:
            return False
        formatted = (claimed.get("formatted_block") or "").strip()
        if not formatted:
            formatted = "\n\n".join(
                proto.format_inbound_message(m, is_busy=is_busy) for m in msgs
            ).strip()
        if not formatted:
            raise ValueError("empty intercom delivery")
        if is_busy:
            emit_system_message(formatted)
        else:
            emit_json({"decision": "continue", "reason": formatted})
        return True
    except Exception:
        try:
            if msgs:
                cli.rollback_claim(
                    conv_id, [m["message_id"] for m in msgs], expected_claimer=claimer,
                    detail="hook output failed", timeout=0.45,
                )
        finally:
            if not is_busy:
                cli.presence(conv_id, status="idle")
        raise


def extract_workspace_paths(payload: Dict[str, Any]) -> List[str]:
    raw = payload.get("workspacePaths")
    if not isinstance(raw, list):
        return []
    return [p.strip() for p in raw if isinstance(p, str) and p.strip()]


def extract_cwd(payload: Dict[str, Any], workspace_paths: Sequence[str]) -> str:
    raw_cwd = payload.get("cwd")
    if isinstance(raw_cwd, str) and raw_cwd.strip():
        return raw_cwd.strip()
    if workspace_paths:
        return workspace_paths[0]
    return os.getcwd()


def latch_workspace_fence(
    cli: intercom_client.IntercomClient, conv_id: str, payload: Dict[str, Any]
) -> None:
    paths = extract_workspace_paths(payload)
    cwd = extract_cwd(payload, paths)
    if proto.may_be_fenced(cwd, paths):
        # A project can become private after invocation zero, including on the last step.
        cli.register(
            session_id=conv_id, harness="agy", status="busy", session_pid=find_agy_pid(),
            cwd=cwd, workspace_paths=paths,
            delivery_tier="push" if is_relay_running(conv_id) else "hook",
        )


def has_ls_env() -> bool:
    return bool(
        (os.environ.get("ANTIGRAVITY_LS_ADDRESS") or "").strip()
        and (os.environ.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    )


def relay_pid_path(conv_id: str, sock_path: Optional[str] = None) -> str:
    sp = sock_path or socket_path()
    relays_dir = os.path.join(os.path.dirname(os.path.abspath(sp)), "relays")
    return os.path.join(relays_dir, f"agy-{safe_conv_id(conv_id)}.pid")


def is_relay_running(conv_id: str, sock_path: Optional[str] = None) -> bool:
    """Nonblocking flock probe checking if a live agy_wake_relay owns conv_id."""
    pid_path = relay_pid_path(conv_id, sock_path)
    if not os.path.isfile(pid_path):
        return False
    fd = -1
    try:
        fd = os.open(pid_path, os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                return True
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        return False
    except OSError:
        return False
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def ensure_wake_relay_running(
    conv_id: str,
    cwd: str,
    workspace_paths: Sequence[str],
    model_name: Optional[str],
    agy_pid: int,
    sock_path: str,
    session_token: str = "",
    initial_status: str = "idle",
) -> bool:
    """Ensure agy_wake_relay.py is running for conv_id if LS creds exist in env."""
    if is_relay_running(conv_id, sock_path):
        return True
    if not (has_ls_env() and os.path.isfile(RELAY_SCRIPT)):
        return False
    cmd: List[str] = [
        sys.executable,
        "-B",
        RELAY_SCRIPT,
        "--session-id",
        conv_id,
        "--cwd",
        cwd,
        "--parent-pid",
        str(agy_pid),
        "--socket",
        sock_path,
        "--initial-status",
        initial_status if initial_status in ("idle", "busy") else "idle",
    ]
    if model_name:
        cmd.extend(["--model", model_name])
    for ws in workspace_paths:
        cmd.extend(["--workspace", ws])
    relay_env = proto.build_clean_subprocess_env()
    for key in ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE"):
        if key in os.environ:
            relay_env[key] = os.environ[key]
    if session_token:
        relay_env["LLM_INTERCOM_SESSION_TOKEN"] = session_token
    try:
        subprocess.Popen(
            cmd,
            env=relay_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            start_new_session=True,
        )
        return True
    except OSError:
        return False
