#!/usr/bin/env python3
"""Exchange one question and reply using a disposable local broker."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "intercom"))

from client import IntercomClient, probe_broker
from protocol import format_terminal_message


def run_demo(home: str) -> None:
    socket_path = str(Path(home) / "broker.sock")
    env = {
        "HOME": home, "PATH": os.defpath, "LLM_INTERCOM_SOCKET": socket_path,
        "LLM_INTERCOM_CODEX_BIN": "none", "LLM_INTERCOM_NO_AUTO_START": "1",
    }
    child = subprocess.Popen(
        [sys.executable, "-B", str(ROOT / "intercom/broker.py")], env=env, cwd=home,
        stdin=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5
        while probe_broker(socket_path, timeout=0.2) is None:
            if child.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("Demo broker failed to start")
            time.sleep(0.03)
        client = IntercomClient(socket_path, auto_start=False)
        for sid, name, harness in (("api", "API", "codex"), ("ui", "Frontend", "claude")):
            client.register(session_id=sid, name=name, harness=harness, cwd=home, status="busy")
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiting = pool.submit(client.ask, "api", "ui", "Is the settings screen ready?", timeout_ms=5000)
            deadline = time.monotonic() + 4
            while True:
                mail = client.claim_inbox("ui")["messages"]
                if mail:
                    break
                if waiting.done():
                    waiting.result()
                if time.monotonic() >= deadline:
                    raise RuntimeError("Question did not reach the inbox")
                time.sleep(0.03)
            question = mail[0]
            print(format_terminal_message(question))
            client.reply("ui", "Yes. The empty state is covered too.", reply_to=question["message_id"])
            answer = waiting.result(timeout=5)["reply_message"]
            if answer["reply_to"] != question["message_id"] or answer["to_session"] != "api":
                raise RuntimeError("Unexpected reply routing")
            print()
            print(format_terminal_message(answer))
            if client.peek_inbox("api")["unread_count"] or client.peek_inbox("ui")["unread_count"]:
                raise RuntimeError("Duplicate delivery")
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=4)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="llm-demo-", dir="/tmp") as tmp:
        run_demo(tmp)
