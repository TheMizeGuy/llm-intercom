#!/usr/bin/env python3
"""Install llm-intercom for the current user without touching harness settings."""
from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

SOURCE = Path(__file__).resolve().parent
MARKER = ".llm-intercom-install.json"
CLI = "intercom/cli.py"

# An explicit release list works for source archives and excludes local checkout debris.
FILES = (
    "LICENSE",
    "intercom/agy_wake_relay.py",
    "intercom/broker.py",
    "intercom/claude_bridge.py",
    CLI,
    "intercom/client.py",
    "intercom/protocol.py",
    "intercom/store.py",
    "mcp-servers/intercom/server.py",
    "hooks/codex-intercom-hook.py",
    "plugins/agy/hooks.json",
    "plugins/agy/mcp_config.json",
    "plugins/agy/plugin.json",
    "plugins/agy/scripts/agy-intercom-pre-invocation.py",
    "plugins/agy/scripts/agy-intercom-session-start.py",
    "plugins/agy/scripts/agy-intercom-stop.py",
    "plugins/agy/scripts/agy_intercom_common.py",
    "plugins/agy/scripts/statusline.py",
    "plugins/agy/skills/intercom/SKILL.md",
    "plugins/claude/.claude-plugin/plugin.json",
    "plugins/claude/.mcp.json",
    "plugins/claude/hooks/hooks.json",
    "plugins/claude/hooks/register.ts",
    "plugins/claude/hooks/lib/intercom.ts",
    "plugins/claude/hooks/cli/drain_next.py",
    "plugins/claude/hooks/cli/drain_next.sh",
    "plugins/claude/hooks/cli/guard_inbox.py",
    "plugins/claude-display/.claude-plugin/plugin.json",
    "plugins/claude-display/hooks/hooks.json",
    "plugins/claude-display/hooks/register.ts",
    "plugins/claude-display/hooks/lib/intercom.ts",
)


def check_dirs(root: Path, directory: Path) -> None:
    current = root
    for part in directory.relative_to(root).parts:
        current /= part
        if current.is_symlink() or (current.exists() and not current.is_dir()):
            raise ValueError(f"Expected a real directory at {current}")


def regular(root: Path, name: str) -> Path:
    path = root / name
    check_dirs(root, path.parent)
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError(f"Expected a regular file at {path}")
    return path


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def previous_install(root: Path, link: Path) -> dict[str, str]:
    if not root.exists() and not os.path.lexists(link):
        return {}
    marker = regular(root, MARKER)
    if not marker.exists():
        raise ValueError(f"Existing installation path or command has no ownership record ({root}, {link})")
    files = json.loads(marker.read_text(encoding="utf-8"))
    if not isinstance(files, dict) or CLI not in files or files.keys() - set(FILES):
        raise ValueError(f"Unrecognized installation record at {marker}")
    if os.path.lexists(link) and (not link.is_symlink() or link.readlink() != root / CLI):
        raise ValueError(f"Refusing to replace an unrelated command at {link}")
    for name, expected in files.items():
        path = regular(root, name)
        if path.exists() and digest(path.read_bytes()) != expected:
            raise ValueError(f"Preserving locally modified file {path}. Move it aside before retrying.")
    return files


def uninstall(root: Path, link: Path, names: dict[str, str]) -> None:
    if not names:
        return
    link.unlink(missing_ok=True)
    directories = {root}
    for name in names:
        path = root / name
        path.unlink(missing_ok=True)
        directories.update(root / parent for parent in Path(name).parents)
    (root / MARKER).unlink()
    for directory in sorted(directories, key=lambda p: len(p.parts), reverse=True):
        try:
            directory.rmdir()
        except OSError as exc:
            if exc.errno not in (errno.ENOENT, errno.ENOTEMPTY, errno.EEXIST):
                raise


def install(root: Path, link: Path, previous: dict[str, str], dry_run: bool) -> None:
    payload = {}
    for name in FILES:
        target = regular(root, name)
        if target.exists() and name not in previous:
            raise ValueError(f"Refusing to replace an unrelated file at {target}")
        payload[name] = regular(SOURCE, name).read_bytes()
    if dry_run:
        return

    hashes = {name: digest(data) for name, data in payload.items()}
    payload[MARKER] = (json.dumps(hashes, indent=2, sort_keys=True) + "\n").encode()
    link.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=root, prefix=".staging-") as staging:
        for name, data in payload.items():
            path = Path(staging) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            path.chmod(0o700 if name.endswith(".py") else 0o600)
        for name in payload:
            target = root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(Path(staging) / name, target)
    if not link.is_symlink():
        link.symlink_to(root / CLI)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uninstall", action="store_true", help="Remove managed files and leave state intact")
    parser.add_argument("--dry-run", action="store_true", help="Check the requested operation without writing")
    args = parser.parse_args()
    if sys.version_info < (3, 10) or os.name != "posix":
        parser.error("llm-intercom requires Python 3.10+ on a POSIX system")
    home = Path.home().resolve()
    root = home / ".local/share/llm-intercom"
    link = home / ".local/bin/intercom"
    try:
        check_dirs(home, root)
        check_dirs(home, link.parent)
        previous = previous_install(root, link)
        if args.uninstall:
            if not args.dry_run:
                uninstall(root, link, previous)
        else:
            install(root, link, previous, args.dry_run)
    except (OSError, ValueError) as exc:
        print(f"install.py: {exc}", file=sys.stderr)
        return 1
    verb = "Uninstall" if args.uninstall else "Install"
    print(f"{verb} {'preflight' if args.dry_run else 'complete'} for {root} and {link}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
