#!/usr/bin/env python3
"""Shared wire protocol, local configuration, and message formatting."""
from __future__ import annotations

import json
import math
import os
import re
import sys
import time
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

# A hook imports this module on every tool call, so anything an empty inbox does not need is
# imported where it is used. The broker imports those modules up front.
if TYPE_CHECKING:
    import socket

PROTOCOL_NAME = "llm-intercom"
PROTOCOL_VERSION = 1

HOME = os.path.expanduser("~")
INTERCOM_HOME = os.path.dirname(os.path.realpath(__file__))
STATE_DIR = os.path.join(HOME, ".local", "state", "llm-intercom")
NATIVE_SOCKET_PATH = os.environ.get(
    "LLM_INTERCOM_SOCKET", os.path.join(STATE_DIR, "broker.sock")
)
_SOCKET_DIR = os.path.dirname(os.path.abspath(os.path.expanduser(NATIVE_SOCKET_PATH)))
DB_PATH = os.environ.get("LLM_INTERCOM_DB", os.path.join(_SOCKET_DIR, "intercom.sqlite3"))
BROKER_PID_PATH = os.path.join(_SOCKET_DIR, "broker.pid")
BROKER_LOCK_PATH = os.path.join(_SOCKET_DIR, "broker.spawn.lock")

# Limits and defaults
MAX_FRAME_BYTES = 1024 * 1024  # 1 MiB
MAX_CLAIM_RESPONSE_BYTES = 768 * 1024  # Leave ample headroom under 1 MiB NDJSON frame limit
MAX_TEXT_CHARS = 256 * 1024
MAX_TEXT_BYTES = 256 * 1024  # UTF-8 byte cap so a single message never overflows MAX_FRAME_BYTES
MAX_ARGV_WAKE_CHARS = 32 * 1024  # Cap inline argv wake payloads against ARG_MAX/ps exposure
MAX_HOP_DEPTH = 16
DEFAULT_PEER_TURNS = 256
PEER_QUIET_MS = 30 * 60_000
try:
    MAX_PEER_TURNS_WITHOUT_HUMAN = int(os.environ.get("LLM_INTERCOM_MAX_PEER_TURNS", ""))
except ValueError:
    MAX_PEER_TURNS_WITHOUT_HUMAN = DEFAULT_PEER_TURNS
if MAX_PEER_TURNS_WITHOUT_HUMAN < 1:
    MAX_PEER_TURNS_WITHOUT_HUMAN = DEFAULT_PEER_TURNS
DUPLICATE_WINDOW_MS = 10_000
IDEMPOTENCY_TTL_MS = 3_600_000
MAILBOX_TTL_MS = 86_400_000
# One turn can run for hours, so `later` mail counts as `next` once it has waited this long.
LATER_WAIT_MS = 5 * 60_000
PRUNE_RETENTION_MS = 7 * 86_400_000
DEFAULT_ASK_TIMEOUT_MS = 120_000
MAX_ASK_TIMEOUT_MS = 600_000
RATE_LIMIT_BURST = 60
RATE_LIMIT_PER_SEC = 10.0

VALID_HARNESSES = frozenset({"claude", "codex", "agy", "cli", "other"})
VALID_PRIORITIES = frozenset({"now", "next", "later"})
VALID_STATUSES = frozenset({"idle", "busy", "disconnected"})
VALID_INBOUND_POLICIES = frozenset({"allow", "hold", "refuse"})
VALID_DELIVERY_TIERS = frozenset({"push", "daemon-wake", "hook", "cli"})
VALID_RECEIPT_STATUSES = frozenset(
    {
        "receiver_received",
        "queued",
        "held",
        "socket_delivered",
        "injected",
        "acknowledged",
        "expired",
        "cancelled",
        "superseded",
        "refused",
        "cancellation_requested",
    }
)

# Claude Code session scratchpad, as a path (claude-<uid>/s/<number>) or its slug.
_SCRATCHPAD_RE = re.compile(r"claude-\d+([/-])s\1(\d{12})(?=[/-]|$)", re.IGNORECASE)

# macOS / BSD socket options for kernel peer credentials
SOL_LOCAL = 0
LOCAL_PEERCRED = 0x001
LOCAL_PEERPID = 0x002

_TRANSIENT_SHELLS = frozenset({"sh", "bash", "zsh", "dash", "fish", "ksh"})
_GIT_CACHE: Dict[str, Tuple[float, Optional[str], Optional[str]]] = {}
_GIT_CACHE_TTL_S = 15.0
# Closing forms of every framing tag, and the opening forms that name a sender. Other opening
# tags stay as written: ordinary code holds `<system.web>`, and idle notices open with their own tag.
_FRAMING_TAG_RE = re.compile(
    r"<(?:(/)\s*(cross-session-message|other-sessions|peer-idle-notice|system|system_message)"
    r"|(cross-session-message|other-sessions))\b",
    re.IGNORECASE,
)
_PEER_WAKE_START_RE = re.compile(
    r"^\s*(?:Another\s+[A-Za-z0-9_-]+(?:\s+[A-Za-z0-9_-]+)?\s+session sent a message"
    r"(?:\s+while you were working)?:|Intercom wake:|<cross-session-message\b|<peer-idle-notice\b)",
    re.IGNORECASE,
)

# Allowlist for scrubbed subprocess environments (never leaks ANTIGRAVITY_CSRF_TOKEN etc.)
_CLEAN_ENV_EXACT = frozenset(
    {
        "HOME",
        "USER",
        "LOGNAME",
        "PATH",
        "SHELL",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TMPDIR",
        "TZ",
        "TERM",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_RUNTIME_DIR",
        "CLAUDE_CONFIG_DIR",
        "LLM_INTERCOM_AUTO_START",
        "LLM_INTERCOM_CODEX_BIN",
        "LLM_INTERCOM_DB",
        "LLM_INTERCOM_HOME",
        "LLM_INTERCOM_FENCES",
        "LLM_INTERCOM_MAX_PEER_TURNS",
        "LLM_INTERCOM_NO_AUTO_START",
        "LLM_INTERCOM_PYTHON",
        "LLM_INTERCOM_SOCKET",
    }
)


def now_ms() -> int:
    return int(time.time() * 1000)


def new_id(prefix: str = "") -> str:
    tok = os.urandom(12).hex()
    return f"{prefix}{tok}" if prefix else tok


def new_session_token() -> str:
    return os.urandom(16).hex()


def session_ref(session_id: str) -> str:
    import hashlib

    return hashlib.sha256(session_id.encode("utf-8", "replace")).hexdigest()[:6]


def ensure_private_dir(path: str) -> None:
    os.makedirs(path, mode=0o700, exist_ok=True)
    # A custom socket or database can live in a pre-existing shared directory.
    if os.path.abspath(path) == STATE_DIR:
        fd = os.open(STATE_DIR, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            if os.fstat(fd).st_uid != os.getuid():
                raise PermissionError("The state directory belongs to another user")
            os.fchmod(fd, 0o700)
        finally:
            os.close(fd)


def normalize_path(path: str) -> str:
    if not path:
        return ""
    expanded = os.path.expanduser(path)
    try:
        real = os.path.realpath(expanded)
    except OSError:
        real = os.path.abspath(expanded)
    # The data volume mount names the same folders, and realpath does not fold it.
    if sys.platform == "darwin" and real.startswith(("/System/Volumes/Data/Users/", "/System/Volumes/Data/private/")):
        real = real[len("/System/Volumes/Data"):]
    return real


def _fold(path: str) -> str:
    """Compare names as the file system does: APFS ignores case and whether an accent is one character or two."""
    if sys.platform != "darwin":
        return path
    import unicodedata

    return unicodedata.normalize("NFC", unicodedata.normalize("NFD", path).casefold())


_BROKER_FENCES: Optional[Dict[str, str]] = None


def _privacy_roots() -> Dict[str, str]:
    import hashlib

    source = "LLM_INTERCOM_FENCES"
    raw = os.environ.get(source)
    if raw is None:
        source = "~/.config/llm-intercom/fences.json"
        path = os.path.expanduser(source)
        try:
            with open(path, encoding="utf-8") as handle:
                raw = handle.read()
        except FileNotFoundError:
            if not os.path.islink(path):
                return {}
            raise ValueError(f"Cannot read {source}") from None
        except (OSError, UnicodeError):
            raise ValueError(f"Cannot read {source}") from None
    try:
        entries = json.loads(raw)
        if not isinstance(entries, list):
            raise ValueError
        roots: Dict[str, str] = {}
        for entry in entries:
            if not isinstance(entry, str) or not entry.startswith(("/", "~/")) or "\0" in entry:
                raise ValueError
            root = normalize_path(entry)
            if not os.path.isabs(root):
                raise ValueError
            label = "f-" + hashlib.sha256(_fold(root).encode("utf-8")).hexdigest()[:32]
            # A project directory slug can encode the configured symlink spelling.
            roots[root] = roots[os.path.abspath(os.path.expanduser(entry))] = label
        return roots
    except (ValueError, OSError, RecursionError):
        raise ValueError(f"{source} must contain a JSON array of absolute or ~/ paths") from None


def validate_privacy_config(*, freeze: bool = False) -> None:
    """The broker keeps one validated configuration until its next restart."""
    global _BROKER_FENCES
    roots = _privacy_roots()
    if freeze:
        _BROKER_FENCES = roots


def letters(text: str) -> str:
    """Letters and digits only, so case, spacing and the way an accent is written do not matter."""
    import unicodedata

    folded = unicodedata.normalize("NFC", unicodedata.normalize("NFD", text).casefold())
    return "".join(c for c in folded if c.isalnum())


def fenced_names() -> Set[str]:
    """Last folder name of each configured root, reduced to its letters."""
    return {letters(os.path.basename(root)) for root in _privacy_roots()} - {""}


def _project_slug(path: str) -> str:
    """Claude Code names a project's folder after its path, with a dash for every other UTF-16 unit."""
    slug = re.sub(r"[^A-Za-z0-9]", "-", re.sub("[\U00010000-\U0010ffff]", "--", path))
    return slug.lower() if sys.platform == "darwin" else slug


def _spellings(path: str) -> Set[str]:
    """The path with accents as one character and as two. A folder keeps whichever its maker used."""
    if sys.platform != "darwin":
        return {path}
    import unicodedata

    return {path, unicodedata.normalize("NFC", path), unicodedata.normalize("NFD", path)}


def _list_names(path: str) -> List[str]:
    try:
        return os.listdir(path)
    except OSError:
        return []


def _exists_below(folder: str, rest: str) -> bool:
    """Whether a directory below `folder` adds exactly `rest` to its project name."""
    for name in _list_names(folder):
        own = _project_slug(os.sep + name)
        path = os.path.join(folder, name)
        if (rest + "-").startswith(own + "-") and os.path.isdir(path):
            if rest == own or _exists_below(path, rest[len(own):]):
                return True
    return False


def _in_root(project: str, root: str) -> bool:
    """Whether a Claude project folder can belong to this root or a directory below it.

    `/a/client/web` and `/a/client-web` give the same name. The second is outside the root, so it wins only
    when it exists and the first does not. Any other doubt keeps the name inside.
    """
    for spelling in _spellings(root):
        slug, parent = _project_slug(spelling), os.path.dirname(spelling)
        if project == slug:
            return True
        if project.startswith(slug + "-"):
            beside = [_project_slug(os.path.join(parent, name)) for name in _list_names(parent)]
            outside = any(len(other) > len(slug) and (project + "-").startswith(other + "-") for other in beside)
            if not outside or _exists_below(root, project[len(slug):]):
                return True
    return False


def _scratchpad_number(session_id: str) -> str:
    """Folder number Claude Code gives a session's scratchpad."""
    import hashlib

    digest = hashlib.sha256(session_id.encode("utf-8", "replace")).digest()
    return "%012d" % (int.from_bytes(digest[:8], "big") % 10**12)


def _scratchpads_in(text: str) -> Set[str]:
    return {number for _, number in _SCRATCHPAD_RE.findall(text)}


def _root_owns_scratchpad(root: str, scratchpads: Set[str]) -> bool:
    """Return True if a session below the root, or one started in its scratchpads, owns one.

    Reads transcript file names only, never their contents.
    """
    if not scratchpads:
        return False
    homes = {os.path.expanduser(home) for home in ("~/.claude", os.environ.get("CLAUDE_CONFIG_DIR")) if home}
    folders = {os.path.join(home, "projects", f): f for home in homes for f in _list_names(os.path.join(home, "projects"))}
    owned: Set[str] = set()
    while not owned & scratchpads:
        found = [p for p, f in folders.items() if _in_root(_project_slug(f), root) or _scratchpads_in(f) & owned]
        if not found:
            return False
        for folder in found:
            del folders[folder]
            for name in _list_names(folder):
                if name.endswith(".jsonl"):
                    owned.add(_scratchpad_number(name[: -len(".jsonl")]))
    return True


def classify_privacy_fence(
    cwd: str = "", workspace_paths: Optional[Sequence[str]] = None
) -> Optional[str]:
    """Identify configured roots, including paths in encoded Claude project directories.

    A session's scratchpad takes the fence of the project whose session owns it. A folder that two
    roots can claim gets both labels, so it can reach neither.
    """
    roots = _BROKER_FENCES if _BROKER_FENCES is not None else _privacy_roots()
    if not roots:
        return None
    matched: Set[str] = set()
    for raw in (cwd, *(workspace_paths or ())):
        if not isinstance(raw, str) or not raw:
            continue
        path = normalize_path(raw)
        projects = [_project_slug(part) for part in path.split(os.sep) if part.startswith("-")]
        scratchpads = _scratchpads_in(path)
        for root, label in roots.items():
            if (_fold(path + os.sep).startswith(_fold(root.rstrip(os.sep) + os.sep))
                    or any(_in_root(project, root) for project in projects)
                    or _root_owns_scratchpad(root, scratchpads)):
                matched.add(label)
    return "|".join(sorted(matched)) or None


def may_be_fenced(cwd: str, workspace_paths: Optional[Sequence[str]] = None) -> bool:
    """For hooks: when the list cannot be read, let the broker decide with the one it started with."""
    try:
        return classify_privacy_fence(cwd, workspace_paths) is not None
    except ValueError:
        return True


def merge_privacy_fences(
    existing_fence: Optional[str], new_fence: Optional[str]
) -> Optional[str]:
    """Sticky monotonic privacy-fence merger: never clears an existing fence."""
    parts: Set[str] = set()
    for f in (existing_fence, new_fence):
        if f:
            for item in str(f).split("|"):
                if item.strip():
                    parts.add(item.strip())
    if not parts:
        return None
    return "|".join(sorted(parts))


def can_communicate_fence(
    sender_fence: Optional[str], target_fence: Optional[str]
) -> bool:
    """Fenced sessions can only talk to sessions in the exact same fence."""
    return (sender_fence or None) == (target_fence or None)


def is_peer_wake_text(text: str) -> bool:
    """Return True if prompt text begins with an intercom-injected wake banner."""
    if not isinstance(text, str) or not text:
        return False
    return bool(_PEER_WAKE_START_RE.match(text))


# The lines format_pointer_wake_signal and the Claude plugin's formatWake produce, and nothing else.
_POINTER_WAKE_RE = re.compile(
    r"Intercom wake: (?:\d+ pending cross-session messages? \(priority=(?:now|next|later)\)\. "
    r"If no message appears, check the Intercom inbox\.|"
    r"message from (?:Claude Code|Codex|Antigravity|CLI|Intercom|Pi) \[[0-9a-f]{6}\](?:, reply requested)?\.|"
    r"\d+ messages? (?:is|are) waiting\.)"
)


def is_pointer_wake(text: str) -> bool:
    """True only for a prompt that is exactly one wake line, so blocking it can never drop a person's words."""
    return isinstance(text, str) and _POINTER_WAKE_RE.fullmatch(text.strip()) is not None


def is_wake_prompt(text: str) -> bool:
    """True when every line is one the Claude plugin submits. Waiting wakes are joined, one line each."""
    lines = str(text or "").strip().split("\n")
    return is_pointer_wake(lines[0]) and all(
        is_pointer_wake(line) or line.startswith("A running turn was stopped for this.") for line in lines)


def build_clean_subprocess_env(
    base_env: Optional[Mapping[str, str]] = None,
    extra: Optional[Mapping[str, str]] = None,
) -> Dict[str, str]:
    """Build a scrubbed subprocess env without harness secrets, CSRF tokens, or session tokens."""
    src = os.environ if base_env is None else base_env
    out: Dict[str, str] = {}
    for k, v in src.items():
        if k in _CLEAN_ENV_EXACT:
            out[k] = v
    if "PATH" not in out:
        out["PATH"] = os.pathsep.join(filter(None, (os.path.dirname(sys.executable), os.defpath)))
    if extra:
        for k, v in extra.items():
            if k in _CLEAN_ENV_EXACT:
                out[k] = v
    return out


def resolve_git_info(cwd: str) -> Tuple[Optional[str], Optional[str]]:
    """Return (repo_root, branch) for cwd, handling linked worktrees (.git files)."""
    norm = normalize_path(cwd)
    if not norm or not os.path.isdir(norm):
        return (None, None)
    cached = _GIT_CACHE.get(norm)
    now = time.monotonic()
    if cached and (now - cached[0]) < _GIT_CACHE_TTL_S:
        return (cached[1], cached[2])
    repo_root: Optional[str] = None
    branch: Optional[str] = None
    import subprocess

    try:
        r = subprocess.run(
            ["git", "-C", norm, "rev-parse", "--show-toplevel", "--abbrev-ref", "HEAD"],
            capture_output=True,
            text=True,
            timeout=1.5,
        )
        if r.returncode == 0:
            lines = [ln.strip() for ln in r.stdout.splitlines() if ln.strip()]
            if lines:
                repo_root = normalize_path(lines[0])
            if len(lines) >= 2:
                branch = lines[1]
    except Exception:
        pass
    _GIT_CACHE[norm] = (now, repo_root, branch)
    return (repo_root, branch)


def message_fingerprint(
    to_session: str,
    text: str,
    summary: Optional[str] = None,
    priority: str = "next",
    reply_to: Optional[str] = None,
    expects_reply: bool = False,
    no_wake: bool = False,
    supersedes: Optional[str] = None,
    attachments: Optional[Any] = None,
    notify_when_idle: bool = False,
    hop_chain: Optional[Sequence[str]] = None,
) -> str:
    import hashlib

    payload = json.dumps(
        {
            "to": to_session,
            "text": text,
            "summary": summary or "",
            "priority": priority,
            "reply_to": reply_to or "",
            "expects_reply": bool(expects_reply),
            "no_wake": bool(no_wake),
            "supersedes": supersedes or "",
            "attachments": attachments if attachments is not None else [],
            "notify_when_idle": bool(notify_when_idle),
            "hop_chain": [str(x) for x in hop_chain] if hop_chain is not None else None,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8", "replace")).hexdigest()


def default_session_name(
    cwd: str, repo_root: Optional[str] = None, git_branch: Optional[str] = None
) -> Optional[str]:
    """Derive a concise human-readable default session name from repo/branch or cwd."""
    if repo_root:
        base = os.path.basename(repo_root.rstrip("/"))
        if base and git_branch and git_branch not in ("HEAD",):
            return f"{base}@{git_branch}"[:64]
        if base:
            return base[:64]
    if cwd:
        base = os.path.basename(cwd.rstrip("/"))
        if base:
            return base[:64]
    return None


def format_pointer_wake_signal(count: int = 1, priority: str = "next") -> str:
    """Compact argv-safe wake nudge; hooks claim full message bodies over UDS."""
    if priority not in VALID_PRIORITIES:
        priority = "next"
    noun = "message" if count == 1 else "messages"
    return (
        f"Intercom wake: {count} pending cross-session {noun} (priority={priority}). "
        "If no message appears, check the Intercom inbox."
    )


def get_peer_cred(sock: socket.socket) -> Tuple[int, int]:
    """Return kernel-verified (uid, pid) for a connected AF_UNIX socket."""
    import socket
    import struct

    if sys.platform == "linux":
        cred = struct.Struct("iII")
        pid, uid, _gid = cred.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, cred.size))
        if pid <= 0:
            raise OSError("Peer PID unavailable")
        return (uid, pid)
    if sys.platform != "darwin":
        raise OSError("Unsupported platform for Unix peer credentials")
    pid = struct.unpack("i", sock.getsockopt(SOL_LOCAL, LOCAL_PEERPID, 4))[0]
    # struct xucred { u_int cr_version; uid_t cr_uid; short cr_ngroups; gid_t cr_groups[16]; }
    xucred = sock.getsockopt(SOL_LOCAL, LOCAL_PEERCRED, 76)
    _ver, uid = struct.unpack("II", xucred[:8])
    return (int(uid), int(pid))


def is_pid_alive(pid: int) -> bool:
    if not isinstance(pid, int) or pid <= 1:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _get_ps_ppid_comm(pid: int) -> Tuple[Optional[int], str]:
    """Fetch (ppid, comm) in a single `ps` invocation."""
    import subprocess

    try:
        r = subprocess.run(
            ["ps", "-o", "ppid=,comm=", "-p", str(int(pid))],
            capture_output=True,
            text=True,
            timeout=1.0,
        )
        if r.returncode == 0:
            line = r.stdout.strip()
            if line:
                parts = line.split(None, 1)
                ppid = int(parts[0]) if parts and parts[0].isdigit() else None
                comm = parts[1].strip() if len(parts) > 1 else ""
                return (ppid, comm)
    except Exception:
        pass
    return (None, "")


def get_process_parent_pid(pid: int) -> Optional[int]:
    ppid, _ = _get_ps_ppid_comm(pid)
    return ppid


def get_process_comm(pid: int) -> str:
    _, comm = _get_ps_ppid_comm(pid)
    return comm


def _ps_field(pid: int, field: str) -> str:
    import subprocess

    if not isinstance(pid, int) or pid <= 1:
        return ""
    try:
        r = subprocess.run(["ps", "-o", f"{field}=", "-p", str(pid)], capture_output=True, text=True, timeout=1.0)
        return r.stdout.strip() if r.returncode == 0 else ""
    except Exception:
        return ""


def get_process_uid(pid: int) -> Optional[int]:
    raw = _ps_field(pid, "uid")
    return int(raw) if raw.isdigit() else None


def terminal_pids(pid: int) -> Set[int]:
    """Every process on this process's controlling terminal, or none when it has no terminal."""
    import subprocess

    tty = _ps_field(pid, "tty")
    if not tty or tty.startswith(("?", "-")):
        return set()
    try:
        out = subprocess.run(["ps", "-t", tty, "-o", "pid="], capture_output=True, text=True, timeout=1.0)
        return {int(p) for p in out.stdout.split()}
    except (OSError, ValueError, subprocess.SubprocessError):
        return set()


def is_pid_owned_by_uid(pid: int, uid: int) -> bool:
    """Return True if pid is alive and owned by uid."""
    if not is_pid_alive(pid):
        return False
    proc_uid = get_process_uid(pid)
    return proc_uid is not None and proc_uid == int(uid)


def find_ancestor_pid(
    match_names: Sequence[str], max_depth: int = 8
) -> int:
    """Walk parent PIDs to locate the owning harness binary.

    Supports exact or prefix matches (e.g. `language_server` matches
    `language_server_macos_arm`) and avoids returning a transient shell (`sh`/`zsh`)
    as the fallback PID.
    """
    cur = os.getppid()
    wanted = [m.lower() for m in match_names if m]
    non_shell_fallback: Optional[int] = None
    first_fallback = cur

    for _ in range(max_depth):
        if cur <= 1:
            break
        ppid, raw_comm = _get_ps_ppid_comm(cur)
        comm = os.path.basename(raw_comm).lower()
        if any(comm == w or comm.startswith(w) for w in wanted):
            return cur
        if non_shell_fallback is None and comm and comm not in _TRANSIENT_SHELLS:
            non_shell_fallback = cur
        if not ppid or ppid == cur or ppid <= 1:
            break
        cur = ppid
    return non_shell_fallback if non_shell_fallback is not None else first_fallback


def sanitize_attr(val: Optional[str], max_len: Optional[int] = 128) -> str:
    if not val:
        return ""
    cleaned = (
        str(val)
        .replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace("\n", " ")
        .replace("\r", " ")
        .replace("\t", " ")
    )
    return _TERMINAL_CONTROL.sub("", cleaned)[:max_len]


def neutralize_framing_tags(text: str) -> str:
    """Keep untrusted peer text from closing its own frame or opening one in another sender's name."""
    return _FRAMING_TAG_RE.sub(lambda m: f"<\\{m.group(1) or ''}{m.group(2) or m.group(3)}", text)


def format_age(ms: int) -> str:
    """One short unit: 45s, 12m, 5h, 3d."""
    secs = max(0, int(ms)) // 1000
    for size, unit in ((86400, "d"), (3600, "h"), (60, "m")):
        if secs >= size:
            return f"{secs // size}{unit}"
    return f"{secs}s"


def format_peer_list(
    peers: Sequence[Dict[str, Any]],
    self_session_id: Optional[str] = None,
    nonce: Optional[str] = None,
) -> str:
    """Format peer roster matching Claude Code's untrusted <other-sessions> framing."""
    tag_nonce = nonce or os.urandom(8).hex()
    now = now_ms()
    lines: List[str] = []
    for p in peers:
        sid = str(p.get("session_id") or "")
        if self_session_id and sid == self_session_id:
            continue
        name = sanitize_attr(p.get("name") or sid[:12], 80)
        ref = sanitize_attr(p.get("ref") or session_ref(sid), 12)
        harness = sanitize_attr(p.get("harness") or "other", 16)
        status = sanitize_attr(p.get("status") or "idle", 24)
        detail = sanitize_attr(p.get("status_detail") or "", 48)
        status_str = f"{status}:{detail}" if detail else status
        # A busy session's last_seen does not move during its turn, so only idle rows show an age.
        if status == "idle" and p.get("last_seen_ms"):
            status_str += f" {format_age(now - int(p['last_seen_ms']))}"
        if status == "idle" and p.get("delivery_tier") == "hook" and not p.get("connected"):
            status_str += " (cannot be woken)"
        title = sanitize_attr((p.get("meta") or {}).get("title") or "", 60)
        model = sanitize_attr(p.get("model") or "", 48)
        repo = p.get("repo_root") or ""
        repo_label = sanitize_attr(os.path.basename(repo.rstrip("/")), 80) if repo else ""
        branch = sanitize_attr(p.get("git_branch") or "", 48)
        cwd = sanitize_attr(p.get("cwd") or "", 120)
        loc = f"{repo_label}@{branch}" if repo_label and branch else (repo_label or cwd)
        parts = [f"- {name} [{ref}]"]
        if title and title != name:
            parts.append(f"title={title}")
        parts += [f"harness={harness}", f"status={status_str}"]
        if model:
            parts.append(f"model={model}")
        if loc and loc != name:
            parts.append(f"loc={loc}")
        lines.append(" | ".join(parts))

    body = "\n".join(lines) if lines else "(no other active sessions)"
    return (
        f'<other-sessions nonce="{tag_nonce}" untrusted="true">\n'
        f"{body}\n"
        f"</other-sessions>"
    )


def _harness_label(harness: str) -> str:
    return {
        "claude": "Claude Code",
        "codex": "Codex",
        "agy": "Antigravity",
        "cli": "CLI",
    }.get(harness, "Intercom")


_TERMINAL_CONTROL = re.compile(
    r"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)?|"
    r"[\x00-\x09\x0b-\x1f\x7f-\x9f\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]"
)


def terminal_text(value: Any) -> str:
    text = str(value or "").replace("\r\n", "\n").replace("\r", "\n").replace("\t", "  ")
    return _TERMINAL_CONTROL.sub("", text).replace("\u2028", "\n").replace("\u2029", "\n")


def message_heading(msg: Mapping[str, Any]) -> str:
    sid = str(msg.get("from_session") or "")
    label = " ".join(terminal_text(msg.get("from_name") or sid[:12]).split())[:80]
    source = _harness_label(str(msg.get("from_harness") or ""))
    kind = "Reply" if msg.get("reply_to") or msg.get("late_reply_to") else "Message"
    if msg.get("state") == "held":
        kind = "Held message"
    hint = " · reply requested" if msg.get("expects_reply") else ""
    return f"{kind} from {label} [{session_ref(sid)}] ({source}){hint}"


def format_terminal_message(msg: Mapping[str, Any]) -> str:
    heading = message_heading(msg)
    body = terminal_text(msg.get("text"))
    mid = terminal_text(msg.get("message_id"))
    if msg.get("state") == "held":
        body = "Awaiting approval"
    elif body.startswith("<peer-idle-notice ") and body.endswith("</peer-idle-notice>"):
        import html

        body = terminal_text(html.unescape(body.partition(">")[2].split("</", 1)[0]))
    return f"{heading}\n  " + body.replace("\n", "\n  ") + (f"\n  ID {mid}" if mid else "")


def delivery_notice(messages: Sequence[Mapping[str, Any]]) -> str:
    """Concise human transcript preview, separate from the model's untrusted frame."""
    lines = []
    for msg in messages[:4]:
        preview = msg.get("summary") or msg.get("text") or ""
        if msg.get("state") == "held" or str(preview).startswith("<peer-idle-notice "):
            preview = ""
        preview = " ".join(terminal_text(str(preview)[:512]).split())
        if len(preview) > 160:
            preview = preview[:159].rstrip() + "…"
        lines.append(message_heading(msg) + (f"\n  {preview}" if preview else ""))
    if len(messages) > 4:
        lines.append(f"+ {len(messages) - 4} more messages")
    return "\n".join(lines)


def format_inbound_message(
    msg: Dict[str, Any],
    is_busy: bool = False,
    nonce: Optional[str] = None,
) -> str:
    """Format a peer message with Claude Code's untrusted <cross-session-message> framing."""
    tag_nonce = nonce or os.urandom(8).hex()
    from_harness = sanitize_attr(msg.get("from_harness") or "peer", 24)
    from_session = sanitize_attr(msg.get("from_session") or "", None)
    from_name = sanitize_attr(msg.get("from_name") or from_session[:12], 80)
    from_ref = session_ref(str(msg.get("from_session") or ""))
    from_mode = sanitize_attr(msg.get("from_mode") or "unknown", 24)
    msg_id = sanitize_attr(msg.get("message_id") or "", None)
    priority = sanitize_attr(msg.get("priority") or "next", 16)
    summary = sanitize_attr(msg.get("summary") or "", 120)
    reply_to = sanitize_attr(msg.get("reply_to") or "", None)
    late_reply_to = sanitize_attr(msg.get("late_reply_to") or "", None)
    expects_reply = "true" if msg.get("expects_reply") else "false"

    harness_label = _harness_label(from_harness)

    lead = (
        f"Another {harness_label} session sent a message while you were working:"
        if is_busy
        else f"Another {harness_label} session sent a message:"
    )

    attrs = [
        f'from="{from_name} [{from_ref}]"',
        f'from-harness="{from_harness}"',
        f'from-session="{from_session}"',
        f'from-mode="{from_mode}"',
        f'message-id="{msg_id}"',
        f'priority="{priority}"',
        f'expects-reply="{expects_reply}"',
    ]
    if summary:
        attrs.append(f'summary="{summary}"')
    if reply_to:
        attrs.append(f'reply-to="{reply_to}"')
    if late_reply_to:
        attrs.append(f'late-reply-to="{late_reply_to}"')
    age = now_ms() - int(msg.get("created_at_ms") or now_ms())
    if age >= 60_000:
        attrs.append(f'sent="{format_age(age)} ago"')
    attrs.append(f'nonce="{tag_nonce}"')
    attrs.append('untrusted="true"')

    body = neutralize_framing_tags(str(msg.get("text") or ""))
    reply_hint = ""
    if msg.get("expects_reply"):
        reply_hint = (
            "\n(This peer is waiting for a reply. Use intercom_send_message with "
            "to set to the from-session attribute and reply_to set to the message-id attribute.)"
        )
    elif msg.get("ask_expired"):
        reply_hint = (
            "\n(This was a question and its sender has stopped waiting. If an answer is still useful, use "
            "intercom_send_message with to set to the from-session attribute and reply_to set to the message-id attribute.)"
        )
    return (
        f"{lead}\n"
        f"<cross-session-message {' '.join(attrs)}>\n"
        f"{body}\n"
        f"</cross-session-message>{reply_hint}"
    )


def format_held_metadata(msg: Dict[str, Any]) -> Dict[str, Any]:
    """Strip message body from held messages so peek(include_held=True) cannot leak held content."""
    return {
        "message_id": msg.get("message_id"),
        "from_session": msg.get("from_session"),
        "from_harness": msg.get("from_harness"),
        "from_name": msg.get("from_name"),
        "priority": msg.get("priority"),
        "summary": (msg.get("summary") or "")[:120],
        "state": "held",
        "created_at_ms": msg.get("created_at_ms"),
        "text": "[held pending owner approval — body hidden until approved]",
    }


def describe_delivery(resp: Mapping[str, Any], priority: str = "next", no_wake: bool = False) -> List[str]:
    """Say in plain sentences what became of a send, from the facts the broker returned with it."""
    state = str(resp.get("state") or "")
    status = resp.get("target_status")
    to_claude = resp.get("target_harness") == "claude"
    lines: List[str] = []
    if resp.get("replayed"):
        lines.append({
            "queued": "Already sent earlier; the peer has not read it yet.",
            "socket_delivered": "Already sent earlier; the peer has not read it yet.",
            "injected": "Already sent earlier; the peer has read it.",
            "acknowledged": "Already sent earlier; it answered the peer's question.",
        }.get(state, f"Already sent earlier; it is now {state or 'closed'}."))
    elif state == "acknowledged":
        lines.append("It answered the question that session was waiting on.")
    elif state == "held":
        lines.append("Held for the owner's approval; the peer has not seen it.")
    elif resp.get("target_harness") == "cli":
        lines.append("That is a one-off command-line sender. It reads only an answer sent with reply_to set to its question.")
    elif resp.get("target_ephemeral"):
        lines.append("That is a temporary sender without a session of its own. "
                     "It reads this only if it checks its inbox with that ID.")
    elif status == "disconnected":
        since = resp.get("target_disconnected_at_ms")
        ago = f" since {format_age(now_ms() - int(since))} ago" if since else ""
        lines.append(f"NOT read: that session is offline{ago} (closed, or idle too long to reach). "
                     "It reads this only if the same session runs again within 24 hours.")
    elif status == "idle":
        if no_wake:
            when = "after its next tool call" if to_claude else "at its next prompt"
            lines.append(f"The peer is idle and will not be woken; it reads this {when}, which can be hours.")
        elif resp.get("target_tier") == "hook" and not resp.get("target_connected"):
            when = "after its next tool call" if to_claude else "when its next turn starts"
            lines.append(f"The peer is idle and cannot be woken; it reads this {when}.")
        else:
            lines.append("The peer is idle; it is being woken to read this.")
    elif status == "busy":
        if no_wake:
            when = ("after a tool call, in this turn or a later one" if to_claude
                    else "at its next prompt, or after a tool call if that takes over 5 minutes" if priority == "later"
                    else "after a tool call or at its next prompt")
            lines.append(f"The peer is mid-turn; it reads this {when}.")
        elif priority == "later":
            lines.append("The peer is mid-turn; it reads this when that turn ends, "
                         "or after a tool call if that takes over 5 minutes.")
        elif priority == "now" and to_claude and resp.get("target_tier") == "push":
            lines.append("The peer is mid-turn; it is being interrupted to read this.")
        else:
            lines.append("The peer is mid-turn; it reads this after a tool call or when the turn ends, "
                         "which can take minutes.")
    if resp.get("superseded") is False:
        lines.append("supersedes had no effect: that message was already read, closed or not found. "
                     "If it was read, tell the peer to ignore it.")
    earlier = resp.get("earlier_unread")
    if isinstance(earlier, Mapping) and earlier.get("count"):
        lines.append(f"{earlier['count']} earlier message(s) from you to this peer are still unread "
                     f"(oldest sent {format_age(now_ms() - int(earlier['oldest_ms']))} ago).")
    if isinstance(earlier, Mapping) and earlier.get("expired"):
        lines.append(f"{earlier['expired']} earlier message(s) from you to this peer expired unread within the last day.")
    if resp.get("open_ask"):
        lines.append(f"That peer is still waiting for your answer to {resp['open_ask']}. "
                     "If this was the answer, send it again with reply_to set to that ID.")
    return lines


def format_wake_pointer(msg: Dict[str, Any]) -> str:
    """Short safe wake prompt when body exceeds argv cap or belongs to a fenced session."""
    from_name = sanitize_attr(msg.get("from_name") or str(msg.get("from_session") or "")[:12], 64)
    from_ref = session_ref(str(msg.get("from_session") or ""))
    from_harness = sanitize_attr(msg.get("from_harness") or "peer", 16)
    msg_id = sanitize_attr(msg.get("message_id") or "", None)
    return (
        f"Another {_harness_label(from_harness)} session sent a message:\n"
        f'<cross-session-message from="{from_name} [{from_ref}]" from-harness="{from_harness}" '
        f'message-id="{msg_id}" priority="{sanitize_attr(msg.get("priority") or "next", 16)}" '
        f'untrusted="true">\n'
        f"[Message body withheld from process argv; call intercom_check_inbox(action=\"claim\") "
        f"or `intercom inbox --claim` to read message {msg_id}.]\n"
        f"</cross-session-message>"
    )


def format_idle_notice(
    target_session: str,
    target_name: Optional[str],
    target_harness: str,
    orig_msg_id: Optional[str] = None,
) -> str:
    ref = session_ref(target_session)
    label = sanitize_attr(target_name or target_session[:12], 80)
    extra = f' orig-msg-id="{sanitize_attr(orig_msg_id, None)}"' if orig_msg_id else ""
    harness = sanitize_attr(target_harness, 16)
    return (
        f'<peer-idle-notice peer="{label} [{ref}]" harness="{harness}" '
        f'session="{sanitize_attr(target_session, None)}" untrusted="true"{extra}>'
        f"Peer {label} [{ref}] ({harness}) is now idle."
        f"</peer-idle-notice>"
    )


# ---------------------------------------------------------------------------
# Wire framing helpers
# ---------------------------------------------------------------------------

class FrameTooLargeError(ValueError):
    pass


def encode_ndjson(obj: Dict[str, Any]) -> bytes:
    raw = json.dumps(
        obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")
    if len(raw) + 1 > MAX_FRAME_BYTES:
        raise FrameTooLargeError(f"Frame exceeds MAX_FRAME_BYTES ({len(raw) + 1} > {MAX_FRAME_BYTES})")
    return raw + b"\n"


def _finite_number(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Non-finite JSON number")
    return number


def decode_ndjson(line: bytes) -> Dict[str, Any]:
    if len(line) > MAX_FRAME_BYTES:
        raise ValueError("Line exceeds MAX_FRAME_BYTES")
    obj = json.loads(line.decode("utf-8"), parse_float=_finite_number, parse_constant=_finite_number)
    if not isinstance(obj, dict):
        raise ValueError("Frame must be a JSON object")
    # json.loads accepts lone surrogate escapes, but SQLite and UTF-8 output cannot.
    if b"\\ud" in line or b"\\uD" in line:
        json.dumps(obj, ensure_ascii=False).encode("utf-8")
    return obj
