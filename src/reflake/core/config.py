"""Repository format (``repo.json``), client config (``config.json``), layout & state.

Clean separation of concerns:
- ``repo.json`` (shared, stored in the object store) owns repository-wide policy:
  ``format_version``, ``default_branch``, and ``identity``.
- ``config.json`` (local client-only) owns connection and operational overrides:
  ``remote_url``, ``endpoint_url``, and ``gc_grace_seconds``.
- ``LocalClientState`` owns local ``HEAD``, branch reflogs, and partial-pull flags.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import msgspec

from .models import RepositoryObjectKind
from .utils import atomic_write_bytes, atomic_write_text, validate_branch_name

CURRENT_FORMAT_VERSION = 3
MIN_SUPPORTED_FORMAT_VERSION = 3
REPO_FORMAT_KEY = "repo.json"
CONFIG_FILENAME = "config.json"
DEFAULT_GC_GRACE_SECONDS = 7 * 86_400

_REMOTE_PREFIXES = (
    "s3://",
    "gs://",
    "gcs://",
    "az://",
    "abfs://",
    "http://",
    "https://",
)


def _is_remote(value: str) -> bool:
    return value.startswith(_REMOTE_PREFIXES)


def validate_format_version(version: int) -> None:
    if version > CURRENT_FORMAT_VERSION:
        raise ValueError(
            f"Repository format version {version} is newer than this version of "
            f"reflake supports (max {CURRENT_FORMAT_VERSION}); upgrade reflake."
        )
    if version < MIN_SUPPORTED_FORMAT_VERSION:
        raise ValueError(
            f"Repository format version {version} is no longer supported "
            f"(minimum {MIN_SUPPORTED_FORMAT_VERSION}). Recreate the repository."
        )


# ── Shared repository policy (``repo.json`` in object store) ──────────────


class RepoFormat(msgspec.Struct):
    format_version: int = CURRENT_FORMAT_VERSION
    default_branch: str = "main"
    identity: str = "content"

    def __post_init__(self) -> None:
        validate_format_version(self.format_version)
        if self.identity not in ("content", "pointer"):
            raise ValueError("identity must be one of: content, pointer")
        validate_branch_name(self.default_branch)

    def to_json(self) -> bytes:
        return msgspec.json.encode(self) + b"\n"

    @classmethod
    def parse(cls, payload: bytes) -> RepoFormat:
        try:
            return msgspec.json.decode(payload, type=cls)
        except (msgspec.DecodeError, ValueError) as exc:
            raise ValueError(f"Malformed {REPO_FORMAT_KEY}: {exc}") from exc


# ── Local client configuration (``.reflake/config.json``) ─────────────────


class ReflakeConfig(msgspec.Struct):
    """Client-local overrides only (shared policy lives in ``repo.json``)."""

    remote_url: str | None = None
    promisor_url: str | None = None
    endpoint_url: str | None = None
    gc_grace_seconds: int = DEFAULT_GC_GRACE_SECONDS
    stat_cache: bool = True

    def __post_init__(self) -> None:
        if self.gc_grace_seconds < 0:
            raise ValueError("gc_grace_seconds cannot be negative")
        if self.remote_url is not None and not _is_remote(self.remote_url):
            raise ValueError(
                f"remote_url must be a remote object-store URI: {self.remote_url}"
            )
        if self.promisor_url is not None and not self.promisor_url.strip():
            raise ValueError("promisor_url cannot be empty")

    @property
    def backend(self) -> str:
        return "remote" if self.remote_url else "local"

    @staticmethod
    def load(root: str | Path) -> ReflakeConfig | None:
        path = Path(root).resolve() / ".reflake" / CONFIG_FILENAME
        if not path.exists():
            return None
        return msgspec.json.decode(path.read_text("utf-8"), type=ReflakeConfig)

    def save(self, root: str | Path) -> Path:
        path = Path(root).resolve() / ".reflake" / CONFIG_FILENAME
        atomic_write_bytes(path, msgspec.json.encode(self) + b"\n")
        return path


class StatCache:
    """Client-local ``(path -> size, mtime_ns, blake3)`` cache for O(changes) I/O."""

    def __init__(
        self,
        path: Path,
        entries: dict[str, tuple[int, int, str]] | None = None,
        *,
        barrier_ns: int = 0,
    ) -> None:
        self.path = path
        self._entries: dict[str, tuple[int, int, str]] = entries or {}
        self._barrier_ns = barrier_ns
        self._dirty = False

    @classmethod
    def load(cls, client_dir: Path) -> StatCache:
        cache_path = client_dir / "cache" / "stat-cache.json"
        if not cache_path.is_file():
            return cls(cache_path)
        try:
            barrier_ns = cache_path.stat().st_mtime_ns
            raw = msgspec.json.decode(cache_path.read_bytes())
        except (OSError, msgspec.DecodeError, ValueError):
            return cls(cache_path)
        if not isinstance(raw, dict):
            return cls(cache_path)
        parsed: dict[str, tuple[int, int, str]] = {}
        for key, value in raw.items():
            if (
                isinstance(key, str)
                and isinstance(value, list)
                and len(value) == 3
                and isinstance(value[0], int)
                and isinstance(value[1], int)
                and isinstance(value[2], str)
            ):
                parsed[key] = (value[0], value[1], value[2])
        return cls(cache_path, parsed, barrier_ns=barrier_ns)

    def lookup(self, rel_path: str, size: int, mtime_ns: int) -> str | None:
        if self._barrier_ns and mtime_ns >= self._barrier_ns:
            return None
        hit = self._entries.get(rel_path)
        if hit is not None and hit[0] == size and hit[1] == mtime_ns:
            return hit[2]
        return None

    def record(self, rel_path: str, size: int, mtime_ns: int, digest: str) -> None:
        entry = (size, mtime_ns, digest)
        if self._entries.get(rel_path) != entry:
            self._entries[rel_path] = entry
            self._dirty = True

    def save(self) -> None:
        if not self._dirty:
            return
        try:
            atomic_write_bytes(self.path, msgspec.json.encode(self._entries))
            self._barrier_ns = self.path.stat().st_mtime_ns
            self._dirty = False
        except OSError:
            pass


# ── On-disk / object-store key layout ─────────────────────────────────────


@dataclass(frozen=True)
class ReflakeLayout:
    root: Path
    reflake_dir: Path
    blobs_dir: Path
    commits_dir: Path
    trees_dir: Path
    refs_dir: Path
    heads_dir: Path
    tags_dir: Path

    @classmethod
    def initialize(cls, root: str | Path, *, create_dirs: bool = True) -> ReflakeLayout:
        root_path = Path(root).resolve()
        rd = root_path / ".reflake"
        layout = cls(
            root=root_path,
            reflake_dir=rd,
            blobs_dir=rd / "blobs",
            commits_dir=rd / "commits",
            trees_dir=rd / "trees",
            refs_dir=rd / "refs",
            heads_dir=rd / "refs" / "heads",
            tags_dir=rd / "refs" / "tags",
        )
        if create_dirs:
            for path in (
                layout.blobs_dir,
                layout.commits_dir,
                layout.trees_dir,
                layout.refs_dir,
                layout.heads_dir,
                layout.tags_dir,
            ):
                path.mkdir(parents=True, exist_ok=True)
        return layout


def ref_relative_key(namespace: str, name: str | None) -> str:
    return f"refs/{namespace}/" + (name or "")


def object_relative_key(kind: RepositoryObjectKind, object_id: str) -> str:
    """Single source of truth for an object's key relative to the store root."""
    match kind, object_id:
        case "blob", "":
            return "blobs/"
        case "tree", "":
            return "trees/"
        case "commit", "":
            return "commits/"
        case "ref", "":
            return ref_relative_key("heads", None)
        case "blob", oid:
            return f"blobs/{oid[:2]}/{oid[2:]}"
        case "commit", oid:
            return f"commits/{oid}.json"
        case "tree", oid:
            return f"trees/{oid}"
        case "ref", oid:
            return ref_relative_key("heads", oid)
        case _:
            raise ValueError(f"Unsupported object kind: {kind}")


# ── Local client state (HEAD, reflog, partial-pull markers) ───────────────


class LocalClientState:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).resolve()
        self.reflake_dir = self.root / ".reflake"
        self.refs_dir = self.reflake_dir / "refs"
        self.partial_dir = self.reflake_dir / "state" / "partial"
        self.reflog_dir = self.reflake_dir / "reflog"
        self.head_path = self.refs_dir / "HEAD"
        for path in (self.refs_dir, self.partial_dir, self.reflog_dir):
            path.mkdir(parents=True, exist_ok=True)

    def ensure_current_branch(self, default_branch: str) -> None:
        default_branch = validate_branch_name(default_branch)
        if not self.head_path.exists():
            self.set_current_branch(default_branch)

    def current_branch(self) -> str:
        content = self.head_path.read_text(encoding="utf-8").strip()
        if not content.startswith("refs/heads/"):
            raise ValueError("HEAD must be a symbolic ref under refs/heads/")
        return validate_branch_name(content.removeprefix("refs/heads/"))

    def set_current_branch(self, branch: str) -> None:
        atomic_write_text(
            self.head_path, f"refs/heads/{validate_branch_name(branch)}\n"
        )

    def append_reflog(
        self,
        branch: str,
        old_commit: str | None,
        new_commit: str | None,
        operation: str,
    ) -> None:
        path = self.reflog_dir / f"{branch}.log"
        old = old_commit or "0" * 64
        new = new_commit or "0" * 64
        ts = datetime.now(UTC).isoformat()
        with path.open("a", encoding="utf-8") as handle:
            handle.write(f"{old} {new} {operation} {ts}\n")

    def iter_reflog(self, branch: str) -> Iterator[str]:
        path = self.reflog_dir / f"{branch}.log"
        if not path.exists():
            return
        for raw in reversed(path.read_text(encoding="utf-8").splitlines()):
            if raw.strip():
                yield raw

    def iter_reflog_commit_ids(self) -> Iterator[str]:
        if not self.reflog_dir.is_dir():
            return
        zero = "0" * 64
        for path in sorted(self.reflog_dir.glob("*.log")):
            try:
                lines = path.read_text(encoding="utf-8").splitlines()
            except OSError:
                continue
            for line in lines:
                parts = line.split(" ", 3)
                if len(parts) < 3:
                    continue
                for cid in parts[:2]:
                    if cid and cid != zero:
                        yield cid

    def mark_partial(self, branch: str) -> None:
        atomic_write_text(self.partial_dir / f"{branch}.json", "{}\n")

    def clear_partial(self, branch: str) -> None:
        (self.partial_dir / f"{branch}.json").unlink(missing_ok=True)

    def is_partial(self, branch: str) -> bool:
        return (self.partial_dir / f"{branch}.json").exists()
