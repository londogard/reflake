"""Domain errors (5 crisp classes), result dataclasses, and the tree Entry codec."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Literal

import msgspec

RepositoryObjectKind = Literal["blob", "commit", "ref", "tree"]

KIND_BLOB = "b"
KIND_META = "m"
KIND_TREE = "t"
KIND_SHARD = "s"

LEAF_KINDS = frozenset({KIND_BLOB, KIND_META})
SUBTREE_KINDS = frozenset({KIND_TREE, KIND_SHARD})
SUPPORTED_KINDS = frozenset({KIND_TREE, KIND_SHARD, KIND_BLOB, KIND_META})

_HEX_CHARS = frozenset("0123456789abcdef")


def is_hex_digest(value: str) -> bool:
    return len(value) == 64 and all(ch in _HEX_CHARS for ch in value)


# ── Exceptions (5 crisp domain classes) ───────────────────────────────────


class ReflakeError(ValueError):
    """Base exception for all Reflake domain errors."""


class ConflictError(ReflakeError):
    """Retryable concurrency or history conflict (CAS race, non-FF, merge conflict)."""

    def __init__(
        self,
        message: str,
        *,
        branch: str | None = None,
        operation: str | None = None,
        expected: str | None = None,
        current: str | None = None,
        paths: list[str] | None = None,
    ) -> None:
        super().__init__(message)
        self.branch = branch
        self.operation = operation
        self.expected = expected
        self.current = current
        self.paths = paths or []


class NotFoundError(ReflakeError):
    """Missing repository, ref, unborn branch, commit, object, or source."""


class IntegrityError(ReflakeError):
    """Hash mismatch or corrupt commit / tree / entry payload."""


class StorageError(ReflakeError):
    """Unrecoverable object-storage transport or permission failure."""


# ── Result & domain models ────────────────────────────────────────────────


@dataclass(frozen=True)
class BranchRefState:
    branch: str
    commit_id: str | None


@dataclass(frozen=True)
class CommitObject:
    id: str
    message: str
    tree: str
    parents: tuple[str, ...] = ()
    created_at: str = ""
    generation: int | None = None
    author: str | None = None
    metadata: dict[str, str] = field(default_factory=dict)

    @property
    def first_parent(self) -> str | None:
        return self.parents[0] if self.parents else None


@dataclass(frozen=True)
class CommitStats:
    added: int
    removed: int
    modified: int
    parent_commit_id: str | None
    tree: str

    @property
    def total(self) -> int:
        return self.added + self.removed + self.modified


class CommitId(str):
    """A commit id (plain ``str``) carrying its change summary."""

    stats: CommitStats

    def __new__(cls, value: str, stats: CommitStats) -> CommitId:
        instance = super().__new__(cls, value)
        instance.stats = stats
        return instance


@dataclass(frozen=True)
class DiffEntry:
    path: str
    change: str
    before_hash: str | None
    after_hash: str | None
    before_size: int | None
    after_size: int | None


@dataclass(frozen=True)
class WorktreeStatus:
    ref: str
    added: list[str] = field(default_factory=list)
    modified: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    skipped_symlinks: list[str] = field(default_factory=list)

    @property
    def clean(self) -> bool:
        return not (self.added or self.modified or self.removed)


@dataclass(frozen=True)
class GcResult:
    reachable_commits: int
    reachable_trees: int
    reachable_blobs: int
    orphan_commits: int
    orphan_trees: int
    orphan_blobs: int
    pruned: bool
    skipped_young: int = 0


@dataclass(frozen=True)
class FsckResult:
    refs: int
    commits: int
    trees: int
    leaves: int
    blobs: int
    pointer_entries: int
    missing_objects: list[str] = field(default_factory=list)
    corrupt_objects: list[str] = field(default_factory=list)
    verified_blobs: int = 0
    corrupt_blobs: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not (self.missing_objects or self.corrupt_objects or self.corrupt_blobs)


@dataclass(frozen=True)
class VerifyResult:
    commit_id: str
    verified_entries: int
    candidate_entries: int
    total_entries: int
    created_commit: bool
    dry_run: bool
    drifted_paths: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class MergeResult:
    source_ref: str
    target_ref: str
    commit_id: str
    updated: bool


@dataclass(frozen=True)
class ResetResult:
    ref: str
    commit_id: str
    previous_commit_id: str | None
    updated: bool


@dataclass(frozen=True)
class SquashResult:
    ref: str
    commit_id: str
    previous_commit_id: str
    base_commit_id: str


@dataclass(frozen=True)
class RemoveResult:
    ref: str
    commit_id: str
    removed_paths: list[str]


@dataclass(frozen=True)
class MoveResult:
    ref: str
    commit_id: str
    source_path: str
    destination_path: str
    moved_paths: list[str]


@dataclass(frozen=True)
class SyncResult:
    remote_uri: str
    ref: str
    commit_id: str
    commits: int
    blobs: int
    updated: bool


# ── Unified Tree Entry model & JSONL codec ────────────────────────────────


def _validate_entry_path(path: str) -> None:
    if not path or path.startswith("/") or path.endswith("/"):
        raise ValueError("Entry path must be a normalized relative path")
    if "\\" in path or "//" in path:
        raise ValueError("Entry path must use normalized POSIX separators")
    for part in path.split("/"):
        if part in ("", ".", ".."):
            raise ValueError("Entry path must be a normalized relative path")


def matches_logical_path(entry_path: str, logical_path: str) -> bool:
    """Component-aware match: ``a/b`` matches ``a/b`` and ``a/b/c`` only."""
    return entry_path == logical_path or entry_path.startswith(f"{logical_path}/")


@dataclass(frozen=True)
class Entry:
    """One addressable node: subtree/shard pointer or content/pointer leaf.

    Serialized as a compact positional JSON array:
        ["b", name, hash, size]                      # blob-backed file
        ["m", name, hash, size, source_uri]          # external pointer
        ["m", name, hash, size, source_uri, etag]    # pointer + version marker
        ["t", name, hash]                            # subdirectory node
        ["s", bucket, hash]                          # fixed hash-bucket (00..ff)
    """

    path: str
    kind: str
    hash: str
    size: int = 0
    source_uri: str | None = None
    source_etag: str | None = None

    def __post_init__(self) -> None:
        _validate_entry_path(self.path)
        if self.kind not in SUPPORTED_KINDS:
            raise ValueError(f"Unsupported entry kind: {self.kind}")
        if not is_hex_digest(self.hash):
            raise ValueError("Entry hash must be a 64-character hex digest")
        if self.size < 0:
            raise ValueError("Entry size cannot be negative")
        if self.kind in SUBTREE_KINDS:
            if self.size or self.source_uri or self.source_etag:
                raise ValueError("Subtree entries only carry a path and hash")
            return
        if self.kind == KIND_BLOB:
            if self.source_uri is not None or self.source_etag is not None:
                raise ValueError("Blob-backed entries cannot carry source metadata")
        else:
            if not self.source_uri or not self.source_uri.strip():
                raise ValueError("Pointer entries must carry a non-empty source_uri")
            if self.source_etag is not None and not self.source_etag.strip():
                raise ValueError("Entry source_etag cannot be empty")

    @property
    def is_subtree(self) -> bool:
        return self.kind in SUBTREE_KINDS

    @property
    def is_leaf(self) -> bool:
        return not self.is_subtree

    @property
    def identity_mode(self) -> str | None:
        if self.kind in SUBTREE_KINDS:
            return None
        return "content" if self.kind == KIND_BLOB else "pointer"

    @property
    def blob_hash(self) -> str | None:
        return self.hash if self.kind == KIND_BLOB else None

    def serialize(self) -> str:
        if self.kind in SUBTREE_KINDS:
            return subtree_line(self.kind, self.path, self.hash)
        payload: list[object] = [self.kind, self.path, self.hash, self.size]
        if self.kind == KIND_META:
            payload.append(self.source_uri)
            if self.source_etag is not None:
                payload.append(self.source_etag)
        return msgspec.json.encode(payload).decode("utf-8")

    @staticmethod
    def parse(line: str | bytes) -> Entry:
        try:
            payload = msgspec.json.decode(line)
        except (msgspec.DecodeError, ValueError) as error:
            raise IntegrityError("Corrupt entry payload") from error
        if not isinstance(payload, list) or not payload:
            raise ValueError("Entry payload must be a JSON array")
        kind = str(payload[0])
        if kind not in SUPPORTED_KINDS:
            raise ValueError(f"Unsupported entry kind: {kind}")
        if kind in SUBTREE_KINDS:
            if len(payload) != 3:
                raise ValueError("Subtree entry payload must have 3 fields")
            return Entry(path=str(payload[1]), kind=kind, hash=str(payload[2]))
        return _entry_from_leaf_payload(payload)

    @staticmethod
    def with_identity(
        path: str,
        hash_value: str,
        size: int,
        identity_mode: str,
        *,
        source_uri: str | None = None,
        source_etag: str | None = None,
    ) -> Entry:
        return Entry(
            path=path,
            kind=leaf_kind_for(identity_mode),
            hash=hash_value,
            size=size,
            source_uri=source_uri if identity_mode == "pointer" else None,
            source_etag=source_etag if identity_mode == "pointer" else None,
        )


def leaf_kind_for(identity_mode: str) -> str:
    match identity_mode:
        case "content":
            return KIND_BLOB
        case "pointer":
            return KIND_META
        case _:
            raise ValueError("identity_mode must be one of: content, pointer")


def subtree_line(kind: str, name: str, hash_value: str) -> str:
    return msgspec.json.encode([kind, name, hash_value]).decode("utf-8")


def entry_to_leaf_line(entry: Entry) -> str:
    return replace(entry, path=entry.path.rsplit("/", 1)[-1]).serialize()


def _entry_from_leaf_payload(payload: list[Any]) -> Entry:
    kind = str(payload[0])
    source_uri: str | None = None
    source_etag: str | None = None
    match [kind, *payload[1:]]:
        case ["b", path, digest, size]:
            pass
        case ["m", path, digest, size, raw_uri]:
            source_uri = str(raw_uri)
        case ["m", path, digest, size, raw_uri, raw_etag]:
            source_uri = str(raw_uri)
            source_etag = None if raw_etag is None else str(raw_etag)
        case _:
            raise ValueError(f"Leaf entry payload has an unsupported shape: {kind}")
    return Entry(
        path=str(path),
        kind=kind,
        hash=str(digest),
        size=int(size),
        source_uri=source_uri,
        source_etag=source_etag,
    )


def decode_leaf(line: str | bytes) -> Entry:
    entry = Entry.parse(line)
    if entry.is_subtree:
        raise ValueError("Expected a leaf entry payload, found a subtree pointer")
    return entry
