"""Shared utilities: atomic fs, hashing, bounded I/O, ignore/walk, paths, and DAG."""

from __future__ import annotations

import heapq
import importlib
import os
import re
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any, BinaryIO, TypeVar

import msgspec
from blake3 import blake3

from .models import CommitObject, Entry, RepositoryObjectKind

if TYPE_CHECKING:
    from .storage import ObjectStore

T = TypeVar("T")
R = TypeVar("R")

DEFAULT_CHUNK_SIZE = 1024 * 1024
_MMAP_HASH_THRESHOLD = 64 * 1024
DEFAULT_IO_WORKERS = min(16, max(4, (os.cpu_count() or 4) * 4))
EXISTENCE_PROBE_THRESHOLD = 64

DEFAULT_IGNORE_PATTERNS: tuple[str, ...] = (".reflake/", ".git/")
IGNORE_FILENAME = ".reflakeignore"

_FORBIDDEN_REF_CHARS = frozenset('/\\:*?"<>| ~^')
CommitReader = Callable[[str], CommitObject]


# ── Optional dependency loader ────────────────────────────────────────────


def require_extra(module: str, *, extra: str, feature: str) -> Any:
    """Import an optional dependency, raising an actionable error when absent."""
    try:
        return importlib.import_module(module)
    except ModuleNotFoundError as exc:
        if exc.name != module.split(".", 1)[0]:
            raise
        raise ModuleNotFoundError(
            f"{feature} needs the optional dependency '{module}'. "
            f"Install it with: pip install 'reflake[{extra}]'"
        ) from exc


# ── Atomic filesystem writes ──────────────────────────────────────────────


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    """Write *payload* to *path* atomically via a same-directory temp file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path: Path | None = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
            temp_path = Path(temp.name)
            temp.write(payload)
            temp.flush()
            os.fsync(temp.fileno())
        temp_path.replace(path)
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


def atomic_write_text(path: Path, content: str) -> None:
    atomic_write_bytes(path, content.encode("utf-8"))


# ── Hashing ───────────────────────────────────────────────────────────────


def format_bytes(num_bytes: int, *, signed: bool = False) -> str:
    """Format a byte count using human-readable binary units (KiB, MiB, GiB, TiB)."""
    sign = ""
    if signed:
        sign = "+" if num_bytes > 0 else ("-" if num_bytes < 0 else "")
    elif num_bytes < 0:
        sign = "-"
    value = float(abs(num_bytes))
    if value < 1024:
        return f"{sign}{int(value)} B"
    for unit in ("KiB", "MiB", "GiB", "TiB", "PiB"):
        value /= 1024.0
        if value < 1024.0 or unit == "PiB":
            return f"{sign}{value:.1f} {unit}"
    return f"{sign}{value:.1f} PiB"


def blake3_digest_stream(
    stream: BinaryIO, *, chunk_size: int = DEFAULT_CHUNK_SIZE
) -> str:
    hasher = blake3()
    while chunk := stream.read(chunk_size):
        hasher.update(chunk)
    return hasher.hexdigest()


def blake3_digest_file(
    path: str | Path, *, chunk_size: int = DEFAULT_CHUNK_SIZE
) -> str:
    file_path = Path(path)
    try:
        if file_path.stat().st_size >= _MMAP_HASH_THRESHOLD:
            hasher = blake3()
            hasher.update_mmap(file_path)
            return hasher.hexdigest()
    except (OSError, ValueError, BufferError):
        pass
    with file_path.open("rb") as handle:
        return blake3_digest_stream(handle, chunk_size=chunk_size)


def commit_content_id(
    *,
    message: str,
    tree: str,
    parents: Iterable[str],
    author: str | None = None,
    metadata: dict[str, str] | None = None,
) -> str:
    """Deterministic commit id hashing only content (never timestamps)."""
    body: dict[str, Any] = {
        "message": message,
        "tree": tree,
        "parents": [str(p) for p in parents],
    }
    if author:
        body["author"] = author
    if metadata:
        body["metadata"] = {str(k): str(v) for k, v in sorted(metadata.items())}
    canonical = msgspec.json.encode(body, order="deterministic")
    return blake3(canonical).hexdigest()


def pointer_identity(*, size: int, marker: str | None) -> str:
    """Revision identity for a pointer (external) entry."""
    return blake3(f"{marker or 'size'}\n{size}".encode()).hexdigest()


# ── Bounded concurrency for object I/O ────────────────────────────────────


def _iter_bounded(
    function: Callable[[T], R], items: Iterable[T], *, workers: int
) -> Iterator[R]:
    iterator = iter(items)
    try:
        first = next(iterator)
    except StopIteration:
        return
    if workers < 2:
        yield function(first)
        for item in iterator:
            yield function(item)
        return
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending: deque[Future[R]] = deque([pool.submit(function, first)])
        for item in iterator:
            if len(pending) >= workers:
                yield pending.popleft().result()
            pending.append(pool.submit(function, item))
        while pending:
            yield pending.popleft().result()


def map_bounded(
    function: Callable[[T], R], items: Iterable[T], *, workers: int | None = None
) -> list[R]:
    return list(_iter_bounded(function, items, workers=workers or DEFAULT_IO_WORKERS))


def run_bounded(
    function: Callable[[T], None], items: Iterable[T], *, workers: int | None = None
) -> int:
    return sum(
        1 for _ in _iter_bounded(function, items, workers=workers or DEFAULT_IO_WORKERS)
    )


# ── Ignore rules & deterministic worktree walk ────────────────────────────


def _translate_glob(pattern: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(pattern):
        ch = pattern[i]
        if ch == "*":
            if i + 1 < len(pattern) and pattern[i + 1] == "*":
                i += 1
                if i + 1 < len(pattern) and pattern[i + 1] == "/":
                    out.append("(?:.*/)?")
                    i += 1
                else:
                    out.append(".*")
            else:
                out.append("[^/]*")
        elif ch == "?":
            out.append("[^/]")
        elif ch == "[":
            end = pattern.find("]", i + 1)
            if end == -1:
                out.append(re.escape(ch))
            else:
                inner = pattern[i + 1 : end].replace("\\", "\\\\")
                if inner.startswith("!"):
                    inner = "^" + inner[1:]
                out.append(f"[{inner}]")
                i = end
        else:
            out.append(re.escape(ch))
        i += 1
    return "".join(out)


class IgnoreRules:
    """Gitignore-style rules for ``.reflakeignore`` plus built-in defaults."""

    def __init__(self, patterns: tuple[str, ...] | list[str]) -> None:
        self._rules: list[tuple[bool, bool, re.Pattern[str]]] = []
        for raw in patterns:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            negated = line.startswith("!")
            if negated:
                line = line[1:].strip()
                if not line:
                    continue
            dir_only = line.endswith("/")
            line = line.rstrip("/")
            if not line:
                continue
            anchored = line.startswith("/") or "/" in line
            line = line.lstrip("/")
            body = _translate_glob(line)
            expr = f"^{body}$" if anchored else f"(?:^|/){body}$"
            self._rules.append((negated, dir_only, re.compile(expr)))

    @classmethod
    def load(cls, tree_root: str | Path) -> IgnoreRules:
        patterns = list(DEFAULT_IGNORE_PATTERNS)
        path = Path(tree_root) / IGNORE_FILENAME
        try:
            if path.is_file():
                patterns.extend(path.read_text(encoding="utf-8").splitlines())
        except OSError:
            pass
        return cls(patterns)

    def ignores(self, relative_path: str, *, is_dir: bool) -> bool:
        ignored = False
        for negated, dir_only, pattern in self._rules:
            if dir_only and not is_dir:
                continue
            if pattern.search(relative_path) is not None:
                ignored = not negated
        return ignored

    def ignores_path(self, relative_path: str) -> bool:
        if self.ignores(relative_path, is_dir=False):
            return True
        parts = relative_path.split("/")
        return any(
            self.ignores("/".join(parts[:idx]), is_dir=True)
            for idx in range(1, len(parts))
        )


@dataclass(frozen=True)
class FileEntry:
    path: Path
    relative_path: str
    size: int
    mtime_ns: int


def walk_files(
    root: str | Path,
    *,
    ignore: IgnoreRules | None = None,
    rel_prefix: str = "",
    skipped: list[str] | None = None,
) -> Iterator[FileEntry]:
    """Yield files under *root* in sorted order, skipping ignored paths & symlinks."""
    root_path = Path(root).resolve()
    rules = ignore if ignore is not None else IgnoreRules.load(root_path)

    def iter_dir(path: Path, rel_parts: tuple[str, ...]) -> Iterator[FileEntry]:
        try:
            entries = sorted(os.scandir(path), key=lambda entry: entry.name)
        except PermissionError:
            return
        for entry in entries:
            parts = rel_parts + (entry.name,)
            joined = "/".join(parts)
            full = f"{rel_prefix}/{joined}" if rel_prefix else joined
            if entry.is_dir(follow_symlinks=False):
                if not rules.ignores(full, is_dir=True):
                    yield from iter_dir(Path(entry.path), parts)
            elif entry.is_file(follow_symlinks=False):
                if not rules.ignores(full, is_dir=False):
                    stat = entry.stat()
                    yield FileEntry(
                        path=Path(entry.path),
                        relative_path=full,
                        size=stat.st_size,
                        mtime_ns=stat.st_mtime_ns,
                    )
            elif entry.is_symlink() and skipped is not None:
                skipped.append(full)

    yield from iter_dir(root_path, ())


# ── Path, ref, and DAG helpers ────────────────────────────────────────────


def validate_no_binary(token: str, *, context: str = "") -> None:
    prefix = f"{context}: " if context else ""
    if "\x00" in token:
        raise ValueError(f"{prefix}Path contains null bytes")
    if any(0 < ord(ch) < 32 for ch in token):
        raise ValueError(f"{prefix}Path contains control characters")


def _validate_ref_name(name: str, *, label: str) -> str:
    value = name.strip()
    validate_no_binary(value)
    if not value:
        raise ValueError(f"{label} name cannot be empty")
    if value in (".", "..") or ".." in value:
        raise ValueError(f"{label} name contains invalid dots")
    if value.startswith((".", "-")):
        raise ValueError(f"{label} name cannot start with '.' or '-'")
    if any(char in _FORBIDDEN_REF_CHARS for char in value):
        raise ValueError(
            f"{label} name contains an invalid character (flat names only)"
        )
    if value.endswith(".lock"):
        raise ValueError(f"{label} name cannot end with '.lock'")
    return value


def validate_branch_name(branch: str) -> str:
    return _validate_ref_name(branch, label="Branch")


def validate_tag_name(tag: str) -> str:
    return _validate_ref_name(tag, label="Tag")


_ANCESTRY_SPEC_RE = re.compile(r"^([^~^]+)((?:~[0-9]*|\^[0-9]*)*)$")
_ANCESTRY_STEP_RE = re.compile(r"([~^])([0-9]*)")


def parse_ref_spec(spec: str) -> tuple[str, list[tuple[str, int]]]:
    """Split a ref spec like ``main~2^2`` into ``('main', [('~', 2), ('^', 2)])``."""
    value = spec.strip()
    validate_no_binary(value)
    if not value:
        raise ValueError("Ref specification cannot be empty")
    m = _ANCESTRY_SPEC_RE.match(value)
    if m is None:
        raise ValueError(f"Invalid ref specification: {spec!r}")
    base, raw_ops = m.group(1), m.group(2)
    if base != "HEAD":
        _validate_ref_name(base, label="Ref")
    steps: list[tuple[str, int]] = []
    for op_match in _ANCESTRY_STEP_RE.finditer(raw_ops):
        op, num = op_match.group(1), op_match.group(2)
        count = int(num) if num else 1
        steps.append((op, count))
    return base, steps


def normalize_repository_path(path: str) -> str:
    value = path.strip()
    validate_no_binary(value)
    if not value:
        raise ValueError("Path cannot be empty")
    if value.startswith("/"):
        raise ValueError("Path cannot be absolute")
    stripped = value.rstrip("/")
    if not stripped:
        raise ValueError("Path cannot be empty")
    parts = stripped.split("/")
    for part in parts:
        if part in (".", ".."):
            raise ValueError("Path cannot traverse directories")
        if part == "":
            raise ValueError("Path contains empty components")
    return "/".join(parts)


def normalize_remote_import_path(*, key: str, prefix: str, size: int) -> str | None:
    clean_prefix = prefix.strip("/")
    clean_key = key.lstrip("/")
    if clean_key.endswith("/") and size == 0:
        return None
    if clean_prefix and clean_key.startswith(f"{clean_prefix}/"):
        relative = clean_key[len(clean_prefix) + 1 :]
    elif clean_prefix and clean_key == clean_prefix:
        return None
    else:
        relative = clean_key
    if not relative:
        return None
    return normalize_repository_path(relative)


def move_logical_path(
    logical_path: str, *, source_path: str, destination_path: str
) -> str:
    if logical_path == source_path:
        return destination_path
    return f"{destination_path}{logical_path[len(source_path) :]}"


def relocate_manifest_entry(entry: Entry, destination_path: str) -> Entry:
    return replace(entry, path=destination_path)


def missing_object_ids(
    store: ObjectStore,
    kind: RepositoryObjectKind,
    object_ids: set[str],
    *,
    threshold: int = EXISTENCE_PROBE_THRESHOLD,
) -> set[str]:
    """Return *object_ids* absent from *store* (probes below threshold, lists above)."""
    if not object_ids:
        return set()
    if len(object_ids) <= threshold:
        if len(object_ids) == 1:
            oid = next(iter(object_ids))
            return set() if store.object_exists(kind, oid) else {oid}
        items = list(object_ids)
        present_flags = map_bounded(lambda oid: store.object_exists(kind, oid), items)
        return {oid for oid, ok in zip(items, present_flags, strict=True) if not ok}
    present = {oid for oid in store.iter_object_ids(kind) if oid in object_ids}
    return object_ids - present


class GenerationProvider:
    """Stored commit generations where available, DAG-derived ones when absent."""

    def __init__(self, read_commit: Callable[[str], CommitObject | None]) -> None:
        self._read = read_commit
        self._memo: dict[str, int] = {}

    def of(self, commit_id: str) -> int:
        if (cached := self._memo.get(commit_id)) is not None:
            return cached
        commit = self._read(commit_id)
        if commit is None:
            self._memo[commit_id] = 0
            return 0
        generation = commit.generation
        if generation is None:
            parent_gens = [self.of(parent) for parent in commit.parents]
            generation = 1 + max(parent_gens) if parent_gens else 0
        self._memo[commit_id] = generation
        return generation


def is_ancestor_commit(
    ancestor: str,
    descendant: str,
    *,
    read_commit: Callable[[str], CommitObject | None],
) -> bool:
    """True when *ancestor* is reachable from *descendant* (merge-aware)."""
    if ancestor == descendant:
        return True
    generations = GenerationProvider(read_commit)
    target_gen = generations.of(ancestor) if read_commit(ancestor) is not None else -1
    seen = {descendant}
    stack = [descendant]
    while stack:
        commit_id = stack.pop()
        if commit_id == ancestor:
            return True
        commit = read_commit(commit_id)
        if commit is None:
            continue
        if 0 < generations.of(commit_id) <= target_gen:
            continue
        for parent_id in commit.parents:
            if parent_id not in seen:
                seen.add(parent_id)
                stack.append(parent_id)
    return False


def merge_base_commit(
    commit_a: str, commit_b: str, *, read_commit: CommitReader
) -> CommitObject | None:
    """Best common ancestor of two commits (highest generation), or ``None``."""
    if commit_a == commit_b:
        return read_commit(commit_a)

    flag_a, flag_b = 1, 2
    marked: dict[str, int] = {}
    heap: list[tuple[int, str]] = []
    generations = GenerationProvider(read_commit)

    def visit(commit_id: str, flag: int) -> None:
        previous = marked.get(commit_id, 0)
        combined = previous | flag
        if combined == previous:
            return
        marked[commit_id] = combined
        heapq.heappush(heap, (-generations.of(commit_id), commit_id))

    visit(commit_a, flag_a)
    visit(commit_b, flag_b)

    while heap:
        _, commit_id = heapq.heappop(heap)
        if marked[commit_id] == flag_a | flag_b:
            return read_commit(commit_id)
        for parent_id in read_commit(commit_id).parents:
            visit(parent_id, marked[commit_id])
    return None
