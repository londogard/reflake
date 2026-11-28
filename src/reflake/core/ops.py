"""Repository operations: status, verify/promote, restore, GC, fsck, worktree."""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Container, Iterator
from contextlib import ExitStack
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import time_ns
from typing import TYPE_CHECKING, Any

from blake3 import blake3

from .config import DEFAULT_GC_GRACE_SECONDS, ReflakeConfig
from .models import (
    KIND_BLOB,
    Entry,
    FsckResult,
    GcResult,
    IntegrityError,
    NotFoundError,
    RepositoryObjectKind,
    StorageError,
    VerifyResult,
    WorktreeStatus,
)
from .storage import (
    ObjectStore,
    describe_source_uri,
    is_remote_uri,
    open_source_uri,
)
from .tree import parse_tree_object
from .utils import (
    DEFAULT_CHUNK_SIZE,
    FileEntry,
    IgnoreRules,
    blake3_digest_file,
    blake3_digest_stream,
    map_bounded,
    missing_object_ids,
    normalize_repository_path,
    pointer_identity,
    validate_branch_name,
    walk_files,
)

if TYPE_CHECKING:
    from .repository import ReflakeRepository

_DELETE_BATCH_SIZE = 1000


# ── Worktree helpers ──────────────────────────────────────────────────────


def validate_move_endpoints(
    repo: ReflakeRepository,
    base_tree: str,
    source_path: str,
    destination_path: str,
    *,
    lookup: Callable[[str], Entry | None] | None = None,
) -> tuple[str, str]:
    source = normalize_repository_path(source_path)
    destination = normalize_repository_path(destination_path)
    if source == destination:
        raise ValueError("Source and destination paths must differ")
    if destination.startswith(f"{source}/"):
        raise ValueError("Cannot move a path into itself")
    lookup_fn = lookup or (lambda p: repo.store.lookup_entry(base_tree, p))
    prefix = ""
    for part in destination.split("/")[:-1]:
        prefix = f"{prefix}/{part}" if prefix else part
        entry = lookup_fn(prefix)
        if entry is not None and entry.is_leaf:
            raise ValueError(
                f"Destination parent is a file: '{prefix}'; remove or move it first"
            )
    return source, destination


def drop_from_worktree(repo: ReflakeRepository, normalized_paths: list[str]) -> None:
    for path in sorted(normalized_paths, key=len, reverse=True):
        target = repo.root / path
        if target.is_dir() and not target.is_symlink():
            shutil.rmtree(target, ignore_errors=True)
        elif target.exists() or target.is_symlink():
            target.unlink(missing_ok=True)


def move_in_worktree(repo: ReflakeRepository, source: str, destination: str) -> None:
    src, dst = repo.root / source, repo.root / destination
    if not src.exists() or dst.exists():
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(src), str(dst))


# ── Status ────────────────────────────────────────────────────────────────


def repo_status(repo: ReflakeRepository, *, ref: str | None = None) -> WorktreeStatus:
    """Compare local worktree against *ref* (branch, tag, or commit) in sorted order."""
    target = (ref or repo.current_branch()).strip()
    if not target:
        raise NotFoundError("Unknown branch, tag, or commit: ''")
    try:
        branch_name: str | None = validate_branch_name(target)
    except ValueError:
        branch_name = None

    head_commit: str | None = None
    if branch_name is not None:
        branch_ref = repo.store.read_branch_ref(branch_name)
        if branch_ref is not None:
            head_commit = branch_ref.commit_id
        elif ref is not None:
            head_commit = repo.resolve_ref(target)
    else:
        head_commit = repo.resolve_ref(target)

    tree_entries: Iterator[Entry] = (
        repo.store.iter_all_entries(repo.refs.read_commit(head_commit).tree)
        if head_commit
        else iter(())
    )
    symlinks: list[str] = []
    working = walk_files(repo.root, skipped=symlinks)
    rules = IgnoreRules.load(repo.root)
    stat_cache = repo.stat_cache

    added: list[str] = []
    modified: list[str] = []
    removed: list[str] = []
    to_hash: list[tuple[FileEntry, Entry]] = []

    wt = next(working, None)
    te = next(tree_entries, None)
    while wt is not None or te is not None:
        if te is None or (wt is not None and wt.relative_path < te.path):
            assert wt is not None
            added.append(wt.relative_path)
            wt = next(working, None)
            continue
        if wt is None or te.path < wt.relative_path:
            if not rules.ignores_path(te.path):
                removed.append(te.path)
            te = next(tree_entries, None)
            continue
        if wt.size != te.size:
            modified.append(wt.relative_path)
        else:
            cached = (
                stat_cache.lookup(wt.relative_path, wt.size, wt.mtime_ns)
                if stat_cache is not None
                else None
            )
            if cached is not None:
                expected = (
                    cached
                    if te.kind == KIND_BLOB
                    else pointer_identity(size=wt.size, marker=f"blake3:{cached}")
                )
                if expected != te.hash:
                    modified.append(wt.relative_path)
            else:
                to_hash.append((wt, te))
        wt = next(working, None)
        te = next(tree_entries, None)

    if to_hash:
        digests = map_bounded(lambda pair: blake3_digest_file(pair[0].path), to_hash)
        for (fe, tree_entry), digest in zip(to_hash, digests, strict=True):
            if stat_cache is not None:
                stat_cache.record(fe.relative_path, fe.size, fe.mtime_ns, digest)
            expected = (
                digest
                if tree_entry.kind == KIND_BLOB
                else pointer_identity(size=fe.size, marker=f"blake3:{digest}")
            )
            if expected != tree_entry.hash:
                modified.append(fe.relative_path)
        modified.sort()

    if stat_cache is not None:
        stat_cache.save()

    return WorktreeStatus(
        ref=target,
        added=added,
        modified=modified,
        removed=removed,
        skipped_symlinks=symlinks,
    )


# ── Identity verify & promote ─────────────────────────────────────────────


def _pointer_drifted(repo: ReflakeRepository, entry: Entry) -> bool:
    if not entry.source_uri or entry.source_etag is None:
        return False
    try:
        meta = describe_source_uri(
            entry.source_uri, endpoint_url=repo.entries._endpoint()
        )
    except (NotFoundError, ValueError, OSError):
        return True
    observed = (
        meta.etag
        if is_remote_uri(entry.source_uri) and meta.etag
        else repo.entries.source_marker(entry.source_uri, etag=meta.etag)
    )
    return pointer_identity(
        size=entry.size, marker=entry.source_etag
    ) != pointer_identity(size=meta.size, marker=observed)


def repo_verify(
    repo: ReflakeRepository,
    ref: str | None = None,
    path_prefixes: list[str] | None = None,
    *,
    dry_run: bool = False,
    drift_check: bool = False,
) -> VerifyResult:
    """Audit pointer entries, optionally promoting them to canonical blobs."""
    ref = ref or repo.current_branch()
    if not dry_run and repo.store.read_branch_ref(ref) is None:
        raise ValueError(
            f"Promotion needs a branch ref to advance; '{ref}' is not a branch."
        )
    base_commit_id = repo.resolve_ref(ref)
    base_commit = repo.read_commit(base_commit_id)
    prefixes = [p.strip("/") for p in (path_prefixes or []) if p.strip("/")]

    def iter_scope() -> Iterator[Entry]:
        if not prefixes:
            yield from repo.store.iter_all_entries(base_commit.tree)
            return
        seen: set[str] = set()
        for prefix in prefixes:
            for entry in repo.store.iter_entries_for_prefix(base_commit.tree, prefix):
                if entry.path not in seen:
                    seen.add(entry.path)
                    yield entry

    if dry_run:
        total = candidates = 0
        pointer_entries: list[Entry] = []
        for entry in iter_scope():
            total += 1
            if entry.blob_hash is None:
                candidates += 1
                if drift_check:
                    pointer_entries.append(entry)
        drifted: list[str] = []
        if drift_check and pointer_entries:
            flags = map_bounded(lambda e: _pointer_drifted(repo, e), pointer_entries)
            drifted = sorted(
                e.path for e, flag in zip(pointer_entries, flags, strict=True) if flag
            )
        return VerifyResult(
            commit_id=base_commit_id,
            verified_entries=0,
            candidate_entries=candidates,
            total_entries=total,
            created_commit=False,
            dry_run=True,
            drifted_paths=drifted,
        )

    total = 0
    to_promote: list[Entry] = []
    for entry in iter_scope():
        total += 1
        if entry.blob_hash is None:
            if not entry.source_uri:
                raise NotFoundError(
                    f"Cannot promote '{entry.path}' because source_uri is missing"
                )
            to_promote.append(entry)

    if not to_promote:
        return VerifyResult(
            commit_id=base_commit_id,
            verified_entries=0,
            candidate_entries=0,
            total_entries=total,
            created_commit=False,
            dry_run=False,
        )

    endpoint = repo.entries._endpoint()

    def promote_one(entry: Entry) -> Entry:
        assert entry.source_uri is not None
        meta = describe_source_uri(entry.source_uri, endpoint_url=endpoint)
        digest = repo.entries.store_blob_from_source_uri(entry.source_uri)
        return Entry.with_identity(entry.path, digest, meta.size, "content")

    additions = map_bounded(promote_one, to_promote)
    root_tree = repo.tree_writer.splice_tree(
        parent_tree=base_commit.tree, additions=additions, removed_prefixes=set()
    )
    commit_id = repo.tree_writer.write_commit_object(
        branch=ref,
        message=f"promote {ref}",
        parent_commit=base_commit_id,
        tree_hash=root_tree,
        expected_commit_id=base_commit_id,
        operation="promote",
    )
    return VerifyResult(
        commit_id=commit_id,
        verified_entries=len(additions),
        candidate_entries=len(additions),
        total_entries=total,
        created_commit=True,
        dry_run=False,
    )


# ── Restore ───────────────────────────────────────────────────────────────


def _write_entry_to_file(repo: ReflakeRepository, entry: Entry, target: Path) -> None:
    hasher = blake3() if entry.blob_hash else None
    temp_path: Path | None = None
    try:
        with ExitStack() as stack:
            if entry.blob_hash:
                source = stack.enter_context(repo.open_blob_stream(entry.blob_hash))
            elif entry.source_uri:
                source = stack.enter_context(
                    open_source_uri(
                        entry.source_uri, endpoint_url=repo.entries._endpoint()
                    )
                )
            else:
                raise NotFoundError(f"Entry has no readable content: {entry.path}")
            with NamedTemporaryFile(dir=target.parent, delete=False) as temp:
                temp_path = Path(temp.name)
                while chunk := source.read(DEFAULT_CHUNK_SIZE):
                    if hasher is not None:
                        hasher.update(chunk)
                    temp.write(chunk)
        if hasher is not None and entry.blob_hash is not None:
            actual = hasher.hexdigest()
            if actual != entry.blob_hash:
                raise IntegrityError(
                    f"restore: blob hash mismatch "
                    f"(expected {entry.blob_hash}, got {actual})"
                )
        assert temp_path is not None
        os.replace(temp_path, target)
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


def _collect_entries_for_materialization(
    repo: ReflakeRepository, ref: str, paths: list[str] | None
) -> dict[str, Entry]:
    commit = repo.read_commit(repo.resolve_ref(ref))
    if not paths:
        return {e.path: e for e in repo.store.iter_all_entries(commit.tree)}
    entries: dict[str, Entry] = {}
    unmatched: list[str] = []
    for raw_path in paths:
        matched = list(
            repo.store.iter_entries_for_prefix(
                commit.tree, normalize_repository_path(raw_path)
            )
        )
        if not matched:
            unmatched.append(raw_path)
        for entry in matched:
            entries[entry.path] = entry
    if unmatched:
        raise NotFoundError(
            f"Path not found in ref '{ref}': {', '.join(sorted(unmatched))}"
        )
    return entries


def _materialize_entries(
    repo: ReflakeRepository,
    entries: dict[str, Entry],
    target_root: Path,
    *,
    force: bool,
    update_stat_cache: bool,
) -> list[str]:
    def write_one(
        item: tuple[str, Entry],
    ) -> tuple[str, Entry, tuple[int, int] | None] | None:
        logical_path, entry = item
        target = target_root / logical_path
        if (target.exists() and not force) or not (entry.blob_hash or entry.source_uri):
            return None
        target.parent.mkdir(parents=True, exist_ok=True)
        _write_entry_to_file(repo, entry, target)
        stat_info: tuple[int, int] | None = None
        if update_stat_cache and entry.blob_hash:
            st = target.stat()
            stat_info = (st.st_size, st.st_mtime_ns)
        return logical_path, entry, stat_info

    results = map_bounded(write_one, sorted(entries.items()))
    written: list[str] = []
    stat_cache = repo.stat_cache if update_stat_cache else None
    for res in results:
        if res is None:
            continue
        logical_path, entry, stat_info = res
        written.append(logical_path)
        if stat_cache is not None and stat_info is not None and entry.blob_hash:
            stat_cache.record(logical_path, stat_info[0], stat_info[1], entry.blob_hash)
    if stat_cache is not None:
        stat_cache.save()
    return written


def repo_restore_files(
    repo: ReflakeRepository,
    ref: str,
    paths: list[str] | None = None,
    *,
    force: bool = False,
) -> list[str]:
    entries = _collect_entries_for_materialization(repo, ref, paths)
    return _materialize_entries(
        repo, entries, repo.root, force=force, update_stat_cache=True
    )


def repo_export_files(
    repo: ReflakeRepository,
    ref: str,
    destination: str | Path,
    paths: list[str] | None = None,
    *,
    force: bool = False,
) -> list[str]:
    entries = _collect_entries_for_materialization(repo, ref, paths)
    return _materialize_entries(
        repo,
        entries,
        Path(destination).resolve(),
        force=force,
        update_stat_cache=False,
    )


# ── Garbage collection ────────────────────────────────────────────────────

_GC_MEMORY_SET_LIMIT = 100_000
_GC_SQLITE_BATCH = 4_096


class _ReachableSet:
    """In-memory ``set`` spilling to a temp ``WITHOUT ROWID`` SQLite DB at scale."""

    def __init__(self, *, spill_threshold: int = _GC_MEMORY_SET_LIMIT) -> None:
        self._threshold = spill_threshold
        self._mem: set[str] | None = set()
        self._db_path: Path | None = None
        self._conn: Any = None
        self._pending: list[tuple[str]] = []
        self._count = 0

    def __enter__(self) -> _ReachableSet:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
        if self._db_path is not None:
            self._db_path.unlink(missing_ok=True)
            self._db_path = None

    def _spill(self) -> None:
        import sqlite3

        assert self._mem is not None
        with NamedTemporaryFile(
            prefix="reflake-gc-", suffix=".sqlite", delete=False
        ) as f:
            self._db_path = Path(f.name)
        conn = sqlite3.connect(str(self._db_path), isolation_level=None)
        conn.execute("PRAGMA synchronous = OFF")
        conn.execute("PRAGMA journal_mode = OFF")
        conn.execute("PRAGMA temp_store = FILE")
        conn.execute("CREATE TABLE seen (id TEXT PRIMARY KEY) WITHOUT ROWID")
        conn.execute("BEGIN")
        conn.executemany(
            "INSERT OR IGNORE INTO seen(id) VALUES (?)", ((x,) for x in self._mem)
        )
        conn.execute("COMMIT")
        self._count = len(self._mem)
        self._mem = None
        self._conn = conn

    def _flush(self) -> None:
        if not self._pending or self._conn is None:
            return
        self._conn.execute("BEGIN")
        self._conn.executemany(
            "INSERT OR IGNORE INTO seen(id) VALUES (?)", self._pending
        )
        self._conn.execute("COMMIT")
        self._pending.clear()

    def add(self, item: str) -> bool:
        """Add *item*, returning ``True`` when newly added (for graph traversal)."""
        if self._mem is not None:
            if item in self._mem:
                return False
            self._mem.add(item)
            if len(self._mem) > self._threshold:
                self._spill()
            return True
        assert self._conn is not None
        self._flush()
        cur = self._conn.execute("INSERT OR IGNORE INTO seen(id) VALUES (?)", (item,))
        if cur.rowcount:
            self._count += 1
            return True
        return False

    def add_untracked(self, item: str) -> None:
        """Record *item* (e.g. leaf blob) with batched writes when spilled."""
        if self._mem is not None:
            self._mem.add(item)
            if len(self._mem) > self._threshold:
                self._spill()
            return
        self._pending.append((item,))
        if len(self._pending) >= _GC_SQLITE_BATCH:
            self._flush()

    def finalize(self) -> None:
        if self._conn is not None:
            self._flush()
            row = self._conn.execute("SELECT count(*) FROM seen").fetchone()
            self._count = int(row[0]) if row else 0

    def __len__(self) -> int:
        if self._mem is not None:
            return len(self._mem)
        return self._count

    def __contains__(self, item: object) -> bool:
        if not isinstance(item, str):
            return False
        if self._mem is not None:
            return item in self._mem
        assert self._conn is not None
        if self._pending:
            self._flush()
        return (
            self._conn.execute("SELECT 1 FROM seen WHERE id = ?", (item,)).fetchone()
            is not None
        )


def _sweep_kind(
    store: ObjectStore,
    kind: RepositoryObjectKind,
    reachable: Container[str],
    *,
    dry_run: bool,
    young_cutoff: int,
) -> tuple[int, int, bool]:
    orphans = skipped_young = deleted = 0
    batch: list[str] = []
    for oid, mtime_ns in store.iter_object_ids_with_mtimes(kind):
        if oid in reachable:
            continue
        orphans += 1
        if mtime_ns == 0 or mtime_ns >= young_cutoff:
            skipped_young += 1
            continue
        if dry_run:
            continue
        batch.append(oid)
        if len(batch) >= _DELETE_BATCH_SIZE:
            deleted += store.delete_objects(kind, batch)
            batch.clear()
    if batch:
        deleted += store.delete_objects(kind, batch)
    return orphans, skipped_young, deleted > 0


def repo_gc(
    repo: ReflakeRepository,
    *,
    dry_run: bool = True,
    grace_seconds: int | None = None,
) -> GcResult:
    """Mark-and-sweep GC from branches, tags, and local reflog (bounded RAM)."""
    if grace_seconds is None:
        config = ReflakeConfig.load(repo.client_state.root)
        grace_seconds = config.gc_grace_seconds if config else DEFAULT_GC_GRACE_SECONDS
    young_cutoff = time_ns() - max(0, int(grace_seconds)) * 1_000_000_000

    pending: list[str] = []
    for branch in repo.store.iter_branches():
        state = repo.store.read_branch_ref(branch)
        if state and state.commit_id:
            pending.append(state.commit_id)
    for tag in repo.store.iter_tags():
        if tagged := repo.store.read_tag_ref(tag):
            pending.append(tagged)
    for pin in repo.refs.retentions(include_expired=True):
        if pin["expired"]:
            if not dry_run:
                repo.store.delete_keep_ref(pin["name"])
            continue
        pin_cid = str(pin["commit_id"])
        if repo.store.object_exists("commit", pin_cid):
            pending.append(pin_cid)
    for reflog_cid in repo.client_state.iter_reflog_commit_ids():
        if repo.store.object_exists("commit", reflog_cid):
            pending.append(reflog_cid)

    with ExitStack() as stack:
        reachable_commits = stack.enter_context(_ReachableSet())
        reachable_trees = stack.enter_context(_ReachableSet())
        reachable_blobs = stack.enter_context(_ReachableSet())

        tree_stack: list[str] = []
        while pending:
            cid = pending.pop()
            if not reachable_commits.add(cid):
                continue
            commit = repo.refs.read_commit(cid)
            if reachable_trees.add(commit.tree):
                tree_stack.append(commit.tree)
            pending.extend(commit.parents)

        walker = repo.tree_writer._walker
        while tree_stack:
            th = tree_stack.pop()
            entries = walker.load_entries(th)
            if entries is None:
                continue
            for entry in reversed(entries):
                if entry.is_subtree:
                    if reachable_trees.add(entry.hash):
                        tree_stack.append(entry.hash)
                elif entry.blob_hash:
                    reachable_blobs.add_untracked(entry.blob_hash)

        reachable_commits.finalize()
        reachable_trees.finalize()
        reachable_blobs.finalize()

        orphans_by_kind: dict[str, int] = {}
        pruned_any = False
        skipped_young = 0
        for kind, reachable in (
            ("commit", reachable_commits),
            ("tree", reachable_trees),
            ("blob", reachable_blobs),
        ):
            orphans, skipped, deleted = _sweep_kind(
                repo.store, kind, reachable, dry_run=dry_run, young_cutoff=young_cutoff
            )
            orphans_by_kind[kind] = orphans
            skipped_young += skipped
            pruned_any = pruned_any or deleted

        return GcResult(
            reachable_commits=len(reachable_commits),
            reachable_trees=len(reachable_trees),
            reachable_blobs=len(reachable_blobs),
            orphan_commits=orphans_by_kind["commit"],
            orphan_trees=orphans_by_kind["tree"],
            orphan_blobs=orphans_by_kind["blob"],
            pruned=pruned_any,
            skipped_young=skipped_young,
        )


# ── Integrity audit (fsck) ────────────────────────────────────────────────


def _verify_blob(store: ObjectStore, blob_hash: str) -> str | None:
    try:
        with store.open_blob(blob_hash) as handle:
            actual = blake3_digest_stream(handle)
    except (OSError, FileNotFoundError, StorageError):
        return blob_hash
    return None if actual == blob_hash else blob_hash


def repo_fsck(
    repo: ReflakeRepository, *, ref: str | None = None, verify_blobs: bool = False
) -> FsckResult:
    """Audit the metadata graph (and optionally blob bytes) of *repo*."""
    store = repo.store
    repo.refs.clear_commit_cache()
    corrupt: list[str] = []

    if ref is not None:
        refs = [repo.resolve_ref(ref)]
    else:
        refs = []
        for branch in store.iter_branches():
            state = store.read_branch_ref(branch)
            if state is not None and state.commit_id:
                refs.append(state.commit_id)
        for tag in store.iter_tags():
            if target := store.read_tag_ref(tag):
                refs.append(target)

    commits: set[str] = set()
    tree_roots: set[str] = set()
    stack = list(refs)
    while stack:
        cid = stack.pop()
        if cid in commits:
            continue
        commits.add(cid)
        try:
            commit = repo.read_commit(cid)
        except NotFoundError:
            continue
        except (IntegrityError, ValueError):
            corrupt.append(f"commit:{cid}")
            continue
        tree_roots.add(commit.tree)
        stack.extend(commit.parents)

    trees: set[str] = set()
    blobs: set[str] = set()
    leaves = pointers = 0
    tree_stack = list(tree_roots)
    while tree_stack:
        th = tree_stack.pop()
        if th in trees:
            continue
        trees.add(th)
        try:
            payload = store.read_tree_bytes(th)
        except (IntegrityError, ValueError):
            corrupt.append(f"tree:{th}")
            continue
        if payload is None:
            continue
        try:
            entries = parse_tree_object(payload)
        except (IntegrityError, ValueError):
            corrupt.append(f"tree:{th}")
            continue
        for entry in entries:
            if entry.is_subtree:
                tree_stack.append(entry.hash)
            else:
                leaves += 1
                if entry.blob_hash is not None:
                    blobs.add(entry.blob_hash)
                else:
                    pointers += 1

    local_missing_blobs = missing_object_ids(store, "blob", blobs)
    promisor: ObjectStore | None = getattr(store, "promisor", None)
    unbacked_blobs = (
        missing_object_ids(promisor, "blob", local_missing_blobs)
        if local_missing_blobs and promisor is not None
        else local_missing_blobs
    )
    missing = [
        *(
            f"commit:{oid}"
            for oid in sorted(missing_object_ids(store, "commit", commits))
        ),
        *(f"tree:{oid}" for oid in sorted(missing_object_ids(store, "tree", trees))),
        *(f"blob:{oid}" for oid in sorted(unbacked_blobs)),
    ]

    verified = 0
    corrupt_blobs: list[str] = []
    if verify_blobs and blobs:
        candidates = sorted(blobs - unbacked_blobs)

        def verify_one(bh: str) -> str | None:
            if bh in local_missing_blobs and promisor is not None:
                return _verify_blob(promisor, bh)
            return _verify_blob(store, bh)

        failures = map_bounded(verify_one, candidates)
        corrupt_blobs = [f for f in failures if f is not None]
        verified = len(candidates)

    return FsckResult(
        refs=len(refs),
        commits=len(commits),
        trees=len(trees),
        leaves=leaves,
        blobs=len(blobs),
        pointer_entries=pointers,
        missing_objects=sorted(missing),
        corrupt_objects=sorted(set(corrupt)),
        verified_blobs=verified,
        corrupt_blobs=sorted(corrupt_blobs),
    )
