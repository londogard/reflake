"""ReflakeRepository facade, atomic Transaction builder, and lifecycle helpers."""

from __future__ import annotations

import heapq
import os
import random
import re
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO

from blake3 import blake3

if TYPE_CHECKING:
    from .report import DiffSummary
    from .vfs import ReflakeFileSystem

from .config import (
    LocalClientState,
    ReflakeConfig,
    ReflakeLayout,
    RepoFormat,
    StatCache,
)
from .entries import EntryFactory
from .models import (
    CommitId,
    CommitObject,
    CommitStats,
    ConflictError,
    DiffEntry,
    Entry,
    FsckResult,
    GcResult,
    IntegrityError,
    MergeResult,
    MoveResult,
    NotFoundError,
    RemoveResult,
    ResetResult,
    SquashResult,
    VerifyResult,
    WorktreeStatus,
    matches_logical_path,
)
from .ops import (
    drop_from_worktree,
    move_in_worktree,
    repo_export_files,
    repo_fsck,
    repo_gc,
    repo_restore_files,
    repo_status,
    repo_verify,
    validate_move_endpoints,
)
from .refs import RefManager
from .storage import (
    ObjectStore,
    is_file_uri,
    is_remote_uri,
    local_path_from_uri,
    local_store,
    open_source_uri,
    remote_store,
)
from .tree import TreeWriter
from .utils import (
    DEFAULT_CHUNK_SIZE,
    _translate_glob,
    merge_base_commit,
    move_logical_path,
    normalize_repository_path,
    relocate_manifest_entry,
    validate_branch_name,
)


def _reject_conflicting_paths(paths: list[str]) -> None:
    ordered = sorted(paths)
    for path, following in zip(ordered, ordered[1:], strict=False):
        if following.startswith(f"{path}/"):
            raise ValueError(
                f"Conflicting additions: '{path}' and '{following}' "
                "cannot both be files"
            )


class Transaction:
    """In-memory batch of ``add``/``rm``/``mv`` operations committed atomically."""

    def __init__(
        self,
        repo: ReflakeRepository,
        message: str,
        *,
        branch: str | None = None,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
        retries: int = 0,
    ) -> None:
        if not message.strip():
            raise ValueError("Commit message cannot be empty")
        if retries < 0:
            raise ValueError("retries cannot be negative")
        self.repo = repo
        self.message = message
        self.branch = validate_branch_name(branch) if branch else repo.current_branch()
        self.author = author
        self.metadata = dict(metadata) if metadata else {}
        self.retries = retries
        self._additions: dict[str, Entry] = {}
        self._removed: set[str] = set()
        self._touched_sources: set[str] = set()
        self._base_commit_id: str | None = None
        self._base_pinned = False
        self.removed_paths: list[str] = []
        self.moved_paths: list[str] = []
        self.commit_id: CommitId | None = None
        self._committed = False

    def __enter__(self) -> Transaction:
        return self

    def __exit__(self, exc_type: object, *_: object) -> None:
        if exc_type is None and not self._committed:
            self.commit_id = self.commit()

    def _pin_base(self) -> str | None:
        if not self._base_pinned:
            state = self.repo.store.read_branch_ref(self.branch)
            self._base_commit_id = state.commit_id if state else None
            self._base_pinned = True
        return self._base_commit_id

    def _parent_tree(self) -> str | None:
        cid = self._pin_base()
        return self.repo.read_commit(cid).tree if cid else None

    def _is_removed_in_tx(self, path: str) -> bool:
        return any(matches_logical_path(path, prefix) for prefix in self._removed)

    def _effective_lookup(self, parent_tree: str | None, path: str) -> Entry | None:
        if path in self._additions:
            return self._additions[path]
        if self._is_removed_in_tx(path) or parent_tree is None:
            return None
        return self.repo.store.lookup_entry(parent_tree, path)

    def _effective_entries_for_prefix(
        self, parent_tree: str | None, prefix: str
    ) -> list[Entry]:
        entries: dict[str, Entry] = {}
        if parent_tree is not None:
            for entry in self.repo.store.iter_entries_for_prefix(parent_tree, prefix):
                if not self._is_removed_in_tx(entry.path):
                    entries[entry.path] = entry
        for path, entry in self._additions.items():
            if matches_logical_path(path, prefix):
                entries[path] = entry
        return [entries[key] for key in sorted(entries)]

    def add(
        self,
        paths: list[str],
        *,
        identity_mode: str | None = None,
        destination_path: str | None = None,
        progress: Callable[[int], None] | None = None,
    ) -> Transaction:
        if destination_path is not None and len(paths) != 1:
            raise ValueError("--as can only be used with a single source")
        mode = identity_mode or self.repo.identity_mode
        parent_tree = self._parent_tree()
        is_partial = self.repo.client_state.is_partial(self.branch)
        for raw in paths:
            for entry in self.repo.entries.materialize_source(
                raw,
                identity_mode=mode,
                destination_path=destination_path,
                progress=progress,
                stat_cache=self.repo.stat_cache,
                parent_tree=parent_tree,
                is_partial=is_partial,
            ):
                self._additions[entry.path] = entry
        _reject_conflicting_paths(list(self._additions))
        return self

    def rm(self, paths: list[str]) -> Transaction:
        parent_tree = self._parent_tree()
        removed: set[str] = set()
        for raw in paths:
            normalized = normalize_repository_path(raw)
            tree_hits = (
                [
                    e.path
                    for e in self.repo.store.iter_entries_for_prefix(
                        parent_tree, normalized
                    )
                    if not self._is_removed_in_tx(e.path)
                ]
                if parent_tree
                else []
            )
            add_hits = [
                p for p in self._additions if matches_logical_path(p, normalized)
            ]
            if not tree_hits and not add_hits:
                raise NotFoundError(
                    f"Path not found in branch '{self.branch}': {normalized}"
                )
            if tree_hits:
                self._removed.add(normalized)
            removed.update(tree_hits)
            removed.update(add_hits)
            for p in add_hits:
                del self._additions[p]
        self.removed_paths = sorted(set(self.removed_paths) | removed)
        return self

    def mv(self, source_path: str, destination_path: str) -> Transaction:
        parent_tree = self._parent_tree()
        source, destination = validate_move_endpoints(
            self.repo,
            parent_tree or "",
            source_path,
            destination_path,
            lookup=lambda p: self._effective_lookup(parent_tree, p),
        )
        matched = self._effective_entries_for_prefix(parent_tree, source)
        if not matched:
            raise NotFoundError(f"Path not found in branch '{self.branch}': {source}")
        source_paths = {e.path for e in matched}
        moved = [
            move_logical_path(e.path, source_path=source, destination_path=destination)
            for e in matched
        ]
        if len(set(moved)) != len(moved):
            raise ValueError("Move would create duplicate logical paths")
        for mp in moved:
            collisions = [
                c
                for c in self._effective_entries_for_prefix(parent_tree, mp)
                if c.path not in source_paths
            ]
            if collisions:
                raise ValueError(
                    f"Destination already exists in branch '{self.branch}': {mp}"
                )
        for sp in source_paths:
            self._additions.pop(sp, None)
        self._touched_sources.add(source)
        if parent_tree is not None and any(
            not self._is_removed_in_tx(e.path)
            for e in self.repo.store.iter_entries_for_prefix(parent_tree, source)
        ):
            self._removed.add(source)
        for entry, mp in zip(matched, moved, strict=True):
            self._additions[mp] = relocate_manifest_entry(entry, mp)
        _reject_conflicting_paths(list(self._additions))
        self.moved_paths = sorted(set(self.moved_paths) | set(moved))
        return self

    def _ensure_disjoint_rebase(
        self, old_tree: str | None, new_tree: str | None
    ) -> None:
        if old_tree == new_tree:
            return
        if old_tree is None and new_tree is not None:
            concurrent_paths = [
                e.path for e in self.repo.store.iter_all_entries(new_tree)
            ]
        elif old_tree is not None and new_tree is None:
            concurrent_paths = [
                e.path for e in self.repo.store.iter_all_entries(old_tree)
            ]
        else:
            assert old_tree is not None and new_tree is not None
            concurrent_paths = [
                d.path for d in self.repo.tree_writer.diff_trees(old_tree, new_tree)
            ]

        touched = set(self._additions) | self._removed | self._touched_sources
        overlaps = sorted(
            {
                cp
                for cp in concurrent_paths
                if any(
                    matches_logical_path(cp, tp) or matches_logical_path(tp, cp)
                    for tp in touched
                )
            }
        )
        if overlaps:
            sample = ", ".join(overlaps[:5])
            raise ConflictError(
                f"Concurrent modification conflict on '{self.branch}' at: {sample}",
                branch=self.branch,
                operation="commit",
                paths=overlaps,
            )

    def commit(
        self,
        *,
        operation: str = "commit",
        allow_empty: bool = True,
        retries: int | None = None,
    ) -> CommitId:
        if self._committed:
            assert self.commit_id is not None
            return self.commit_id
        max_retries = self.retries if retries is None else retries
        if max_retries < 0:
            raise ValueError("retries cannot be negative")
        self.repo._ensure_repo_format_marker()

        additions = sorted(self._additions.values(), key=lambda e: e.path)
        parent_cid = self._pin_base()
        parent_tree = self.repo.read_commit(parent_cid).tree if parent_cid else None
        attempt = 0

        while True:
            if parent_tree is not None and not additions and not self._removed:
                root_tree = parent_tree
            else:
                root_tree = self.repo.tree_writer.splice_tree(
                    parent_tree=parent_tree,
                    additions=additions,
                    removed_prefixes=self._removed,
                )
            if not allow_empty and parent_tree is not None and root_tree == parent_tree:
                raise ValueError(
                    f"Nothing to commit on branch '{self.branch}' (working tree clean)"
                )
            try:
                cid = self.repo.tree_writer.write_commit_object(
                    branch=self.branch,
                    message=self.message,
                    parent_commit=parent_cid,
                    tree_hash=root_tree,
                    expected_commit_id=parent_cid,
                    operation=operation,
                    author=self.author,
                    metadata=self.metadata or None,
                )
                break
            except ConflictError:
                if attempt >= max_retries:
                    raise
                attempt += 1
                backoff = min(0.02 * (2 ** (attempt - 1)), 0.25)
                time.sleep(backoff * random.uniform(0.5, 1.0))
                fresh_state = self.repo.store.read_branch_ref(self.branch)
                fresh_cid = fresh_state.commit_id if fresh_state else None
                if fresh_cid == parent_cid:
                    raise
                fresh_tree = (
                    self.repo.read_commit(fresh_cid).tree if fresh_cid else None
                )
                self._ensure_disjoint_rebase(parent_tree, fresh_tree)
                parent_cid = fresh_cid
                parent_tree = fresh_tree

        if self.repo.stat_cache is not None:
            self.repo.stat_cache.save()
        stats = self.repo._commit_stats(
            parent_commit_id=parent_cid, parent_tree=parent_tree, root_tree=root_tree
        )
        self._committed = True
        self.commit_id = CommitId(cid, stats)
        return self.commit_id


class ReflakeRepository:
    def __init__(
        self,
        root: str | Path,
        *,
        store: ObjectStore | None = None,
        client_state: LocalClientState | None = None,
        validate_format: bool = True,
        endpoint_url: str | None = None,
    ) -> None:
        is_remote = store is not None and store.is_remote
        self.layout = ReflakeLayout.initialize(root, create_dirs=not is_remote)
        self.store: ObjectStore = store or local_store(self.layout.root)

        format_payload = self.store.read_repo_format_bytes()
        self.repo_format = (
            RepoFormat.parse(format_payload) if format_payload is not None else None
        )
        if self.repo_format is None and validate_format:
            if next(self.store.iter_branches(), None) is not None:
                raise ValueError(
                    "This repository has no repo.json and already contains branches "
                    "(older unsupported format). Recreate it with this version."
                )

        policy = self.repo_format or RepoFormat()
        self.identity_mode = policy.identity
        self.client_state = client_state or self._default_client_state()
        config = ReflakeConfig.load(self.client_state.root) or ReflakeConfig.load(root)
        self.stat_cache: StatCache | None = (
            StatCache.load(self.client_state.reflake_dir)
            if (config is None or config.stat_cache)
            else None
        )
        self.refs = RefManager(
            store=self.store,
            client_state=self.client_state,
            default_branch=policy.default_branch,
        )
        self.tree_writer = TreeWriter(store=self.store, refs=self.refs)
        self.entries = EntryFactory(
            root=self.layout.root,
            store=self.store,
            endpoint_url=endpoint_url or (config.endpoint_url if config else None),
        )

    def close(self) -> None:
        if self.stat_cache is not None:
            self.stat_cache.save()

    def __enter__(self) -> ReflakeRepository:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _default_client_state(self) -> LocalClientState:
        if self.store.uri and self.store.is_remote:
            return LocalClientState(
                _default_remote_client_root(self.layout.root, self.store.uri)
            )
        return LocalClientState(self.layout.root)

    def _ensure_repo_format_marker(self) -> None:
        if self.repo_format is not None:
            return
        self.repo_format = RepoFormat(
            default_branch=self.current_branch(), identity=self.identity_mode
        )
        self.store.write_repo_format_bytes(self.repo_format.to_json())

    def set_repository_policy(
        self, *, identity: str | None = None, default_branch: str | None = None
    ) -> RepoFormat:
        current = self.repo_format or RepoFormat(
            default_branch=self.current_branch(), identity=self.identity_mode
        )
        updated = RepoFormat(
            format_version=current.format_version,
            default_branch=default_branch or current.default_branch,
            identity=identity or current.identity,
        )
        self.store.write_repo_format_bytes(updated.to_json(), if_missing=False)
        self.repo_format = updated
        self.identity_mode = updated.identity
        return updated

    @property
    def root(self) -> Path:
        return self.layout.root

    # ── Refs, branches, tags ───────────────────────────────────────────

    def current_branch(self) -> str:
        return self.refs.current_branch()

    def checkout(
        self,
        branch: str,
        *,
        create: bool = False,
        start_ref: str | None = None,
        restore: bool = False,
        force: bool = False,
    ) -> list[str]:
        if create:
            if start_ref is None and self.head_commit() is None:
                self.refs.ensure_branch_exists(branch)
            else:
                self.refs.branch(branch, start_ref=start_ref)
        elif start_ref is not None:
            raise ValueError("start_ref can only be used with create=True (-b)")
        self.refs.set_current_branch(branch)
        if restore and self.head_commit() is not None:
            return self.restore_files(branch, force=force)
        return []

    def head_commit(self) -> str | None:
        return self.refs.head_commit()

    def resolve_ref(self, ref: str) -> str:
        return self.refs.resolve_ref(ref)

    def read_commit(self, commit_id: str) -> CommitObject:
        return self.refs.read_commit(commit_id)

    def branch(self, name: str, start_ref: str | None = None) -> str:
        return self.refs.branch(name, start_ref=start_ref)

    def delete_branch(self, name: str) -> str:
        return self.refs.delete_branch(name)

    def branches(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for name in sorted(self.store.iter_branches()):
            state = self.store.read_branch_ref(name)
            if state and state.commit_id:
                result.append(
                    {
                        "branch": name,
                        "commit_id": state.commit_id,
                        "message": self.read_commit(state.commit_id).message,
                    }
                )
        return result

    def tag(self, name: str, ref: str | None = None) -> str:
        return self.refs.create_tag(name, ref)

    def delete_tag(self, name: str) -> str:
        return self.refs.delete_tag(name)

    def tags(self) -> list[dict[str, Any]]:
        return self.refs.tags()

    def retain(
        self,
        name: str,
        ref: str | None = None,
        *,
        ttl_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Create or update a shared GC retention pin (with optional TTL)."""
        return self.refs.create_retention(name, ref, ttl_seconds=ttl_seconds)

    def release_retention(self, name: str) -> str:
        return self.refs.delete_retention(name)

    def retentions(self, *, include_expired: bool = False) -> list[dict[str, Any]]:
        return self.refs.retentions(include_expired=include_expired)

    def fast_forward_branch(
        self, branch: str, target_commit: str, *, operation: str
    ) -> bool:
        return self.refs.fast_forward_branch(branch, target_commit, operation=operation)

    # ── Commits, transactions, rm, mv, squash ──────────────────────────

    def transaction(
        self,
        message: str,
        *,
        branch: str | None = None,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
        retries: int = 0,
    ) -> Transaction:
        return Transaction(
            self,
            message,
            branch=branch,
            author=author,
            metadata=metadata,
            retries=retries,
        )

    def commit(
        self,
        message: str,
        paths: list[str] | None = None,
        *,
        ref: str | None = None,
        identity_mode: str | None = None,
        destination_path: str | None = None,
        progress: Callable[[int], None] | None = None,
        sync_deletes: bool = False,
        allow_empty: bool = True,
        retries: int = 0,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> CommitId:
        if sync_deletes and paths is not None:
            raise ValueError(
                "--sync-deletes can only be used on full worktree commits "
                "(without explicit paths)"
            )
        tx = self.transaction(
            message,
            branch=ref,
            author=author,
            metadata=metadata,
            retries=retries,
        )
        parent_tree = tx._parent_tree()
        is_partial = self.client_state.is_partial(tx.branch)
        if (
            paths is None
            and destination_path is None
            and parent_tree
            and not is_partial
        ):
            changed_entries, removed_paths = self.entries.materialize_worktree_delta(
                parent_tree,
                identity_mode=identity_mode or self.identity_mode,
                sync_deletes=sync_deletes,
                progress=progress,
                stat_cache=self.stat_cache,
            )
            for entry in changed_entries:
                tx._additions[entry.path] = entry
            if changed_entries:
                _reject_conflicting_paths(list(tx._additions))
            if removed_paths:
                tx._removed.update(removed_paths)
                tx.removed_paths = sorted(removed_paths)
            return tx.commit(allow_empty=allow_empty)

        tx.add(
            paths if paths is not None else [str(self.layout.root)],
            identity_mode=identity_mode,
            destination_path=destination_path,
            progress=progress,
        )
        if sync_deletes:
            removed = self.status(ref=tx.branch).removed
            if removed:
                tx.rm(removed)
        return tx.commit(allow_empty=allow_empty)

    def rm(
        self,
        paths: list[str],
        message: str | None = None,
        *,
        ref: str | None = None,
        worktree: bool = False,
        retries: int = 0,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> RemoveResult:
        branch = validate_branch_name(ref) if ref else self.current_branch()
        normalized = [normalize_repository_path(p) for p in paths]
        tx = self.transaction(
            message or f"rm {', '.join(normalized)}",
            branch=branch,
            author=author,
            metadata=metadata,
            retries=retries,
        )
        tx.rm(normalized)
        cid = tx.commit(operation="rm")
        if worktree and ref is None:
            drop_from_worktree(self, normalized)
        return RemoveResult(
            ref=branch, commit_id=str(cid), removed_paths=tx.removed_paths
        )

    def mv(
        self,
        source_path: str,
        destination_path: str,
        message: str | None = None,
        *,
        ref: str | None = None,
        worktree: bool = False,
        retries: int = 0,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> MoveResult:
        branch = validate_branch_name(ref) if ref else self.current_branch()
        src = normalize_repository_path(source_path)
        dst = normalize_repository_path(destination_path)
        tx = self.transaction(
            message or f"mv {src} -> {dst}",
            branch=branch,
            author=author,
            metadata=metadata,
            retries=retries,
        )
        tx.mv(src, dst)
        cid = tx.commit(operation="mv")
        if worktree and ref is None:
            move_in_worktree(self, src, dst)
        return MoveResult(
            ref=branch,
            commit_id=str(cid),
            source_path=src,
            destination_path=dst,
            moved_paths=tx.moved_paths,
        )

    def squash(
        self,
        base_ref: str,
        message: str,
        *,
        branch: str | None = None,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> SquashResult:
        """O(1) squash: reuse current tree under a commit whose parent is *base_ref*."""
        if not message.strip():
            raise ValueError("Commit message cannot be empty")
        branch_name = validate_branch_name(branch) if branch else self.current_branch()
        head_id = self.resolve_ref(branch_name)
        base_id = self.resolve_ref(base_ref)
        if base_id == head_id:
            raise ValueError(
                f"Nothing to squash: '{branch_name}' is already at {base_ref}"
            )
        if not self.refs.is_ancestor(
            ancestor_commit=base_id, descendant_commit=head_id
        ):
            raise ValueError(
                f"Cannot squash onto '{base_ref}' ({base_id}): "
                f"not an ancestor of '{branch_name}'"
            )
        new_cid = self.tree_writer.write_commit_object(
            branch=branch_name,
            message=message,
            parents=[base_id],
            tree_hash=self.read_commit(head_id).tree,
            expected_commit_id=head_id,
            operation="squash",
            author=author,
            metadata=metadata,
        )
        return SquashResult(
            ref=branch_name,
            commit_id=new_cid,
            previous_commit_id=head_id,
            base_commit_id=base_id,
        )

    def _commit_stats(
        self, *, parent_commit_id: str | None, parent_tree: str | None, root_tree: str
    ) -> CommitStats:
        if parent_tree is None:
            added = sum(1 for _ in self.store.iter_all_entries(root_tree))
            return CommitStats(added, 0, 0, None, root_tree)
        if parent_tree == root_tree:
            return CommitStats(0, 0, 0, parent_commit_id, root_tree)
        added = removed = modified = 0
        for change in self.tree_writer.diff_trees(parent_tree, root_tree):
            match change.change:
                case "added":
                    added += 1
                case "removed":
                    removed += 1
                case _:
                    modified += 1
        return CommitStats(added, removed, modified, parent_commit_id, root_tree)

    # ── Merge, reset, inspection, admin ────────────────────────────────

    def merge(
        self,
        source_ref: str,
        target_ref: str,
        *,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> MergeResult:
        if not source_ref or not target_ref:
            raise ValueError("Source and target refs cannot be empty")
        src_cid = self.resolve_ref(source_ref)
        dst_cid = self.resolve_ref(target_ref)
        if src_cid == dst_cid or self.refs.is_ancestor(
            ancestor_commit=src_cid, descendant_commit=dst_cid
        ):
            return MergeResult(source_ref, target_ref, dst_cid, updated=False)
        if self.refs.is_ancestor(ancestor_commit=dst_cid, descendant_commit=src_cid):
            self.refs.fast_forward_branch(target_ref, src_cid, operation="merge")
            return MergeResult(source_ref, target_ref, src_cid, updated=True)

        base = merge_base_commit(src_cid, dst_cid, read_commit=self.read_commit)
        merged_tree = self.tree_writer.merge_trees(
            base.tree if base else None,
            self.read_commit(dst_cid).tree,
            self.read_commit(src_cid).tree,
        )
        current = self.store.read_branch_ref(target_ref)
        current_cid = current.commit_id if current else None
        if current_cid != dst_cid:
            raise ConflictError(
                f"Branch update conflict for '{target_ref}' during merge",
                branch=target_ref,
                operation="merge",
                expected=dst_cid,
                current=current_cid,
            )
        cid = self.tree_writer.write_commit_object(
            branch=target_ref,
            message=f"merge {source_ref} into {target_ref}",
            parents=[dst_cid, src_cid],
            tree_hash=merged_tree,
            expected_commit_id=dst_cid,
            operation="merge",
            author=author,
            metadata=metadata,
        )
        return MergeResult(source_ref, target_ref, cid, updated=True)

    def reset(self, ref: str, *, branch: str | None = None) -> ResetResult:
        target = self.resolve_ref(ref)
        branch_name = validate_branch_name(branch) if branch else self.current_branch()
        current_state = self.store.read_branch_ref(branch_name)
        current_cid = current_state.commit_id if current_state else None
        if current_cid == target:
            return ResetResult(branch_name, target, current_cid, updated=False)
        self.refs.update_branch_ref(
            branch=branch_name,
            commit_id=target,
            expected_commit_id=current_cid,
            operation="reset",
        )
        return ResetResult(branch_name, target, current_cid, updated=True)

    def status(self, *, ref: str | None = None) -> WorktreeStatus:
        return repo_status(self, ref=ref)

    def log(self, ref: str, *, limit: int | None = None) -> Iterator[CommitObject]:
        try:
            cid = self.resolve_ref(ref)
        except NotFoundError:
            return
        if limit is not None and limit <= 0:
            return
        seen: set[str] = {cid}
        heap: list[tuple[int, str]] = [(-self.refs.generation_of(cid), cid)]
        yielded = 0
        while heap:
            _, current = heapq.heappop(heap)
            commit = self.read_commit(current)
            yield commit
            yielded += 1
            if limit is not None and yielded >= limit:
                return
            for parent_id in commit.parents:
                if parent_id not in seen:
                    seen.add(parent_id)
                    heapq.heappush(
                        heap, (-self.refs.generation_of(parent_id), parent_id)
                    )

    def diff(self, from_ref: str, to_ref: str) -> list[DiffEntry]:
        return self.tree_writer.diff_trees(
            self.read_commit(self.resolve_ref(from_ref)).tree,
            self.read_commit(self.resolve_ref(to_ref)).tree,
        )

    def diff_summary(
        self,
        from_ref: str,
        to_ref: str,
        *,
        inspect_parquet: bool = True,
        drift_check: bool = False,
    ) -> DiffSummary:
        """Compute a rich diff summary with byte totals & ranged Parquet metadata."""
        from .report import build_diff_summary

        return build_diff_summary(
            self,
            from_ref,
            to_ref,
            inspect_parquet=inspect_parquet,
            drift_check=drift_check,
        )

    def fsck(self, *, ref: str | None = None, verify_blobs: bool = False) -> FsckResult:
        return repo_fsck(self, ref=ref, verify_blobs=verify_blobs)

    def check_cas(self) -> bool:
        return self.store.probe_cas()

    def gc(self, *, dry_run: bool = True, grace_seconds: int | None = None) -> GcResult:
        return repo_gc(self, dry_run=dry_run, grace_seconds=grace_seconds)

    def verify(
        self,
        ref: str | None = None,
        path_prefixes: list[str] | None = None,
        *,
        drift_check: bool = False,
    ) -> VerifyResult:
        return repo_verify(
            self, ref, path_prefixes, dry_run=True, drift_check=drift_check
        )

    def promote(
        self, ref: str | None = None, path_prefixes: list[str] | None = None
    ) -> VerifyResult:
        return repo_verify(self, ref, path_prefixes, dry_run=False)

    def restore_files(
        self, ref: str, paths: list[str] | None = None, *, force: bool = False
    ) -> list[str]:
        return repo_restore_files(self, ref, paths, force=force)

    def export(
        self,
        ref: str,
        destination: str | Path,
        paths: list[str] | None = None,
        *,
        force: bool = False,
    ) -> list[str]:
        return repo_export_files(self, ref, destination, paths, force=force)

    # ── Entry & blob reads ─────────────────────────────────────────────

    def resolve_storage_uris(
        self,
        ref: str | None = None,
        path_or_glob: str = "",
        *,
        file_uris: bool = False,
    ) -> dict[str, str]:
        """Resolve tracked paths to native object-store URIs or local blob paths.

        Enables zero-GIL native reads in Polars, DuckDB ``httpfs``, Spark, Ray Data,
        and PyTorch without routing bytes through Python ``fsspec``.
        """
        target_ref = ref or self.current_branch()
        commit = self.read_commit(self.resolve_ref(target_ref))
        raw = path_or_glob.strip().strip("/")

        matcher: re.Pattern[str] | None = None
        if any(ch in raw for ch in "*?["):
            matcher = re.compile(f"^{_translate_glob(raw)}$")
            static_parts: list[str] = []
            for seg in raw.split("/"):
                if any(ch in seg for ch in "*?["):
                    break
                static_parts.append(seg)
            prefix = "/".join(static_parts)
        else:
            prefix = normalize_repository_path(raw) if raw else ""

        stream = (
            self.store.iter_entries_for_prefix(commit.tree, prefix)
            if prefix
            else self.store.iter_all_entries(commit.tree)
        )
        resolved: dict[str, str] = {}
        for entry in stream:
            if matcher is not None and matcher.match(entry.path) is None:
                continue
            if entry.blob_hash is not None:
                uri = self.store.object_uri("blob", entry.blob_hash, file_uri=file_uris)
                if uri is not None:
                    resolved[entry.path] = uri
            elif entry.source_uri is not None:
                if not file_uris and is_file_uri(entry.source_uri):
                    resolved[entry.path] = str(local_path_from_uri(entry.source_uri))
                else:
                    resolved[entry.path] = entry.source_uri
        return resolved

    def vfs(self, dataset: str = "repo") -> ReflakeFileSystem:
        """Return a ready-to-use ``ReflakeFileSystem`` mounting this repository."""
        from .vfs import ReflakeFileSystem

        return ReflakeFileSystem(dataset_roots={dataset: self})

    def resolve_entries(
        self, ref: str, *, logical_prefix: str = "", commit_id: str | None = None
    ) -> dict[str, Entry]:
        normalized = logical_prefix.strip("/")
        commit = self.read_commit(commit_id or self.resolve_ref(ref))
        it = (
            self.store.iter_entries_for_prefix(commit.tree, normalized)
            if normalized
            else self.store.iter_all_entries(commit.tree)
        )
        return {entry.path: entry for entry in it}

    def resolve_entry(
        self, ref: str, logical_path: str, *, commit_id: str | None = None
    ) -> Entry | None:
        normalized = logical_path.strip("/")
        if not normalized:
            return None
        commit = self.read_commit(commit_id or self.resolve_ref(ref))
        return self.store.lookup_entry(commit.tree, normalized)

    def read_blob(self, blob_hash: str) -> bytes:
        payload = self.store.read_blob_bytes(blob_hash)
        actual = blake3(payload).hexdigest()
        if actual != blob_hash:
            raise IntegrityError(
                f"read_blob: hash mismatch (expected {blob_hash}, got {actual})"
            )
        return payload

    def open_blob_stream(self, blob_hash: str) -> BinaryIO:
        return self.store.open_blob(blob_hash)

    def iter_cat(
        self, ref: str, path: str, *, chunk_size: int = DEFAULT_CHUNK_SIZE
    ) -> Iterator[bytes]:
        entry = self.resolve_entry(ref, path)
        if entry is None:
            raise NotFoundError(f"Path not found in ref '{ref}': {path}")
        if entry.blob_hash:
            hasher = blake3()
            with self.open_blob_stream(entry.blob_hash) as handle:
                while chunk := handle.read(chunk_size):
                    hasher.update(chunk)
                    yield chunk
            actual = hasher.hexdigest()
            if actual != entry.blob_hash:
                raise IntegrityError(
                    "read_blob: hash mismatch "
                    f"(expected {entry.blob_hash}, got {actual})"
                )
            return
        if entry.source_uri:
            with open_source_uri(
                entry.source_uri, endpoint_url=self.entries._endpoint()
            ) as handle:
                while chunk := handle.read(chunk_size):
                    yield chunk
            return
        raise NotFoundError(f"Entry has no readable content: {path}")

    def cat(self, ref: str, path: str) -> bytes:
        entry = self.resolve_entry(ref, path)
        if entry is None:
            raise NotFoundError(f"Path not found in ref '{ref}': {path}")
        if entry.blob_hash:
            return self.read_blob(entry.blob_hash)
        if entry.source_uri:
            with open_source_uri(
                entry.source_uri, endpoint_url=self.entries._endpoint()
            ) as handle:
                return handle.read()
        raise NotFoundError(f"Entry has no readable content: {path}")

    def reflog(self, branch: str | None = None) -> Iterator[str]:
        yield from self.client_state.iter_reflog(branch or self.current_branch())


# ── Lifecycle helpers ─────────────────────────────────────────────────────


def _default_remote_client_root(worktree_root: Path, repo_uri: str) -> Path:
    del worktree_root
    repo_id = blake3(repo_uri.rstrip("/").encode("utf-8")).hexdigest()[:16]
    override = os.environ.get("REFLAKE_CLIENT_DIR")
    if override:
        base = Path(override).expanduser().resolve()
    else:
        xdg = os.environ.get("XDG_CACHE_HOME")
        cache_home = Path(xdg).expanduser() if xdg else Path.home() / ".cache"
        base = cache_home / "reflake"
    return base / "clients" / repo_id


def _build_promisor_store(
    promisor_url: str,
    *,
    endpoint_url: str | None = None,
    **store_options: Any,
) -> ObjectStore | None:
    if is_remote_uri(promisor_url):
        return remote_store(promisor_url, endpoint_url=endpoint_url, **store_options)
    source_path = local_path_from_uri(promisor_url).expanduser().resolve()
    if (source_path / ".reflake").is_dir():
        return local_store(source_path)
    return None


def _find_repo_root(start: str | Path, *, must_exist: bool = False) -> Path:
    current = Path(start).resolve()
    while True:
        if (current / ".reflake").is_dir():
            return current
        if current.parent == current:
            if must_exist:
                raise NotFoundError(f"not a reflake repository: {start}")
            return Path(start).resolve()
        current = current.parent


def init_repository(
    root: str | Path,
    *,
    default_branch: str = "main",
    identity: str = "content",
    remote_url: str | None = None,
    endpoint_url: str | None = None,
) -> Path:
    """Initialize a local (or remote-linked) repository idempotently."""
    if isinstance(root, str) and is_remote_uri(root):
        raise ValueError(
            "init_repository creates a local repository directory. "
            "Pass remote_url=... or use `reflake --repo <uri> init`."
        )
    default_branch = validate_branch_name(default_branch)
    repo_root = Path(root).resolve()
    ReflakeLayout.initialize(repo_root, create_dirs=remote_url is None)
    if not (repo_root / ".reflake" / "config.json").exists():
        ReflakeConfig(remote_url=remote_url, endpoint_url=endpoint_url).save(repo_root)
    store: ObjectStore = (
        remote_store(remote_url, endpoint_url=endpoint_url)
        if remote_url
        else local_store(repo_root)
    )
    if store.read_repo_format_bytes() is None:
        store.write_repo_format_bytes(
            RepoFormat(default_branch=default_branch, identity=identity).to_json()
        )
    if store.read_branch_ref(default_branch) is None:
        store.compare_and_set_branch_ref(default_branch, None, expected_commit_id=None)
    return repo_root


def create_repository(
    root: str | Path, *, default_branch: str = "main", **open_kwargs: Any
) -> ReflakeRepository:
    if not (isinstance(root, str) and is_remote_uri(root)):
        init_repository(root, default_branch=default_branch)
    return open_repository(root, **open_kwargs)


def open_repository(
    root: str | Path,
    *,
    worktree: str | Path | None = None,
    client_root: str | Path | None = None,
    endpoint_url: str | None = None,
    store: ObjectStore | None = None,
    must_exist: bool | None = None,
    validate_format: bool = True,
    **store_options: Any,
) -> ReflakeRepository:
    """Open a local or remote (``s3://``, ``gs://``, ``az://``, ``http://``) repo."""
    if store is not None:
        wt = Path(worktree or root).resolve()
        cs = Path(client_root).resolve() if client_root else wt
        return ReflakeRepository(
            wt,
            store=store,
            client_state=LocalClientState(cs),
            validate_format=validate_format,
            endpoint_url=endpoint_url,
        )

    if isinstance(root, str) and is_remote_uri(root):
        wt = Path(worktree or ".").resolve()
        cs = (
            Path(client_root).resolve()
            if client_root
            else _default_remote_client_root(wt, root)
        )
        r_store = remote_store(root, endpoint_url=endpoint_url, **store_options)
        if must_exist:
            if (
                r_store.read_repo_format_bytes() is None
                and next(r_store.iter_branches(), None) is None
            ):
                raise NotFoundError(f"not a reflake repository: {root}")
        return ReflakeRepository(
            wt,
            store=r_store,
            client_state=LocalClientState(cs),
            validate_format=validate_format,
            endpoint_url=endpoint_url,
        )

    strict = True if must_exist is None else must_exist
    if str(root) == ".":
        cwd = Path(".").resolve()
        root = (
            str(cwd)
            if (cwd / ".reflake").is_dir()
            else _find_repo_root(".", must_exist=strict)
        )
    repo_root = Path(root).resolve()
    if strict and not (repo_root / ".reflake").is_dir():
        raise NotFoundError(f"not a reflake repository: {repo_root}")

    config = ReflakeConfig.load(repo_root)
    wt = Path(worktree).resolve() if worktree else repo_root
    cs = Path(client_root).resolve() if client_root else repo_root

    if config is not None and config.remote_url:
        ep = endpoint_url or config.endpoint_url
        r_store = remote_store(config.remote_url, endpoint_url=ep, **store_options)
        return ReflakeRepository(
            wt,
            store=r_store,
            client_state=LocalClientState(cs),
            validate_format=validate_format,
            endpoint_url=ep,
        )

    ep = endpoint_url or (config.endpoint_url if config is not None else None)
    promisor = (
        _build_promisor_store(config.promisor_url, endpoint_url=ep, **store_options)
        if config is not None and config.promisor_url
        else None
    )
    return ReflakeRepository(
        wt,
        store=local_store(repo_root, promisor=promisor),
        client_state=LocalClientState(cs),
        validate_format=validate_format,
        endpoint_url=ep,
    )
