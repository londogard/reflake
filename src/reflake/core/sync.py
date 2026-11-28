"""Push, pull, and fetch between any two obstore-backed Reflake repositories."""

from __future__ import annotations

import threading
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import msgspec

from .config import ReflakeConfig
from .models import (
    ConflictError,
    NotFoundError,
    RepositoryObjectKind,
    SyncResult,
)
from .storage import ObjectStore, is_remote_uri
from .utils import (
    EXISTENCE_PROBE_THRESHOLD,
    is_ancestor_commit,
    missing_object_ids,
    run_bounded,
)

if TYPE_CHECKING:
    from .repository import ReflakeRepository


def _record_promisor_if_local(
    dst_repo: ReflakeRepository,
    remote_uri: str,
    endpoint_url: str | None,
) -> None:
    if dst_repo.store.is_remote or not remote_uri:
        return
    cfg = ReflakeConfig.load(dst_repo.client_state.root) or ReflakeConfig()
    normalized = (
        remote_uri
        if is_remote_uri(remote_uri) or remote_uri.startswith("file://")
        else str(Path(remote_uri).expanduser().resolve())
    )
    new_ep = endpoint_url or cfg.endpoint_url
    if cfg.promisor_url != normalized or cfg.endpoint_url != new_ep:
        updated = msgspec.structs.replace(
            cfg, promisor_url=normalized, endpoint_url=new_ep
        )
        updated.save(dst_repo.client_state.root)
    if getattr(dst_repo.store, "promisor", None) is None:
        from .repository import _build_promisor_store

        promisor = _build_promisor_store(normalized, endpoint_url=new_ep)
        if promisor is not None and hasattr(dst_repo.store, "promisor"):
            dst_repo.store.promisor = promisor  # type: ignore[attr-defined]


def _resolve_remote(
    repo: ReflakeRepository,
    remote: str | ReflakeRepository,
    *,
    endpoint_url: str | None = None,
    validate_format: bool = True,
    must_exist: bool = False,
) -> tuple[ReflakeRepository, str]:
    if not isinstance(remote, str):
        return remote, getattr(remote.store, "uri", None) or str(remote.root)
    from .repository import open_repository

    return (
        open_repository(
            remote,
            worktree=repo.root,
            endpoint_url=endpoint_url,
            validate_format=validate_format,
            must_exist=must_exist,
        ),
        remote,
    )


def _collect_missing_commits(
    src_repo: ReflakeRepository,
    dst_repo: ReflakeRepository,
    commit_id: str,
    *,
    stop_at: str | None = None,
) -> list[str]:
    reachable: set[str] = set()
    stack = [commit_id]
    while stack:
        current = stack.pop()
        if current in reachable or (stop_at is not None and current == stop_at):
            continue
        reachable.add(current)
        stack.extend(src_repo.read_commit(current).parents)
    if not reachable:
        return []
    missing = list(
        missing_object_ids(
            dst_repo.store, "commit", reachable, threshold=EXISTENCE_PROBE_THRESHOLD
        )
    )
    missing.sort(key=src_repo.refs.generation_of)
    return missing


def _copy_object(
    src: ObjectStore, dst: ObjectStore, kind: RepositoryObjectKind, oid: str
) -> None:
    match kind:
        case "blob":
            src_uri = src.object_uri("blob", oid)
            if src_uri and is_remote_uri(src_uri) and dst.shares_bucket(src_uri):
                if dst.object_exists("blob", oid) or dst.copy_blob_from(src_uri, oid):
                    return
            if src.local_root is not None:
                dst.write_blob_file(oid, src.blob_path(oid), if_missing=True)
                return
            with src.open_blob(oid) as stream:
                dst.write_blob_stream(oid, stream, if_missing=True)
        case "tree":
            if (payload := src.read_tree_bytes(oid)) is not None:
                dst.write_tree_bytes(oid, payload, if_missing=True)
        case "commit":
            if (payload := src.read_commit_bytes(oid)) is not None:
                dst.write_commit_bytes(oid, payload, if_missing=True)


def _transfer_missing(
    src_repo: ReflakeRepository,
    dst_repo: ReflakeRepository,
    tip_commit_id: str,
    *,
    include_blobs: bool = True,
    stop_at: str | None = None,
    progress: Callable[[int, int], None] | None = None,
) -> tuple[int, int]:
    missing_commits = _collect_missing_commits(
        src_repo, dst_repo, tip_commit_id, stop_at=stop_at
    )
    plan_commits = missing_commits or [tip_commit_id]
    root_trees = [src_repo.read_commit(cid).tree for cid in plan_commits]

    exclude_trees: set[str] | None = None
    if stop_at is not None and dst_repo.store.object_exists("commit", stop_at):
        try:
            stop_tree = src_repo.read_commit(stop_at).tree
            exclude_trees = set(src_repo.tree_writer.iter_tree_hashes(stop_tree))
        except NotFoundError:
            exclude_trees = None

    trees, blobs = src_repo.tree_writer.collect_reachable_objects(
        root_trees, exclude_trees=exclude_trees
    )

    if include_blobs:
        missing_blobs = sorted(
            missing_object_ids(
                dst_repo.store, "blob", blobs, threshold=EXISTENCE_PROBE_THRESHOLD
            )
        )
    else:
        missing_blobs = []
    missing_trees = sorted(
        missing_object_ids(
            dst_repo.store, "tree", trees, threshold=EXISTENCE_PROBE_THRESHOLD
        )
    )

    waves: list[tuple[RepositoryObjectKind, list[str]]] = []
    if missing_blobs:
        waves.append(("blob", missing_blobs))
    if missing_trees:
        waves.append(("tree", missing_trees))
    if missing_commits:
        waves.append(("commit", missing_commits))

    total = sum(len(ids) for _, ids in waves)
    if total:
        done = 0
        lock = threading.Lock()
        for kind, ids in waves:

            def copy_one(oid: str, *, _kind: RepositoryObjectKind = kind) -> None:
                nonlocal done
                _copy_object(src_repo.store, dst_repo.store, _kind, oid)
                if progress is not None:
                    with lock:
                        done += 1
                        progress(done, total)

            run_bounded(copy_one, ids)

    return len(missing_commits), len(missing_blobs)


def _is_ancestor_in(ancestor: str, descendant: str, repo: ReflakeRepository) -> bool:
    def read_commit(cid: str):
        try:
            return repo.read_commit(cid)
        except NotFoundError:
            return None

    return is_ancestor_commit(ancestor, descendant, read_commit=read_commit)


def _verify_fast_forward(
    src_repo: ReflakeRepository,
    dst_repo: ReflakeRepository,
    branch: str,
    target_commit_id: str,
) -> bool:
    dst_state = dst_repo.store.read_branch_ref(branch)
    dst_head = dst_state.commit_id if dst_state else None
    if dst_head == target_commit_id:
        return False
    if dst_head is not None and not _is_ancestor_in(
        dst_head, target_commit_id, src_repo
    ):
        raise ConflictError(
            f"Cannot fast-forward '{branch}' from {dst_head} to {target_commit_id}: "
            "current head is not an ancestor of target",
            branch=branch,
            expected=dst_head,
            current=target_commit_id,
        )
    return True


def _sync_tag(
    *,
    src_repo: ReflakeRepository,
    dst_repo: ReflakeRepository,
    remote_uri: str,
    tag: str,
    commit_id: str,
    location_label: str,
    include_blobs: bool = True,
    progress: Callable[[int, int], None] | None,
) -> SyncResult:
    partial_key = f"tag__{tag}"
    existing = dst_repo.store.read_tag_ref(tag)
    if existing is not None:
        if existing != commit_id:
            raise ValueError(
                f"Tag '{tag}' already exists {location_label} at {existing}; "
                "tags are immutable"
            )
        if not (include_blobs and dst_repo.client_state.is_partial(partial_key)):
            return SyncResult(remote_uri, tag, commit_id, 0, 0, updated=False)
        commits, blobs = _transfer_missing(
            src_repo,
            dst_repo,
            commit_id,
            include_blobs=True,
            progress=progress,
        )
        dst_repo.client_state.clear_partial(partial_key)
        return SyncResult(remote_uri, tag, commit_id, commits, blobs, updated=False)

    commits, blobs = _transfer_missing(
        src_repo,
        dst_repo,
        commit_id,
        include_blobs=include_blobs,
        progress=progress,
    )
    if include_blobs:
        dst_repo.client_state.clear_partial(partial_key)
    else:
        dst_repo.client_state.mark_partial(partial_key)
    if not dst_repo.store.create_tag_ref(tag, commit_id):
        winner = dst_repo.store.read_tag_ref(tag)
        if winner != commit_id:
            raise ValueError(
                f"Tag '{tag}' already exists {location_label} at {winner}; "
                "tags are immutable"
            )
        return SyncResult(remote_uri, tag, commit_id, 0, 0, updated=False)
    return SyncResult(remote_uri, tag, commit_id, commits, blobs, updated=True)


def push(
    repo: ReflakeRepository,
    remote: str | ReflakeRepository,
    ref: str | None = None,
    *,
    endpoint_url: str | None = None,
    progress: Callable[[int, int], None] | None = None,
) -> SyncResult:
    """Push a branch or tag to a remote repository."""
    name = ref or repo.current_branch()
    remote_repo, remote_uri = _resolve_remote(
        repo, remote, endpoint_url=endpoint_url, validate_format=False, must_exist=False
    )
    remote_repo._ensure_repo_format_marker()

    branch_state = repo.store.read_branch_ref(name)
    if branch_state is None:
        tag_commit = repo.store.read_tag_ref(name)
        if tag_commit is None:
            raise NotFoundError(f"Unknown ref: {name}")
        return _sync_tag(
            src_repo=repo,
            dst_repo=remote_repo,
            remote_uri=remote_uri,
            tag=name,
            commit_id=tag_commit,
            location_label="on the remote",
            include_blobs=True,
            progress=progress,
        )
    if branch_state.commit_id is None:
        raise ValueError(f"Branch '{name}' has no commits to push")

    local_cid = branch_state.commit_id
    remote_state = remote_repo.store.read_branch_ref(name)
    dst_head = remote_state.commit_id if remote_state else None
    if not _verify_fast_forward(repo, remote_repo, name, local_cid):
        return SyncResult(remote_uri, name, local_cid, 0, 0, updated=False)

    commits, blobs = _transfer_missing(
        repo, remote_repo, local_cid, stop_at=dst_head, progress=progress
    )
    updated = remote_repo.fast_forward_branch(name, local_cid, operation="push")
    return SyncResult(remote_uri, name, local_cid, commits, blobs, updated=updated)


def pull(
    repo: ReflakeRepository,
    remote: str | ReflakeRepository,
    ref: str | None = None,
    *,
    endpoint_url: str | None = None,
    metadata_only: bool = False,
    progress: Callable[[int, int], None] | None = None,
) -> SyncResult:
    """Pull a branch or tag from a remote repository."""
    name = ref or repo.current_branch()
    remote_repo, remote_uri = _resolve_remote(repo, remote, endpoint_url=endpoint_url)

    if metadata_only:
        _record_promisor_if_local(repo, remote_uri, endpoint_url)

    if remote_repo.store.read_branch_ref(name) is None:
        if (tag_commit := remote_repo.store.read_tag_ref(name)) is not None:
            return _sync_tag(
                src_repo=remote_repo,
                dst_repo=repo,
                remote_uri=remote_uri,
                tag=name,
                commit_id=tag_commit,
                location_label="locally",
                include_blobs=not metadata_only,
                progress=progress,
            )

    remote_cid = remote_repo.resolve_ref(name)
    local_state = repo.store.read_branch_ref(name)
    local_head = local_state.commit_id if local_state else None

    can_ff = _verify_fast_forward(remote_repo, repo, name, remote_cid)
    partial = repo.client_state.is_partial(name)
    if not can_ff and not partial:
        return SyncResult(remote_uri, name, remote_cid, 0, 0, updated=False)

    commits, blobs = _transfer_missing(
        remote_repo,
        repo,
        remote_cid,
        include_blobs=not metadata_only,
        stop_at=None if partial else local_head,
        progress=progress,
    )
    if metadata_only:
        repo.client_state.mark_partial(name)
    else:
        repo.client_state.clear_partial(name)

    updated = repo.fast_forward_branch(name, remote_cid, operation="pull")
    return SyncResult(remote_uri, name, remote_cid, commits, blobs, updated=updated)


def fetch(
    repo: ReflakeRepository,
    remote: str | ReflakeRepository,
    ref: str | None = None,
    *,
    endpoint_url: str | None = None,
    metadata_only: bool = False,
    progress: Callable[[int, int], None] | None = None,
) -> SyncResult:
    """Fetch objects from a remote repository without advancing local refs."""
    branch = ref or repo.current_branch()
    remote_repo, remote_uri = _resolve_remote(repo, remote, endpoint_url=endpoint_url)
    remote_cid = remote_repo.resolve_ref(branch)
    commits, blobs = _transfer_missing(
        remote_repo,
        repo,
        remote_cid,
        include_blobs=not metadata_only,
        progress=progress,
    )
    if metadata_only:
        _record_promisor_if_local(repo, remote_uri, endpoint_url)
        repo.client_state.mark_partial(branch)
    else:
        repo.client_state.clear_partial(branch)
    return SyncResult(remote_uri, branch, remote_cid, commits, blobs, updated=False)
