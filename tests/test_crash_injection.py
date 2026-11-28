"""Crash-injection & lazy promisor hydration tests across all publish waves."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import reflake.core.tree as tree_mod
from reflake import (
    IntegrityError,
    StorageError,
    create_repository,
    open_repository,
    pull,
    push,
)
from reflake.cli import run_cli
from reflake.core.storage import ObstoreObjectStore


class SimulatedCrashError(StorageError):
    """Injected mid-wave crash during object or ref publication."""


@contextmanager
def fault_inject_store(store: ObstoreObjectStore, fail_at: int):
    """Fail deterministically on the *fail_at*-th mutating store call."""
    counter = 0
    mutating_methods = (
        "write_blob_file",
        "write_blob_stream",
        "write_tree_bytes",
        "write_commit_bytes",
        "compare_and_set_branch_ref",
        "create_tag_ref",
    )
    originals = {name: getattr(store, name) for name in mutating_methods}

    def make_wrapper(orig: Callable[..., Any]) -> Callable[..., Any]:
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            nonlocal counter
            current = counter
            counter += 1
            if current == fail_at:
                raise SimulatedCrashError(f"Injected crash at write #{current}")
            return orig(*args, **kwargs)

        return wrapped

    for name, orig in originals.items():
        setattr(store, name, make_wrapper(orig))
    try:
        yield lambda: counter
    finally:
        for name, orig in originals.items():
            setattr(store, name, orig)


def _drive_fault_loop(
    *,
    target_store: ObstoreObjectStore,
    inspect_repo_fn: Callable[[], Any],
    expected_pre_head: str | None,
    operation_fn: Callable[[], Any],
) -> int:
    """Crash at every write index 0..K-1, asserting fsck invariants after each crash."""
    step = 0
    while True:
        with fault_inject_store(target_store, fail_at=step):
            try:
                operation_fn()
            except SimulatedCrashError:
                check_repo = inspect_repo_fn()
                assert check_repo.fsck(verify_blobs=True).ok
                assert check_repo.head_commit() == expected_pre_head
                step += 1
                assert step < 60, "Operation exceeded expected write bound"
                continue
            else:
                break

    assert step >= 2, "Fault loop should exercise multiple publish waves"
    final_repo = inspect_repo_fn()
    assert final_repo.fsck(verify_blobs=True).ok
    return step


def test_crash_injection_commit_transaction_promote_and_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tree_mod, "MAX_TREE_ENTRIES", 2)

    # 1. Fault-inject bucketed multi-file content commit.
    r_commit_dir = tmp_path / "commit_repo"
    r_commit_dir.mkdir()
    for i in range(5):
        (r_commit_dir / f"f_{i}.txt").write_text(f"payload-{i}")
    repo = create_repository(r_commit_dir)

    _drive_fault_loop(
        target_store=repo.store,  # type: ignore[arg-type]
        inspect_repo_fn=lambda: open_repository(r_commit_dir),
        expected_pre_head=None,
        operation_fn=lambda: repo.commit("atomic commit"),
    )
    c1 = repo.head_commit()
    assert c1 is not None

    # 2. Fault-inject multi-op Transaction (add + mv + rm).
    ext = tmp_path / "ext.txt"
    ext.write_text("external-bytes")
    tx_repo = open_repository(r_commit_dir)

    def run_tx() -> None:
        with tx_repo.transaction("atomic tx") as tx:
            tx.add([str(ext)], destination_path="added.txt")
            tx.mv("f_0.txt", "renamed_0.txt")
            tx.rm(["f_1.txt"])

    _drive_fault_loop(
        target_store=tx_repo.store,  # type: ignore[arg-type]
        inspect_repo_fn=lambda: open_repository(r_commit_dir),
        expected_pre_head=c1,
        operation_fn=run_tx,
    )

    # 3. Fault-inject pointer promotion (`promote`).
    p_dir = tmp_path / "promote_repo"
    p_dir.mkdir()
    for i in range(4):
        (p_dir / f"p_{i}.txt").write_text(f"ptr-{i}")
    p_repo = create_repository(p_dir)
    p_base = p_repo.commit("pointers", identity_mode="pointer")
    _drive_fault_loop(
        target_store=p_repo.store,  # type: ignore[arg-type]
        inspect_repo_fn=lambda: open_repository(p_dir),
        expected_pre_head=str(p_base),
        operation_fn=lambda: p_repo.promote("main"),
    )
    assert open_repository(p_dir).verify().candidate_entries == 0

    # 4. Fault-inject 3-way merge + verify GC cleans any mid-crash orphans.
    p_repo.branch("feature")
    p_repo.checkout("feature")
    (p_dir / "feat.txt").write_text("feat-data")
    p_repo.commit("feat", ["feat.txt"])
    p_repo.checkout("main")
    (p_dir / "main_extra.txt").write_text("main-data")
    m_head = p_repo.commit("main extra", ["main_extra.txt"])

    _drive_fault_loop(
        target_store=p_repo.store,  # type: ignore[arg-type]
        inspect_repo_fn=lambda: open_repository(p_dir),
        expected_pre_head=str(m_head),
        operation_fn=lambda: p_repo.merge("feature", "main"),
    )
    p_repo.gc(dry_run=False, grace_seconds=0)
    assert p_repo.fsck(verify_blobs=True).ok


def test_crash_injection_push_and_pull_waves(
    tmp_path: Path, memory_remote, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fault-inject remote push & local pull at every wave; refs never outrun blobs."""
    monkeypatch.setattr(tree_mod, "MAX_TREE_ENTRIES", 2)
    memory_remote()

    src_dir = tmp_path / "src"
    src_dir.mkdir()
    for i in range(5):
        (src_dir / f"item_{i}.txt").write_text(f"wave-data-{i}")
    src = create_repository(src_dir)
    src.commit("seed waves")
    src.tag("v1")

    remote_uri = "s3://demo-bucket/repos/crash-sync"
    remote_repo = open_repository(remote_uri, worktree=tmp_path)

    # Fault-inject `push` against the shared remote MemoryStore.
    _drive_fault_loop(
        target_store=remote_repo.store,  # type: ignore[arg-type]
        inspect_repo_fn=lambda: open_repository(remote_uri, worktree=tmp_path),
        expected_pre_head=None,
        operation_fn=lambda: push(src, remote_repo),
    )
    assert remote_repo.fsck(verify_blobs=True).ok

    # Fault-inject tag `push`.
    step = 0
    while True:
        with fault_inject_store(remote_repo.store, fail_at=step):  # type: ignore[arg-type]
            try:
                push(src, remote_repo, ref="v1")
            except SimulatedCrashError:
                assert (
                    open_repository(remote_uri, worktree=tmp_path)
                    .fsck(verify_blobs=True)
                    .ok
                )
                step += 1
                continue
            else:
                break

    # Fault-inject `pull` into a clean local destination.
    dst_dir = tmp_path / "dst"
    dst_dir.mkdir()
    dst = create_repository(dst_dir)
    _drive_fault_loop(
        target_store=dst.store,  # type: ignore[arg-type]
        inspect_repo_fn=lambda: open_repository(dst_dir),
        expected_pre_head=None,
        operation_fn=lambda: pull(dst, remote_uri),
    )
    assert dst.fsck(verify_blobs=True).ok
    dst.gc(dry_run=False, grace_seconds=0)
    assert dst.fsck(verify_blobs=True).ok


def test_lazy_promisor_reads_and_default_remote_sync(
    tmp_path: Path, memory_remote, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Metadata-only clones lazily hydrate blobs, stream VFS, and sync."""
    hub = memory_remote()
    origin_dir = tmp_path / "origin"
    origin_dir.mkdir()
    (origin_dir / "small.txt").write_text("lazy-hello")
    (origin_dir / "unrequested.txt").write_text("never-fetched")
    pq.write_table(
        pa.table({"id": [10, 20, 30], "tag": ["x", "y", "z"]}),
        origin_dir / "metrics.parquet",
    )

    remote_uri = "s3://demo-bucket/repos/promisor-demo"
    monkeypatch.chdir(origin_dir)
    assert run_cli(["--repo", remote_uri, "init"]) == 0
    assert run_cli(["--repo", remote_uri, "commit", "-m", "seed"]) == 0
    capsys.readouterr()

    # Metadata-only clone downloads 0 blobs upfront.
    clone_dir = tmp_path / "cloned"
    assert run_cli(["clone", remote_uri, str(clone_dir)]) == 0
    capsys.readouterr()

    cloned = open_repository(clone_dir)
    assert list(cloned.store.iter_object_ids("blob")) == []

    # Un-hydrated resolve_storage_uris points at remote S3 blob URI!
    uris_before = cloned.resolve_storage_uris("main", "small.txt")
    assert uris_before["small.txt"].startswith(f"{remote_uri}/blobs/")

    # DuckDB queries Parquet over local clone's VFS via ranged promisor reads
    # WITHOUT downloading/caching the full blob into local `.reflake/blobs/`!
    duckdb.register_filesystem(cloned.vfs("cloned"))
    try:
        rows = duckdb.sql(
            "SELECT sum(id) FROM read_parquet('reflake://cloned@main/metrics.parquet')"
        ).fetchall()
    finally:
        duckdb.unregister_filesystem("reflake")
    assert rows == [(60,)]
    assert list(cloned.store.iter_object_ids("blob")) == []

    # `cat` lazily hydrates & caches ONLY `small.txt` (verified by Blake3).
    assert cloned.cat("main", "small.txt") == b"lazy-hello"
    small_entry = cloned.resolve_entry("main", "small.txt")
    unreq_entry = cloned.resolve_entry("main", "unrequested.txt")
    assert small_entry is not None and small_entry.blob_hash is not None
    assert unreq_entry is not None and unreq_entry.blob_hash is not None
    assert cloned.store.object_exists("blob", small_entry.blob_hash)
    assert not cloned.store.object_exists("blob", unreq_entry.blob_hash)

    # Corrupting `unrequested.txt` on remote is caught by Blake3 before caching locally!
    bad_key = (
        f"repos/promisor-demo/blobs/"
        f"{unreq_entry.blob_hash[:2]}/{unreq_entry.blob_hash[2:]}"
    )
    hub.put(f"s3://demo-bucket/{bad_key}", b"tampered-remote-bytes")
    with pytest.raises(IntegrityError, match="hash mismatch"):
        cloned.cat("main", "unrequested.txt")
    assert not cloned.store.object_exists("blob", unreq_entry.blob_hash)

    # Restore valid remote bytes, commit locally, and run argument-less `push`/`pull`.
    hub.put(f"s3://demo-bucket/{bad_key}", b"never-fetched")
    (clone_dir / "from_clone.txt").write_text("from-clone")
    assert (
        run_cli(
            ["--repo", str(clone_dir), "commit", "-m", "local edit", "from_clone.txt"]
        )
        == 0
    )
    assert run_cli(["--repo", str(clone_dir), "push"]) == 0
    assert run_cli(["--repo", str(clone_dir), "pull"]) == 0
    capsys.readouterr()
    assert open_repository(remote_uri).cat("main", "from_clone.txt") == b"from-clone"
