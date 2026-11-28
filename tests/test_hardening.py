"""Hardening regression tests: integrity, sync hydration, GC roots, VFS, and squash."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from reflake.core import (
    ConflictError,
    IntegrityError,
    NotFoundError,
    create_repository,
    fetch,
    init_repository,
    open_repository,
    pull,
    push,
)
from reflake.core.storage import memory_store
from reflake.core.vfs import ReflakeFileSystem


def test_gc_does_not_prune_reflog_only_commits(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("a")
    repo = create_repository(str(tmp_path))
    first = repo.commit("first")
    (tmp_path / "b.txt").write_text("b")
    second = repo.commit("second")
    repo.reset(first)

    repo.gc(dry_run=False, grace_seconds=0)
    assert repo.store.object_exists("commit", second)


def test_partial_push_is_repaired_before_the_ref_moves(
    tmp_path: Path, memory_remote
) -> None:
    hub = memory_remote()
    root = tmp_path / "repo"
    root.mkdir()
    (root / "a.txt").write_text("payload")
    repo = create_repository(str(root))
    repo.commit("c1")
    push(repo, "s3://demo-bucket/repo")

    # Simulate a crash after commits/trees were written but before blobs and ref CAS.
    for key in hub.keys():
        if "/blobs/" in key or key.endswith("/refs/heads/main"):
            hub.delete(f"s3://demo-bucket/{key}")

    retry_repo = open_repository(str(root))
    result = push(retry_repo, "s3://demo-bucket/repo")
    assert result.updated is True
    remote = open_repository(
        "s3://demo-bucket/repo",
        worktree=tmp_path / "remote",
        client_root=tmp_path / "cs",
    )
    assert remote.fsck().ok


def test_metadata_only_pull_hydrates_on_the_next_pull(
    tmp_path: Path, memory_remote
) -> None:
    memory_remote()
    source = tmp_path / "source"
    source.mkdir()
    (source / "a.txt").write_text("payload")
    repo_a = create_repository(str(source))
    repo_a.commit("seed")
    push(repo_a, "s3://demo-bucket/demo")

    target = tmp_path / "target"
    target.mkdir()
    repo_b = create_repository(str(target))
    meta = pull(repo_b, "s3://demo-bucket/demo", metadata_only=True)
    assert meta.blobs == 0
    assert repo_b.client_state.is_partial("main")
    entry = repo_b.resolve_entry("main", "a.txt")
    assert entry is not None
    assert not repo_b.store.object_exists("blob", entry.hash)

    hydrated = pull(repo_b, "s3://demo-bucket/demo")
    assert hydrated.updated is False
    assert hydrated.blobs == 1
    assert repo_b.cat("main", "a.txt") == b"payload"
    assert not repo_b.client_state.is_partial("main")


def test_fetch_repairs_missing_blobs(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    source = tmp_path / "source"
    source.mkdir()
    (source / "a.txt").write_text("payload")
    repo_a = create_repository(str(source))
    repo_a.commit("seed")
    push(repo_a, "s3://demo-bucket/demo")

    target = tmp_path / "target"
    target.mkdir()
    repo_b = create_repository(str(target))
    pull(repo_b, "s3://demo-bucket/demo", metadata_only=True)
    result = fetch(repo_b, "s3://demo-bucket/demo")
    assert result.blobs == 1
    assert repo_b.cat("main", "a.txt") == b"payload"


def test_tampered_tree_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("alpha")
    (tmp_path / "b.txt").write_text("beta")
    repo = create_repository(str(tmp_path))
    commit = repo.commit("base")
    tree = repo.read_commit(commit).tree
    repo.store.object_path("tree", tree).write_bytes(  # type: ignore[attr-defined]
        b'["b","a.txt","' + b"0" * 64 + b'",1]\n'
    )

    with pytest.raises(IntegrityError):
        list(open_repository(str(tmp_path)).store.iter_all_entries(tree))


def test_tampered_commit_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("alpha")
    repo = create_repository(str(tmp_path))
    commit = repo.commit("base")
    commit_path = repo.store.object_path("commit", commit)  # type: ignore[attr-defined]
    payload = json.loads(commit_path.read_text())
    payload["message"] = "tampered"
    commit_path.write_text(json.dumps(payload))

    with pytest.raises(IntegrityError):
        open_repository(str(tmp_path)).read_commit(commit)


def test_pointer_identity_is_stable_across_move(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("alpha")
    init_repository(tmp_path, identity="pointer")
    repo = open_repository(tmp_path)
    repo.commit("base")
    before = repo.resolve_entry("main", "a.txt")
    assert before is not None
    repo.mv("a.txt", "moved.txt", "move")
    after = repo.resolve_entry("main", "moved.txt")
    assert after is not None
    assert after.hash == before.hash
    assert repo.verify(drift_check=True).drifted_paths == []


def test_cross_bucket_remote_ingest_downloads_only_once(
    tmp_path: Path, memory_remote, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ingesting a remote object into a local repo streams it once, never twice."""
    memory_remote({"raw/sample.bin": b"hello-single-pass" * 100})
    import reflake.core.entries as entries_mod

    opens = 0
    real_open = entries_mod.open_source_uri

    def counting_open(*args, **kwargs):
        nonlocal opens
        opens += 1
        return real_open(*args, **kwargs)

    monkeypatch.setattr(entries_mod, "open_source_uri", counting_open)
    repo = create_repository(tmp_path)
    repo.commit("ingest", ["s3://demo-bucket/raw/sample.bin"], identity_mode="content")
    assert opens == 1
    assert repo.cat("main", "sample.bin") == b"hello-single-pass" * 100


def test_default_branch_cannot_traverse(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    root.mkdir()
    with pytest.raises(ValueError, match="invalid"):
        init_repository(root, default_branch="../../pwned")


def test_repository_is_relocatable(tmp_path: Path) -> None:
    original = tmp_path / "original"
    original.mkdir()
    (original / "a.txt").write_text("a")
    repo = create_repository(str(original))
    repo.commit("base")
    moved = tmp_path / "moved"
    shutil.move(str(original), str(moved))
    assert open_repository(str(moved)).head_commit() is not None


def test_status_does_not_report_ignored_committed_files_as_removed(
    tmp_path: Path,
) -> None:
    (tmp_path / "a.tmp").write_text("a")
    repo = create_repository(str(tmp_path))
    repo.commit("base")
    (tmp_path / ".reflakeignore").write_text("*.tmp\n")
    status = open_repository(str(tmp_path)).status()
    assert status.removed == []
    repo.commit("ignore added")
    assert repo.resolve_entry("main", "a.tmp") is not None


def test_vfs_directories_and_glob(tmp_path: Path) -> None:
    (tmp_path / "d").mkdir()
    (tmp_path / "d" / "a.txt").write_text("a")
    (tmp_path / "b.txt").write_text("b")
    repo = create_repository(str(tmp_path))
    repo.commit("base")
    repo.branch("feature-x")
    repo.checkout("feature-x")
    (tmp_path / "x.txt").write_text("x")
    repo.commit("feature", ["x.txt"])

    fs = ReflakeFileSystem(dataset_roots={"ds": tmp_path})
    root = fs.ls("reflake://ds@main", detail=False)
    assert "reflake://ds@main/d" in root
    assert fs.isdir("reflake://ds@main/d")
    assert not fs.isdir("reflake://ds@main/b.txt")
    assert fs.glob("reflake://ds@main/*.txt") == ["reflake://ds@main/b.txt"]
    with fs.open("reflake://ds@feature-x/x.txt", "rb") as handle:
        assert handle.read() == b"x"


def test_remote_must_exist_is_opt_in(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    open_repository("s3://demo-bucket/missing", worktree=tmp_path)
    with pytest.raises(NotFoundError):
        open_repository("s3://demo-bucket/missing", worktree=tmp_path, must_exist=True)


def test_transaction_and_o1_squash(tmp_path: Path) -> None:
    """Atomic Transaction batches add/rm/mv, and O(1) squash collapses history."""
    (tmp_path / "a.txt").write_text("alpha")
    (tmp_path / "b.txt").write_text("beta")
    repo = create_repository(str(tmp_path))
    c1 = repo.commit("base")

    (tmp_path / "c.txt").write_text("gamma")
    with repo.transaction("batch step") as tx:
        tx.add(["c.txt"])
        tx.rm(["a.txt"])
        tx.mv("b.txt", "b_renamed.txt")
    c2 = tx.commit_id
    assert c2 is not None
    assert sorted(repo.resolve_entries("main")) == ["b_renamed.txt", "c.txt"]

    (tmp_path / "d.txt").write_text("delta")
    c3 = repo.commit("extra", ["d.txt"])
    tree_before_squash = repo.read_commit(c3).tree

    squashed = repo.squash(c1, "squashed release")
    assert squashed.base_commit_id == c1
    assert squashed.previous_commit_id == c3
    assert repo.head_commit() == squashed.commit_id
    # O(1) squash reuses the exact tree hash without rewriting a single tree node!
    sq_commit = repo.read_commit(squashed.commit_id)
    assert sq_commit.tree == tree_before_squash
    assert sq_commit.parents == (c1,)
    assert [c.message for c in repo.log("main")] == ["squashed release", "base"]

    # Non-ancestor squash is rejected.
    with pytest.raises(ValueError, match="not an ancestor"):
        repo.squash(c3, "bad")


def test_memory_store_optimistic_concurrency_conflict(tmp_path: Path) -> None:
    shared_store = memory_store()
    wt_a = tmp_path / "a"
    wt_b = tmp_path / "b"
    wt_a.mkdir()
    wt_b.mkdir()
    (wt_a / "f.txt").write_text("v1")

    repo_a = open_repository(wt_a, store=shared_store)
    c1 = repo_a.commit("c1")

    repo_b = open_repository(wt_b, store=shared_store)
    (wt_b / "f.txt").write_text("v2")
    c2 = repo_b.commit("c2")
    assert c2 != c1

    # Simulate stale CAS directly on tree_writer
    with pytest.raises(ConflictError):
        repo_a.tree_writer.write_commit_object(
            branch="main",
            message="stale",
            parent_commit=c1,
            tree_hash=repo_a.read_commit(c1).tree,
            expected_commit_id=c1,
            operation="commit",
        )
