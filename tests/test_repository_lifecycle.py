"""Repository lifecycle: opening must never mutate, first commit creates ref."""

from __future__ import annotations

from pathlib import Path

from reflake.core import create_repository, open_repository
from reflake.core.repository import ReflakeRepository
from reflake.core.storage import local_store


def test_open_does_not_recreate_missing_local_branch_ref(tmp_path: Path) -> None:
    create_repository(tmp_path)
    store = local_store(tmp_path)
    (tmp_path / ".reflake" / "refs" / "heads" / "main").unlink()
    assert list(store.iter_branches()) == []

    open_repository(tmp_path)

    assert list(store.iter_branches()) == []


def test_open_does_not_create_objects_in_remote_store(
    tmp_path: Path, memory_remote
) -> None:
    hub = memory_remote()

    open_repository("s3://demo-bucket/some/prefix", worktree=tmp_path)

    assert hub.keys() == []


def test_first_commit_creates_unborn_branch_ref(tmp_path: Path) -> None:
    repo = ReflakeRepository(tmp_path)
    (tmp_path / "a.txt").write_text("payload")

    commit_id = repo.commit("first commit")

    assert repo.head_commit() == commit_id
    assert repo.resolve_ref("main") == commit_id
    assert repo.resolve_entry("main", "a.txt") is not None


def test_status_works_before_the_first_commit(tmp_path: Path) -> None:
    repo = ReflakeRepository(tmp_path)
    (tmp_path / "a.txt").write_text("payload")

    status = repo.status()
    assert status.added == ["a.txt"]


def test_remote_first_commit_creates_only_expected_objects(
    tmp_path: Path, memory_remote
) -> None:
    hub = memory_remote()
    worktree = tmp_path / "worktree"
    worktree.mkdir()
    repo = open_repository("s3://demo-bucket/some/prefix", worktree=worktree)

    (worktree / "a.txt").write_text("payload")
    repo.commit("first commit")

    keys = set(hub.keys())
    assert "some/prefix/refs/heads/main" in keys
    assert any(key.startswith("some/prefix/blobs/") for key in keys)
    assert any(key.startswith("some/prefix/trees/") for key in keys)
    assert any(key.startswith("some/prefix/commits/") for key in keys)
