"""Tests for push, pull, and fetch sync operations over obstore MemoryStore."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from conftest import head_commit

from reflake.cli import run_cli
from reflake.core import (
    ConflictError,
    NotFoundError,
    SyncResult,
    create_repository,
    fetch,
    pull,
    push,
)
from reflake.core.storage import memory_store


def test_push_blobs_and_commits_to_remote(
    tmp_path: Path, capsys, monkeypatch, memory_remote
) -> None:
    hub = memory_remote()
    monkeypatch.chdir(tmp_path)

    (tmp_path / "a.txt").write_text("alpha")
    (tmp_path / "b.txt").write_text("beta")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "initial"]) == 0
    commit_id = head_commit(capsys, tmp_path)

    repo = create_repository(str(tmp_path))
    result = push(repo, "s3://demo-bucket/repos/test")

    assert isinstance(result, SyncResult)
    assert result.updated is True
    assert result.commits == 1
    assert result.blobs == 2

    keys = set(hub.keys())
    assert f"repos/test/commits/{commit_id}.json" in keys
    assert any(k.startswith("repos/test/trees/") for k in keys)
    assert any(k.startswith("repos/test/blobs/") for k in keys)
    assert "repos/test/refs/heads/main" in keys


def test_push_with_no_commits_raises(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    repo = create_repository(str(tmp_path))
    with pytest.raises(ValueError, match="no commits"):
        push(repo, "s3://demo-bucket/repos/test")


def test_push_is_idempotent(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    (tmp_path / "x.txt").write_text("data")
    repo = create_repository(str(tmp_path))
    repo.commit("first")

    r1 = push(repo, "s3://demo-bucket/repos/test")
    assert r1.updated is True and r1.commits == 1

    r2 = push(repo, "s3://demo-bucket/repos/test")
    assert r2.updated is False and r2.commits == 0 and r2.blobs == 0


def test_push_multiple_commits(tmp_path: Path, memory_remote) -> None:
    hub = memory_remote()
    (tmp_path / "f.txt").write_text("v1")
    repo = create_repository(str(tmp_path))
    c1 = repo.commit("c1")
    (tmp_path / "f.txt").write_text("v2")
    c2 = repo.commit("c2")

    result = push(repo, "s3://demo-bucket/repos/test")
    assert result.commits == 2 and result.updated is True

    keys = set(hub.keys())
    assert f"repos/test/commits/{c1}.json" in keys
    assert f"repos/test/commits/{c2}.json" in keys


def test_pull_and_restore_roundtrip(
    tmp_path: Path, capsys, monkeypatch, memory_remote
) -> None:
    memory_remote()
    repo_a = tmp_path / "repo_a"
    repo_a.mkdir()
    (repo_a / "hello.txt").write_text("world")
    (repo_a / "sub").mkdir()
    (repo_a / "sub" / "nested.txt").write_text("deep")
    a = create_repository(repo_a)
    a.commit("initial")
    assert push(a, "s3://demo-bucket/repos/test").updated is True

    repo_b = tmp_path / "repo_b"
    repo_b.mkdir()
    create_repository(repo_b)
    monkeypatch.chdir(repo_b)

    assert (
        run_cli(
            ["--repo", str(repo_b), "--json", "pull", "s3://demo-bucket/repos/test"]
        )
        == 0
    )
    payload = json.loads(capsys.readouterr().out)
    assert (
        payload["commits"] == 1 and payload["blobs"] == 2 and payload["updated"] is True
    )

    assert run_cli(["--repo", str(repo_b), "restore"]) == 0
    assert "Restored 2 file(s)" in capsys.readouterr().out
    assert (repo_b / "hello.txt").read_text() == "world"
    assert (repo_b / "sub" / "nested.txt").read_text() == "deep"

    # Second pull is a no-op.
    r2 = pull(create_repository(repo_b), "s3://demo-bucket/repos/test")
    assert r2.updated is False and r2.commits == 0 and r2.blobs == 0


def test_pull_missing_remote_branch_raises(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    (tmp_path / "a.txt").write_text("x")
    repo = create_repository(tmp_path)
    repo.commit("init")
    with pytest.raises(NotFoundError):
        pull(repo, "s3://demo-bucket/repos/empty")


def test_fetch_downloads_objects_without_advancing_branch(
    tmp_path: Path, memory_remote
) -> None:
    memory_remote()
    repo_a_dir = tmp_path / "a"
    repo_b_dir = tmp_path / "b"
    repo_a_dir.mkdir()
    repo_b_dir.mkdir()

    (repo_a_dir / "f1.txt").write_text("one")
    a = create_repository(repo_a_dir)
    remote_commit = a.commit("c1")
    push(a, "s3://demo-bucket/repos/fetch")

    (repo_b_dir / "local.txt").write_text("local")
    b = create_repository(repo_b_dir)
    local_commit = b.commit("local")

    res = fetch(b, "s3://demo-bucket/repos/fetch")
    assert res.updated is False and res.commits == 1 and res.blobs == 1
    assert b.head_commit() == local_commit
    assert b.store.object_exists("commit", remote_commit)

    # Idempotent fetch.
    res2 = fetch(b, "s3://demo-bucket/repos/fetch")
    assert res2.commits == 0 and res2.blobs == 0


def test_push_and_pull_reject_divergent_histories(
    tmp_path: Path, memory_remote
) -> None:
    memory_remote()
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()

    (dir_a / "base.txt").write_text("base")
    a = create_repository(dir_a)
    a.commit("base")
    push(a, "s3://demo-bucket/repos/div")

    b = create_repository(dir_b)
    pull(b, "s3://demo-bucket/repos/div")

    # Both advance independently.
    (dir_a / "a.txt").write_text("a")
    a.commit("a-work", ["a.txt"])
    push(a, "s3://demo-bucket/repos/div")

    (dir_b / "b.txt").write_text("b")
    b.commit("b-work", ["b.txt"])

    with pytest.raises(ConflictError):
        push(b, "s3://demo-bucket/repos/div")
    with pytest.raises(ConflictError):
        pull(b, "s3://demo-bucket/repos/div")

    # Fetch + merge + push resolves the divergence cleanly.
    fetched = fetch(b, "s3://demo-bucket/repos/div")
    merged = b.merge(fetched.commit_id, "main")
    assert merged.updated is True
    pushed = push(b, "s3://demo-bucket/repos/div")
    assert pushed.updated is True


def test_cas_race_during_push_and_pull(
    tmp_path: Path, memory_remote, monkeypatch: pytest.MonkeyPatch
) -> None:
    memory_remote()
    (tmp_path / "a.txt").write_text("a")
    repo = create_repository(tmp_path)
    repo.commit("c1")

    monkeypatch.setattr(
        "reflake.core.storage.ObstoreObjectStore.compare_and_set_branch_ref",
        lambda self, *a, **k: False,
    )
    with pytest.raises(ConflictError):
        push(repo, "s3://demo-bucket/repos/race")


def test_cli_push_pull_fetch_json_and_progress(
    tmp_path: Path, capsys, memory_remote
) -> None:
    memory_remote()
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    (dir_a / "f.txt").write_text("hello")
    assert run_cli(["--repo", str(dir_a), "init"]) == 0
    assert run_cli(["--repo", str(dir_a), "commit", "-m", "c1"]) == 0
    capsys.readouterr()

    seen: list[tuple[int, int]] = []
    repo_a = create_repository(dir_a)
    push(
        repo_a,
        "s3://demo-bucket/repos/prog",
        progress=lambda d, t: seen.append((d, t)),
    )
    assert seen and seen[-1][0] == seen[-1][1]

    assert (
        run_cli(["--repo", str(dir_a), "--json", "push", "s3://demo-bucket/repos/cli"])
        == 0
    )
    push_json = json.loads(capsys.readouterr().out)
    assert push_json["commits"] == 1 and push_json["blobs"] == 1

    assert run_cli(["--repo", str(dir_b), "init"]) == 0
    capsys.readouterr()
    assert (
        run_cli(["--repo", str(dir_b), "--json", "fetch", "s3://demo-bucket/repos/cli"])
        == 0
    )
    fetch_json = json.loads(capsys.readouterr().out)
    assert fetch_json["commits"] == 1 and fetch_json["updated"] is False


def test_memory_store_cas_create_and_update() -> None:
    store = memory_store()
    assert store.compare_and_set_branch_ref("main", "1" * 64, expected_commit_id=None)
    assert not store.compare_and_set_branch_ref(
        "main", "2" * 64, expected_commit_id=None
    )
    assert not store.compare_and_set_branch_ref(
        "main", "2" * 64, expected_commit_id="0" * 64
    )
    assert store.compare_and_set_branch_ref(
        "main", "2" * 64, expected_commit_id="1" * 64
    )
