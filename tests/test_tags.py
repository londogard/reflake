"""Tags: immutable flat refs under ``refs/tags/*`` that pin a commit."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from conftest import head_commit

from reflake.cli import run_cli
from reflake.core import (
    NotFoundError,
    ReflakeRepository,
    create_repository,
)
from reflake.core.sync import pull, push


def _repo(tmp_path: Path) -> tuple[ReflakeRepository, str]:
    (tmp_path / "a.txt").write_text("a")
    repo = create_repository(str(tmp_path))
    first = repo.commit("first")
    return repo, first


def test_tag_pins_commit_and_resolves(tmp_path: Path) -> None:
    repo, first = _repo(tmp_path)
    (tmp_path / "b.txt").write_text("b")
    second = repo.commit("second")

    assert repo.tag("v1.0") == second
    assert repo.resolve_ref("v1.0") == second
    assert repo.tag("v1.0-old", first) == first
    assert repo.resolve_ref("v1.0-old") == first

    tags = {entry["tag"]: entry for entry in repo.tags()}
    assert tags["v1.0"] == {"tag": "v1.0", "commit_id": second, "message": "second"}


def test_tags_are_immutable_and_deletable(tmp_path: Path) -> None:
    repo, first = _repo(tmp_path)
    repo.tag("v1")
    (tmp_path / "b.txt").write_text("b")
    second = repo.commit("second")

    with pytest.raises(ValueError, match="Tag already exists"):
        repo.tag("v1")

    # Born branch wins resolution over tag; deleting branch reveals tag again.
    repo.branch("v1")
    assert repo.resolve_ref("v1") == second
    repo.delete_branch("v1")
    assert repo.resolve_ref("v1") == first

    assert repo.delete_tag("v1") == "v1"
    with pytest.raises(NotFoundError):
        repo.resolve_ref("v1")
    repo.tag("v1", first)
    assert repo.resolve_ref("v1") == first


def test_tag_name_validation_enforces_flat_names(tmp_path: Path) -> None:
    repo, first = _repo(tmp_path)
    for bad in ("", "release/v1", "/leading", "trailing/", "a..b", ".hidden", "x.lock"):
        with pytest.raises(ValueError):
            repo.tag(bad, first)


def test_tag_requires_a_commit(tmp_path: Path) -> None:
    repo = create_repository(str(tmp_path))
    with pytest.raises(NotFoundError):
        repo.tag("v1")


def test_unknown_target_and_delete_errors(tmp_path: Path) -> None:
    repo, _ = _repo(tmp_path)
    with pytest.raises(NotFoundError):
        repo.tag("v1", "does-not-exist")
    with pytest.raises(NotFoundError):
        repo.delete_tag("v1")


def test_tags_resolve_in_ref_commands(tmp_path: Path) -> None:
    repo, first = _repo(tmp_path)
    repo.tag("v1", first)
    assert [commit.id for commit in repo.log("v1")] == [first]


def test_gc_keeps_tagged_and_reflog_commits(tmp_path: Path) -> None:
    repo, first = _repo(tmp_path)
    (tmp_path / "b.txt").write_text("b")
    second = repo.commit("second")
    repo.tag("v1", second)

    repo.reset(first)
    audit = repo.gc(dry_run=False, grace_seconds=0)
    assert audit.reachable_commits == 2
    assert repo.store.object_exists("commit", second)

    # Dropping reflog and tag makes `second` unreachable and prunable.
    for log in (tmp_path / ".reflake" / "reflog").glob("*.log"):
        log.unlink()
    repo.delete_tag("v1")
    pruned = repo.gc(dry_run=False, grace_seconds=0)
    assert pruned.orphan_commits == 1
    assert not repo.store.object_exists("commit", second)


def test_cli_tag_create_list_delete(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_text("a")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "first"]) == 0
    commit_id = head_commit(capsys, tmp_path)

    assert run_cli(["--repo", str(tmp_path), "--json", "tag", "v1"]) == 0
    assert json.loads(capsys.readouterr().out) == {"tag": "v1", "commit_id": commit_id}

    assert run_cli(["--repo", str(tmp_path), "--json", "tag"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "tags": [{"tag": "v1", "commit_id": commit_id, "message": "first"}]
    }
    assert run_cli(["--repo", str(tmp_path), "--json", "tag", "-l"]) == 0
    assert len(json.loads(capsys.readouterr().out)["tags"]) == 1

    assert run_cli(["--repo", str(tmp_path), "log", "v1"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "--json", "tag", "-d", "v1"]) == 0
    assert json.loads(capsys.readouterr().out) == {"deleted": "v1"}
    assert run_cli(["--repo", str(tmp_path), "tag", "-d", "v1"]) == 3


def test_push_and_pull_tag(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    repo, first = _repo(tmp_path)
    repo.tag("v1", first)

    remote = "s3://demo-bucket/repos/tagged"
    pushed = push(repo, remote, ref="v1")
    assert pushed.updated is True
    assert pushed.commits == 1

    clone_root = tmp_path / "clone"
    clone_root.mkdir()
    clone = create_repository(str(clone_root))
    pulled = pull(clone, remote, ref="v1")
    assert pulled.updated is True
    assert clone.resolve_ref("v1") == first

    assert push(repo, remote, ref="v1").updated is False
    assert pull(clone, remote, ref="v1").updated is False


def test_push_rejects_moved_tag(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    repo, first = _repo(tmp_path)
    repo.tag("v1", first)
    remote = "s3://demo-bucket/repos/tagged"
    push(repo, remote, ref="v1")

    (tmp_path / "b.txt").write_text("b")
    second = repo.commit("second")
    repo.delete_tag("v1")
    repo.tag("v1", second)

    with pytest.raises(ValueError, match="tags are immutable"):
        push(repo, remote, ref="v1")


def test_pull_rejects_conflicting_local_tag(tmp_path: Path, memory_remote) -> None:
    memory_remote()
    repo, first = _repo(tmp_path)
    repo.tag("v1", first)
    remote = "s3://demo-bucket/repos/tagged"
    push(repo, remote, ref="v1")

    clone_root = tmp_path / "clone"
    clone_root.mkdir()
    clone = create_repository(str(clone_root))
    (clone_root / "b.txt").write_text("b")
    clone.tag("v1", clone.commit("local commit"))

    with pytest.raises(ValueError, match="tags are immutable"):
        pull(clone, remote, ref="v1")
