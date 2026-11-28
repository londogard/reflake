"""Regression tests: sort order, merge-aware ancestry, quoted names, endpoint wiring."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from obstore.store import MemoryStore

from reflake.cli import run_cli
from reflake.core import create_repository, open_repository, push
from reflake.core.config import ReflakeConfig


def _make_commit(repo, name: str, message: str) -> str:
    path = repo.root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"content-{name}")
    return repo.commit(message, [name])


def test_commit_with_earlier_sorting_path(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _make_commit(repo, "z.txt", "base")
    _make_commit(repo, "a.txt", "add a.txt")
    assert sorted(repo.resolve_entries("main")) == ["a.txt", "z.txt"]


def test_commit_with_nested_earlier_sorting_paths(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _make_commit(repo, "t/top.txt", "base")

    (tmp_path / "a" / "deep.txt").parent.mkdir(parents=True)
    (tmp_path / "a" / "deep.txt").write_text("deep")
    (tmp_path / "b_first.txt").write_text("b")
    repo.commit("nested adds", ["a/deep.txt", "b_first.txt"])
    assert sorted(repo.resolve_entries("main")) == [
        "a/deep.txt",
        "b_first.txt",
        "t/top.txt",
    ]


def test_cli_commit_with_earlier_sorting_path(tmp_path: Path, capsys) -> None:
    (tmp_path / "zeta.txt").write_text("zeta")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "base"]) == 0
    capsys.readouterr()

    (tmp_path / "alpha.txt").write_text("alpha")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "alpha", "alpha.txt"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "--json", "list"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert sorted(item["path"] for item in payload) == ["alpha.txt", "zeta.txt"]


def _build_diverged_and_merged(repo):
    base = _make_commit(repo, "base.txt", "base")
    repo.branch("feature")
    repo.checkout("feature")
    feature_head = _make_commit(repo, "feat/feature.txt", "feature work")

    repo.checkout("main")
    main_head = _make_commit(repo, "main/main.txt", "main work")
    assert main_head != feature_head

    result = repo.merge("feature", "main")
    return base, feature_head, main_head, result.commit_id


def test_is_ancestor_traverses_merge_second_parent(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _, feature_head, _, merge_commit = _build_diverged_and_merged(repo)

    assert repo.refs.is_ancestor(
        ancestor_commit=feature_head, descendant_commit=merge_commit
    )
    assert not repo.refs.is_ancestor(
        ancestor_commit=merge_commit, descendant_commit=feature_head
    )


def test_fast_forward_onto_merge_commit_after_merge(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _, _, _, merge_commit = _build_diverged_and_merged(repo)
    assert repo.fast_forward_branch("feature", merge_commit, operation="test")


def test_push_after_merge_transfers_merged_lineage(
    tmp_path: Path, memory_remote
) -> None:
    memory_remote()
    remote = "s3://demo-bucket/repos/merge-push"

    repo_root = tmp_path / "repo"
    repo_root.mkdir()
    repo = create_repository(repo_root)
    _, _, _, merge_commit = _build_diverged_and_merged(repo)

    result = push(repo, remote)
    assert result.updated

    remote_repo = open_repository(remote, worktree=repo.root)
    for commit in repo.log("main"):
        assert remote_repo.store.object_exists("commit", commit.id), commit.id
    remote_state = remote_repo.store.read_branch_ref("main")
    assert remote_state is not None and remote_state.commit_id == merge_commit


def test_quoted_filename_round_trip(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    weird = 'weird"name.txt'
    _make_commit(repo, "z.txt", "base")
    _make_commit(repo, weird, "add quoted")

    entry = repo.resolve_entry("main", weird)
    assert entry is not None and entry.path == weird
    assert repo.cat("main", weird) == f"content-{weird}".encode()


def test_three_way_merge_output_stays_sorted_at_both_ends(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _make_commit(repo, "m/mid.txt", "base")
    repo.branch("theirs")
    repo.checkout("theirs")
    _make_commit(repo, "a/a_first.txt", "theirs adds low path")

    repo.checkout("main")
    _make_commit(repo, "z/z_last.txt", "ours adds high path")

    result = repo.merge("theirs", "main")
    assert sorted(repo.resolve_entries("main")) == [
        "a/a_first.txt",
        "m/mid.txt",
        "z/z_last.txt",
    ]
    assert result.commit_id


def test_endpoint_url_from_config_reaches_obstore(tmp_path: Path, monkeypatch) -> None:
    captured: list[tuple[str, dict[str, Any]]] = []
    mem = MemoryStore()

    def recording_from_url(url: str, **kwargs: Any) -> MemoryStore:
        captured.append((url, kwargs))
        return mem

    monkeypatch.setattr("reflake.core.storage.from_url", recording_from_url)

    (tmp_path / ".reflake").mkdir(parents=True)
    ReflakeConfig(
        remote_url="s3://demo-bucket/prefix",
        endpoint_url="http://127.0.0.1:4566",
    ).save(tmp_path)

    open_repository(tmp_path)
    assert captured
    url, kwargs = captured[-1]
    assert url == "s3://demo-bucket"
    assert kwargs.get("endpoint") == "http://127.0.0.1:4566"
    assert kwargs.get("allow_http") is True
