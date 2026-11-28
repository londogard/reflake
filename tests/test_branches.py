"""Flat branch ergonomics: creation, isolation, validation, deletion, and CLI JSON."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from conftest import head_commit

from reflake.cli import run_cli
from reflake.core import NotFoundError, create_repository


def test_branches_are_isolated(tmp_path: Path) -> None:
    (tmp_path / "base.txt").write_text("base")
    repo = create_repository(str(tmp_path))
    base = repo.commit("base")

    repo.branch("feature-experiment")
    repo.checkout("feature-experiment")
    (tmp_path / "feature.txt").write_text("feature")
    feature = repo.commit("feature commit", ["feature.txt"])

    repo.checkout("main")
    (tmp_path / "main.txt").write_text("main")
    main = repo.commit("main commit", ["main.txt"])

    heads = {entry["branch"]: entry["commit_id"] for entry in repo.branches()}
    assert heads["feature-experiment"] == feature
    assert heads["main"] == main
    assert base != feature and base != main


def test_branch_name_validation_enforces_flat_names(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("a")
    repo = create_repository(str(tmp_path))
    repo.commit("c")
    for bad in (
        "feature/x",
        "feature//x",
        "/leading",
        "trailing/",
        ".hidden",
        "-flag",
        "a..b",
        "name.lock",
        "has space",
        "a:b",
    ):
        with pytest.raises(ValueError):
            repo.branch(bad)


def test_delete_branch_and_recreate(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("a")
    repo = create_repository(str(tmp_path))
    repo.commit("first")
    repo.branch("temp")

    with pytest.raises(ValueError, match="current branch"):
        repo.delete_branch("main")

    repo.delete_branch("temp")
    with pytest.raises(NotFoundError):
        repo.resolve_ref("temp")

    # Deleted tombstones are hidden from listings and the name can be reused.
    assert all(entry["branch"] != "temp" for entry in repo.branches())
    repo.branch("temp")
    assert repo.resolve_ref("temp")

    with pytest.raises(NotFoundError):
        repo.delete_branch("never-existed")


def test_cli_branch_json_and_delete(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_text("a")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "first"]) == 0
    commit_id = head_commit(capsys, tmp_path)

    assert run_cli(["--repo", str(tmp_path), "--json", "branch", "feature-x"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload == {"branch": "feature-x", "commit_id": commit_id}

    assert run_cli(["--repo", str(tmp_path), "--json", "checkout", "feature-x"]) == 0
    assert json.loads(capsys.readouterr().out) == {"branch": "feature-x"}

    assert run_cli(["--repo", str(tmp_path), "checkout", "main"]) == 0
    capsys.readouterr()

    assert (
        run_cli(["--repo", str(tmp_path), "--json", "branch", "-d", "feature-x"]) == 0
    )
    assert json.loads(capsys.readouterr().out) == {"deleted": "feature-x"}
