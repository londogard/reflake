"""Randomized operation sequences must never break repository invariants.

Whatever sequence of commits, transactions, rm, mv, squash, reset, branch
switches, and merges runs (with MAX_TREE_ENTRIES=3 so hash-bucketing engages
immediately), every reachable commit and tree must remain valid and consistent.
"""

from __future__ import annotations

import random
from pathlib import Path

import pytest

import reflake.core.tree as tree_module
from reflake.core import (
    ConflictError,
    NotFoundError,
    ReflakeRepository,
    create_repository,
)
from reflake.core.tree import parse_tree_object

FILE_PATHS = (
    "a.txt",
    "b.txt",
    "d1/x.txt",
    "d1/y.txt",
    "d2/z.txt",
    "d2/deep/w.txt",
)
BRANCH_POOL = ("feature", "experiment", "fix", "tmp")


def assert_repository_invariants(repo: ReflakeRepository) -> None:
    for branch in repo.store.iter_branches():
        state = repo.store.read_branch_ref(branch)
        if state is None or state.commit_id is None:
            continue

        pending = [state.commit_id]
        commits_seen: set[str] = set()
        while pending:
            commit_id = pending.pop()
            if commit_id in commits_seen:
                continue
            commits_seen.add(commit_id)
            commit = repo.read_commit(commit_id)
            pending.extend(commit.parents)
            entries = list(repo.store.iter_all_entries(commit.tree))
            assert [e.path for e in entries] == sorted(e.path for e in entries)

        seen_trees: set[str] = set()
        stack = [repo.read_commit(state.commit_id).tree]
        while stack:
            tree_hash = stack.pop()
            if tree_hash in seen_trees:
                continue
            seen_trees.add(tree_hash)
            payload = repo.store.read_tree_bytes(tree_hash)
            assert payload is not None, f"missing tree {tree_hash} in {branch}"
            entries = parse_tree_object(payload)
            for entry in entries:
                if entry.is_subtree:
                    stack.append(entry.hash)
                elif entry.blob_hash:
                    assert repo.store.object_exists("blob", entry.blob_hash)


@pytest.mark.parametrize("seed", [20260924, 7, 42])
def test_random_operation_sequences_keep_repository_valid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, seed: int
) -> None:
    monkeypatch.setattr(tree_module, "MAX_TREE_ENTRIES", 3)
    random.seed(seed)

    repo = create_repository(str(tmp_path))
    external = tmp_path.parent / f"{tmp_path.name}-external"
    external.mkdir(exist_ok=True)
    known_commits: list[str] = []

    def worktree_file(relative: str) -> Path:
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    for relative in FILE_PATHS:
        worktree_file(relative).write_text(f"seed {relative}")

    for step in range(140):
        operation = random.choice(
            (
                "edit",
                "commit",
                "commit_file",
                "commit_external",
                "tx_batch",
                "rm",
                "mv",
                "squash",
                "branch",
                "checkout",
                "reset",
                "merge",
            )
        )
        try:
            match operation:
                case "edit":
                    relative = random.choice(FILE_PATHS)
                    worktree_file(relative).write_text(f"edit {step} {relative}")
                case "commit":
                    known_commits.append(repo.commit(f"commit {step}"))
                case "commit_file":
                    relative = random.choice(FILE_PATHS)
                    worktree_file(relative).write_text(f"single {step} {relative}")
                    known_commits.append(repo.commit(f"single {step}", [relative]))
                case "commit_external":
                    source = external / f"incoming_{step}.txt"
                    source.write_text(f"external {step}")
                    known_commits.append(
                        repo.commit(
                            f"ext {step}",
                            [str(source)],
                            destination_path=random.choice(
                                ("imports/x.txt", "d1/x.txt", "a.txt", "new/dir/y.txt")
                            ),
                        )
                    )
                case "tx_batch":
                    source = external / f"tx_{step}.txt"
                    source.write_text(f"tx {step}")
                    with repo.transaction(f"tx {step}") as tx:
                        tx.add([str(source)], destination_path="imports/tx.txt")
                        if random.random() < 0.5:
                            tx.rm(["d2/deep"])
                    if tx.commit_id:
                        known_commits.append(tx.commit_id)
                case "rm":
                    res = repo.rm(
                        [
                            random.choice(
                                ("a.txt", "d1", "d2/deep", "imports", "missing.txt")
                            )
                        ]
                    )
                    known_commits.append(res.commit_id)
                case "mv":
                    source_p, destination_p = random.choice(
                        (
                            ("a.txt", "renamed.txt"),
                            ("d1", "moved"),
                            ("d2/z.txt", "d1/z.txt"),
                            ("imports", "archive"),
                            ("missing.txt", "nowhere.txt"),
                        )
                    )
                    known_commits.append(repo.mv(source_p, destination_p).commit_id)
                case "squash":
                    if known_commits:
                        sq = repo.squash(random.choice(known_commits), f"squash {step}")
                        known_commits.append(sq.commit_id)
                case "branch":
                    repo.branch(random.choice(BRANCH_POOL))
                case "checkout":
                    heads = [
                        entry["branch"]
                        for entry in repo.branches()
                        if entry["commit_id"] is not None
                    ]
                    if heads:
                        repo.checkout(random.choice(heads))
                case "reset":
                    heads = [
                        entry["commit_id"]
                        for entry in repo.branches()
                        if entry["commit_id"] is not None
                    ]
                    targets = known_commits + heads
                    if targets:
                        repo.reset(random.choice(targets))
                case "merge":
                    src, dst = random.sample(BRANCH_POOL, 2)
                    repo.merge(src, dst)
        except (ConflictError, FileNotFoundError, ValueError, KeyError):
            pass

        known_commits = [c for c in known_commits if _commit_exists(repo, c)]
        assert_repository_invariants(repo)

    assert any(entry["commit_id"] for entry in repo.branches())


def _commit_exists(repo: ReflakeRepository, commit_id: str) -> bool:
    try:
        repo.read_commit(commit_id)
    except NotFoundError:
        return False
    return True
