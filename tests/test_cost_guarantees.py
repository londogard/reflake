"""Cost guarantees for commit, diff, and merge-base.

These tests assert algorithmic bounds — how many tree objects an operation
touches — to prevent regressions to O(entire-tree) flattening.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from reflake.core import init_repository, open_repository
from reflake.core.repository import ReflakeRepository
from reflake.core.storage import ObstoreObjectStore
from reflake.core.utils import merge_base_commit

DIRECTORY_COUNT = 40
FILES_PER_DIRECTORY = 3


def _seed(tmp_path: Path, *, identity: str = "pointer") -> ReflakeRepository:
    init_repository(tmp_path, identity=identity)
    repo = open_repository(tmp_path)
    for index in range(DIRECTORY_COUNT):
        directory = tmp_path / f"dir_{index:03d}"
        directory.mkdir()
        for file_index in range(FILES_PER_DIRECTORY):
            (directory / f"file_{file_index}.txt").write_text(
                f"content-{index}-{file_index}"
            )
    repo.commit("seed")
    return repo


def _staging_dir(tmp_path: Path) -> Path:
    outside = tmp_path.parent / f"{tmp_path.name}-staging"
    outside.mkdir(exist_ok=True)
    return outside


def _commit_text(
    repo: ReflakeRepository,
    tmp_path: Path,
    logical_path: str,
    text: str,
    message: str,
) -> str:
    name = logical_path.rsplit("/", 1)[-1]
    source = _staging_dir(tmp_path) / name
    source.write_text(text)
    return repo.commit(message, [str(source)], destination_path=logical_path)


def _count_tree_io(
    repo: ReflakeRepository, monkeypatch: pytest.MonkeyPatch
) -> tuple[list[str], list[str]]:
    reads: list[str] = []
    writes: list[str] = []
    walker = repo.tree_writer._walker  # noqa: SLF001
    real_read = walker._read_tree  # noqa: SLF001
    real_write = ObstoreObjectStore.write_tree_bytes

    def counting_read(tree_hash: str) -> bytes | None:
        reads.append(tree_hash)
        return real_read(tree_hash)

    def counting_write(self, tree_hash, payload, **kwargs):
        writes.append(tree_hash)
        return real_write(self, tree_hash, payload, **kwargs)

    monkeypatch.setattr(walker, "_read_tree", counting_read)
    monkeypatch.setattr(ObstoreObjectStore, "write_tree_bytes", counting_write)
    return reads, writes


def test_single_path_commit_rewrites_only_changed_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A one-file commit must only rewrite its ancestor chain, not siblings."""
    repo = _seed(tmp_path)
    before_commit = repo.head_commit()
    assert before_commit is not None
    (tmp_path / "dir_007" / "file_1.txt").write_text("changed content")

    _, writes = _count_tree_io(repo, monkeypatch)
    repo.commit("one file changed", ["dir_007/file_1.txt"])

    assert len(writes) <= 4, f"commit wrote {len(writes)} tree nodes"
    before = {
        entry.path: entry
        for entry in repo.store.iter_all_entries(repo.read_commit(before_commit).tree)
    }
    after = {
        entry.path: entry
        for entry in repo.store.iter_all_entries(
            repo.read_commit(repo.resolve_ref("main")).tree
        )
    }
    assert after["dir_000/file_0.txt"].hash == before["dir_000/file_0.txt"].hash
    assert after["dir_007/file_1.txt"].hash != before["dir_007/file_1.txt"].hash


def test_diff_reads_only_changed_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Structural diff touches O(changed directories), not the whole tree."""
    repo = _seed(tmp_path)
    repo.branch("feature")
    repo.checkout("feature")
    with repo.transaction("feature change") as tx:
        p1 = _staging_dir(tmp_path) / "file_0.txt"
        p1.write_text("feature change")
        p2 = _staging_dir(tmp_path) / "new.txt"
        p2.write_text("new file")
        tx.add([str(p1)], destination_path="dir_002/file_0.txt")
        tx.add([str(p2)], destination_path="dir_002/new.txt")

    repo.store.tree_cache._entries.clear()
    reads, _ = _count_tree_io(repo, monkeypatch)
    changes = repo.diff("main", "feature")

    assert [(change.path, change.change) for change in changes] == [
        ("dir_002/file_0.txt", "modified"),
        ("dir_002/new.txt", "added"),
    ]
    assert len(reads) <= 8, f"diff read {len(reads)} tree nodes"


def test_merge_base_walks_to_the_nearest_common_ancestor(tmp_path: Path) -> None:
    init_repository(tmp_path, identity="pointer")
    repo = open_repository(tmp_path)
    (tmp_path / "shared.txt").write_text("v0")
    repo.commit("A")

    shared_commit = _commit_text(repo, tmp_path, "shared.txt", "v1", "B: v1")
    repo.branch("feature")
    repo.checkout("feature")
    _commit_text(repo, tmp_path, "feature-only.txt", "feature", "D: feature only")

    repo.checkout("main")
    _commit_text(repo, tmp_path, "shared.txt", "v2", "C: v2")

    base = merge_base_commit(
        repo.resolve_ref("feature"),
        repo.resolve_ref("main"),
        read_commit=repo.refs.read_commit,
    )
    assert base is not None and base.id == shared_commit

    result = repo.merge("feature", "main")
    assert result.updated
    entry = repo.resolve_entry("main", "shared.txt")
    assert entry is not None and entry.size == len("v2")
    assert repo.resolve_entry("main", "feature-only.txt") is not None
