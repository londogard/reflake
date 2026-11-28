"""Tree-level three-way merge: correctness edges, hash-bucket alignment, and cost."""

from __future__ import annotations

from pathlib import Path

import pytest

from reflake.core import create_repository, init_repository, open_repository
from reflake.core.models import ConflictError
from reflake.core.repository import ReflakeRepository
from reflake.core.storage import ObstoreObjectStore

DIRECTORY_COUNT = 120
FILES_PER_DIRECTORY = 5


def _outside_dir(tmp_path: Path) -> Path:
    outside = tmp_path.parent / f"{tmp_path.name}-outside"
    outside.mkdir(exist_ok=True)
    return outside


def _commit_text(
    repo: ReflakeRepository, tmp_path: Path, logical_path: str, text: str, message: str
) -> str:
    name = logical_path.rsplit("/", 1)[-1]
    source = _outside_dir(tmp_path) / name
    source.write_text(text)
    return repo.commit(message, [str(source)], destination_path=logical_path)


def _seed(tmp_path: Path) -> ReflakeRepository:
    repo = create_repository(tmp_path)
    for index in range(DIRECTORY_COUNT):
        directory = tmp_path / f"dir_{index:03d}"
        directory.mkdir()
        for file_index in range(FILES_PER_DIRECTORY):
            (directory / f"file_{file_index}.txt").write_text(
                f"content-{index}-{file_index}"
            )
    repo.commit("base")
    return repo


def _merged_entries(repo: ReflakeRepository, commit_id: str) -> dict[str, object]:
    tree = repo.read_commit(commit_id).tree
    return {entry.path: entry for entry in repo.store.iter_all_entries(tree)}


def test_merge_touches_only_changed_directories(tmp_path: Path, monkeypatch) -> None:
    init_repository(tmp_path, identity="pointer")
    repo = _seed(tmp_path)
    repo.branch("feature")

    repo.checkout("feature")
    _commit_text(repo, tmp_path, "dir_007/file_0.txt", "feature change", "feature")

    repo.checkout("main")
    _commit_text(repo, tmp_path, "dir_111/file_1.txt", "main change", "main")

    repo.store.tree_cache._entries.clear()
    reads: list[str] = []
    writes: list[str] = []
    real_read = repo.tree_writer._walker._read_tree  # noqa: SLF001
    real_write = ObstoreObjectStore.write_tree_bytes

    def counting_read(tree_hash: str) -> bytes | None:
        reads.append(tree_hash)
        return real_read(tree_hash)

    def counting_write(self, tree_hash, payload, **kwargs):
        writes.append(tree_hash)
        return real_write(self, tree_hash, payload, **kwargs)

    monkeypatch.setattr(repo.tree_writer._walker, "_read_tree", counting_read)  # noqa: SLF001
    monkeypatch.setattr(ObstoreObjectStore, "write_tree_bytes", counting_write)

    result = repo.merge("feature", "main")

    assert result.updated is True
    merged = _merged_entries(repo, result.commit_id)
    assert merged["dir_007/file_0.txt"].size == len("feature change")  # type: ignore[union-attr]
    assert merged["dir_111/file_1.txt"].size == len("main change")  # type: ignore[union-attr]
    assert len(merged) == DIRECTORY_COUNT * FILES_PER_DIRECTORY
    assert len(reads) <= 12, f"merge read {len(reads)} tree nodes"
    assert len(writes) <= 6, f"merge wrote {len(writes)} tree nodes"


def test_merge_reuses_untouched_subtree_hashes(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    head = repo.head_commit()
    assert head is not None
    base_tree = repo.read_commit(head).tree
    repo.branch("feature")

    repo.checkout("feature")
    _commit_text(repo, tmp_path, "dir_000/file_0.txt", "feature change", "feature")

    repo.checkout("main")
    _commit_text(repo, tmp_path, "dir_119/file_4.txt", "main change", "main")

    result = repo.merge("feature", "main")

    base_children = {
        entry.path: entry for entry in repo.store.iter_all_entries(base_tree)
    }
    merged_children = _merged_entries(repo, result.commit_id)
    untouched = "dir_050/file_0.txt"
    assert merged_children[untouched].hash == base_children[untouched].hash  # type: ignore[union-attr]


def test_merge_same_identical_change_on_both_sides(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    repo.branch("feature")

    for branch in ("feature", "main"):
        repo.checkout(branch)
        _commit_text(
            repo, tmp_path, "dir_003/file_2.txt", "identical change", f"{branch}"
        )

    result = repo.merge("feature", "main")
    assert result.updated
    merged = _merged_entries(repo, result.commit_id)
    assert merged["dir_003/file_2.txt"].size == len("identical change")  # type: ignore[union-attr]


def test_merge_conflicts_in_nested_directory(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    repo.branch("feature")

    repo.checkout("feature")
    _commit_text(repo, tmp_path, "dir_009/file_3.txt", "feature version", "feature")

    repo.checkout("main")
    _commit_text(repo, tmp_path, "dir_009/file_3.txt", "main version", "main")

    with pytest.raises(ConflictError, match="dir_009/file_3.txt"):
        repo.merge("feature", "main")


def test_merge_delete_versus_modify_conflicts(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    repo.branch("feature")

    repo.checkout("feature")
    _commit_text(repo, tmp_path, "dir_004/file_4.txt", "feature modified", "feature")

    repo.checkout("main")
    repo.rm(["dir_004"], "main removed dir")

    with pytest.raises(ConflictError, match="dir_004"):
        repo.merge("feature", "main")


def test_merge_uncontested_delete_wins(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    repo.branch("feature")

    repo.checkout("feature")
    _commit_text(repo, tmp_path, "unrelated.txt", "feature", "feature")

    repo.checkout("main")
    repo.rm(["dir_004"], "main removed dir")

    result = repo.merge("feature", "main")
    assert result.updated
    assert repo.resolve_entry("main", "dir_004/file_4.txt") is None
    assert repo.resolve_entry("main", "dir_004/file_0.txt") is None
    assert repo.resolve_entry("main", "unrelated.txt") is not None


def test_merge_file_replaced_by_directory_when_uncontested(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "p").write_text("a file")
    (tmp_path / "anchor.txt").write_text("anchor")
    repo.commit("base")
    repo.branch("feature")

    replacement = _outside_dir(tmp_path) / "replacement"
    replacement.mkdir(exist_ok=True)
    (replacement / "leaf.txt").write_text("now a directory")
    repo.checkout("feature")
    with repo.transaction("file to directory") as tx:
        tx.rm(["p"])
        tx.add([str(replacement)], destination_path="p")

    repo.checkout("main")
    _commit_text(repo, tmp_path, "anchor.txt", "anchor changed", "main change")

    result = repo.merge("feature", "main")
    assert result.updated
    assert repo.resolve_entry("main", "p") is None
    assert repo.resolve_entry("main", "p/leaf.txt") is not None
    assert repo.resolve_entry("main", "anchor.txt") is not None


def test_merge_add_add_different_content_conflicts(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "anchor.txt").write_text("anchor")
    repo.commit("base")
    repo.branch("feature")

    repo.checkout("feature")
    _commit_text(repo, tmp_path, "added.txt", "from feature", "feature adds")
    repo.checkout("main")
    _commit_text(repo, tmp_path, "added.txt", "from main, differently", "main adds")

    with pytest.raises(ConflictError, match="added.txt"):
        repo.merge("feature", "main")


def test_merge_of_hash_bucketed_directory_reads_only_changed_buckets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both sides change different hash buckets: untouched buckets are reused."""
    monkeypatch.setattr("reflake.core.tree.MAX_TREE_ENTRIES", 8)
    init_repository(tmp_path, identity="pointer")
    repo = open_repository(tmp_path)
    directory = tmp_path / "d"
    directory.mkdir()
    names = [f"f{index:03d}.txt" for index in range(40)]
    for name in names:
        (directory / name).write_text(f"base-{name}")
    repo.commit("base")
    repo.branch("feature")

    repo.checkout("feature")
    _commit_text(repo, tmp_path, "d/f004.txt", "feature change", "feature")
    repo.checkout("main")
    _commit_text(repo, tmp_path, "d/f036.txt", "main change", "main")

    repo.store.tree_cache._entries.clear()
    reads: list[str] = []
    walker = repo.tree_writer._walker  # noqa: SLF001
    real_read = walker._read_tree  # noqa: SLF001

    def counting_read(tree_hash: str) -> bytes | None:
        reads.append(tree_hash)
        return real_read(tree_hash)

    monkeypatch.setattr(walker, "_read_tree", counting_read)

    result = repo.merge("feature", "main")
    assert result.updated
    merged = _merged_entries(repo, result.commit_id)
    assert len(merged) == len(names)
    assert merged["d/f004.txt"].size == len("feature change")  # type: ignore[union-attr]
    assert merged["d/f036.txt"].size == len("main change")  # type: ignore[union-attr]
    # Root (3) + dir d (3) + at most 2 buckets if they collide = <= 10 reads,
    # never reading all 30+ buckets!
    assert len(reads) <= 10, f"merge read {len(reads)} tree nodes"


def test_merge_add_add_identical_content_succeeds(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "anchor.txt").write_text("anchor")
    repo.commit("base")
    repo.branch("feature")

    for branch in ("feature", "main"):
        repo.checkout(branch)
        _commit_text(repo, tmp_path, "added.txt", "same bytes", f"{branch} adds")

    result = repo.merge("feature", "main")
    assert result.updated
    assert repo.resolve_entry("main", "added.txt") is not None
