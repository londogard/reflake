"""Tree splicing, structural sharing, transactions, and entry codec roundtrip."""

from __future__ import annotations

from pathlib import Path

import pytest

from reflake.core import ReflakeRepository
from reflake.core.models import Entry
from reflake.core.tree import parse_tree_object


def test_splice_tree_reuses_untouched_subtrees(tmp_path: Path) -> None:
    """splice_tree only visits modified directories and reuses untouched subtrees."""
    repo = ReflakeRepository(tmp_path)

    (tmp_path / "dir_a").mkdir()
    (tmp_path / "dir_b").mkdir()
    (tmp_path / "dir_a" / "file1.txt").write_text("hello a")
    (tmp_path / "dir_b" / "file2.txt").write_text("hello b")

    commit_1 = repo.commit("initial commit")
    root_1 = repo.read_commit(commit_1).tree

    root_entries_1 = {
        e.path: e for e in parse_tree_object(repo.store.read_tree_bytes(root_1) or b"")
    }
    dir_a_hash_before = root_entries_1["dir_a"].hash
    dir_b_hash_before = root_entries_1["dir_b"].hash

    (tmp_path / "dir_b" / "file2.txt").write_text("hello b updated")

    read_tree_hashes: list[str] = []
    orig_read_tree = repo.store.read_tree_bytes

    def tracking_read_tree(tree_hash: str) -> bytes | None:
        read_tree_hashes.append(tree_hash)
        return orig_read_tree(tree_hash)

    repo.store._walker._read_tree = tracking_read_tree  # type: ignore[attr-defined]

    commit_2 = repo.commit("update dir_b", ["dir_b/file2.txt"])
    root_2 = repo.read_commit(commit_2).tree

    root_entries_2 = {
        e.path: e for e in parse_tree_object(repo.store.read_tree_bytes(root_2) or b"")
    }

    assert root_entries_2["dir_a"].hash == dir_a_hash_before
    assert root_entries_2["dir_b"].hash != dir_b_hash_before
    assert dir_a_hash_before not in read_tree_hashes


def test_splice_tree_removal_and_move_do_not_flatten_entire_tree(
    tmp_path: Path,
) -> None:
    """rm and mv splice paths without disturbing sibling subtrees."""
    repo = ReflakeRepository(tmp_path)

    (tmp_path / "data").mkdir()
    (tmp_path / "keep").mkdir()
    (tmp_path / "data" / "file1.txt").write_text("data 1")
    (tmp_path / "keep" / "file2.txt").write_text("keep 2")

    commit_1 = repo.commit("init")
    root_1 = repo.read_commit(commit_1).tree
    keep_hash_before = {
        e.path: e for e in parse_tree_object(repo.store.read_tree_bytes(root_1) or b"")
    }["keep"].hash

    res_mv = repo.mv("data", "archive", "move data")
    root_2 = repo.read_commit(res_mv.commit_id).tree
    entries_2 = {
        e.path: e for e in parse_tree_object(repo.store.read_tree_bytes(root_2) or b"")
    }
    assert "data" not in entries_2
    assert "archive" in entries_2
    assert entries_2["keep"].hash == keep_hash_before

    res_rm = repo.rm(["archive"], "remove archive")
    root_3 = repo.read_commit(res_rm.commit_id).tree
    entries_3 = {
        e.path: e for e in parse_tree_object(repo.store.read_tree_bytes(root_3) or b"")
    }
    assert "archive" not in entries_3
    assert entries_3["keep"].hash == keep_hash_before


def test_directory_replaces_committed_leaf(tmp_path: Path) -> None:
    """A committed directory may cleanly replace a committed leaf without corruption."""
    repo = ReflakeRepository(tmp_path)
    (tmp_path / "data").write_text("plain file")
    repo.commit("initial")

    outside = tmp_path.parent / f"{tmp_path.name}-incoming"
    (outside / "pkg").mkdir(parents=True, exist_ok=True)
    (outside / "pkg" / "x.txt").write_text("inside directory")

    commit_id = repo.commit(
        "directory replaces file",
        [str(outside / "pkg")],
        identity_mode="content",
        destination_path="data",
    )
    tree = repo.read_commit(commit_id).tree

    paths = [entry.path for entry in repo.store.iter_all_entries(tree)]
    assert paths == ["data/x.txt"]
    root_entry = {
        entry.path: entry
        for entry in parse_tree_object(repo.store.read_tree_bytes(tree) or b"")
    }["data"]
    assert root_entry.is_subtree


def test_move_under_a_file_parent_is_rejected(tmp_path: Path) -> None:
    """``mv a b/moved`` must fail when ``b`` is a file."""
    repo = ReflakeRepository(tmp_path)
    (tmp_path / "a.txt").write_text("A")
    (tmp_path / "b").write_text("B")
    repo.commit("initial")

    with pytest.raises(ValueError, match="Destination parent is a file"):
        repo.mv("a.txt", "b/moved.txt", "move under a file")

    head = repo.head_commit()
    assert head is not None
    tree = repo.read_commit(head).tree
    assert sorted(entry.path for entry in repo.store.iter_all_entries(tree)) == [
        "a.txt",
        "b",
    ]


def test_move_into_itself_is_rejected(tmp_path: Path) -> None:
    repo = ReflakeRepository(tmp_path)
    (tmp_path / "a.txt").write_text("A")
    repo.commit("initial")

    with pytest.raises(ValueError, match="Cannot move a path into itself"):
        repo.mv("a.txt", "a.txt/nested.txt")


def test_conflicting_transaction_additions_are_rejected(tmp_path: Path) -> None:
    """Adding ``a`` and ``a/b`` in one transaction must fail cleanly."""
    repo = ReflakeRepository(tmp_path)
    (tmp_path / "seed.txt").write_text("seed")
    c1 = repo.commit("initial")

    first = tmp_path.parent / f"{tmp_path.name}-one.txt"
    second = tmp_path.parent / f"{tmp_path.name}-two.txt"
    first.write_text("one")
    second.write_text("two")

    with pytest.raises(ValueError, match="Conflicting additions"):
        with repo.transaction("conflict") as tx:
            tx.add([str(first)], destination_path="a")
            tx.add([str(second)], destination_path="a/b")

    # Transaction rolled back without advancing HEAD.
    assert repo.head_commit() == c1


def test_tree_writer_rejects_duplicate_names(tmp_path: Path) -> None:
    """The write path must never publish a node that fails to re-parse."""
    repo = ReflakeRepository(tmp_path)
    (tmp_path / "seed.txt").write_text("seed")
    repo.commit("initial")

    line = '["b","dup","' + "a" * 64 + '",1]'
    payload = f"{line}\n{line}\n".encode()
    with pytest.raises(ValueError, match="sorted by name"):
        repo.tree_writer._write_tree_bytes(payload)  # noqa: SLF001


def test_tree_entry_msgspec_serialization_roundtrip() -> None:
    """msgspec serialization preserves exact tree entry fields (v3 codec)."""
    entries = [
        Entry(path="dir1", kind="t", hash="a" * 64),
        Entry(path="file1.txt", kind="b", hash="b" * 64, size=1024),
        Entry(
            path="file3.meta",
            kind="m",
            hash="e" * 64,
            size=512,
            source_uri="s3://bucket/key",
            source_etag="etag-123",
        ),
    ]
    payload = ("\n".join(entry.serialize() for entry in entries) + "\n").encode("utf-8")
    parsed = parse_tree_object(payload)
    assert parsed == entries
