"""Tests for fixed 256-hash-bucketed wide directories."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from reflake.core import create_repository
from reflake.core.repository import ReflakeRepository
from reflake.core.storage import ObstoreObjectStore
from reflake.core.tree import bucket_for_name

TEST_SHARD_LIMIT = 16


@pytest.fixture
def sharded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ReflakeRepository:
    """A repository with one hash-bucketed wide directory of pointer entries."""
    monkeypatch.setattr("reflake.core.tree.MAX_TREE_ENTRIES", TEST_SHARD_LIMIT)
    repo = create_repository(tmp_path)
    directory = tmp_path / "d"
    directory.mkdir()
    names = [f"f{i:03d}.txt" for i in range(TEST_SHARD_LIMIT * 3 + 2)]
    for name in names:
        (directory / name).touch()
    repo.commit("seed", ["d"], identity_mode="pointer")
    return repo


def _flattened(repo: ReflakeRepository) -> list[str]:
    commit = repo.read_commit(repo.resolve_ref("main"))
    return [entry.path for entry in repo.store.iter_all_entries(commit.tree)]


def _bucket_pointers(repo: ReflakeRepository) -> dict[str, int]:
    commit = repo.read_commit(repo.resolve_ref("main"))
    payload = repo.store.read_tree_bytes(commit.tree)
    assert payload is not None
    d_hash = json.loads(payload.decode().splitlines()[0])[2]
    d_payload = repo.store.read_tree_bytes(d_hash)
    assert d_payload is not None
    buckets: dict[str, int] = {}
    for line in d_payload.decode().splitlines():
        entry = json.loads(line)
        assert entry[0] == "s", f"expected hash-bucket pointer 's', got {entry[0]}"
        body = repo.store.read_tree_bytes(entry[2])
        assert body is not None
        buckets[entry[1]] = len(body.decode().splitlines())
    return buckets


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


def test_directory_uses_deterministic_hex_hash_buckets(
    sharded: ReflakeRepository,
) -> None:
    buckets = _bucket_pointers(sharded)
    assert len(buckets) > 1
    assert all(len(key) == 2 and key in f"{int(key, 16):02x}" for key in buckets)
    assert sum(buckets.values()) == TEST_SHARD_LIMIT * 3 + 2


def test_commit_preserves_parent_entries_in_bucketed_directory(
    sharded: ReflakeRepository,
) -> None:
    all_paths = _flattened(sharded)
    victim = all_paths[TEST_SHARD_LIMIT + 1]
    (sharded.root / victim).unlink()

    sharded.commit("worktree lost one file")

    paths = _flattened(sharded)
    assert len(paths) == len(set(paths))
    assert paths == sorted(paths)
    assert victim in paths
    for path in paths:
        assert sharded.resolve_entry("main", path) is not None


def test_removal_in_bucketed_directory_touches_only_one_bucket(
    sharded: ReflakeRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths_before = _flattened(sharded)
    victim = paths_before[TEST_SHARD_LIMIT + 4]

    sharded.store.tree_cache._entries.clear()
    reads, writes = _count_tree_io(sharded, monkeypatch)
    sharded.rm([victim])

    assert len(writes) <= 4, f"rm wrote {len(writes)} tree nodes"
    assert len(reads) <= 6, f"rm read {len(reads)} tree nodes"
    paths = _flattened(sharded)
    assert victim not in paths
    assert len(paths) == len(paths_before) - 1
    assert paths == sorted(paths)
    assert sharded.resolve_entry("main", victim) is None


def test_add_in_bucketed_directory_touches_only_one_bucket(
    sharded: ReflakeRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = sharded.root / "d"
    name = "brand-new-file.txt"
    (directory / name).write_text("hello")

    sharded.store.tree_cache._entries.clear()
    reads, writes = _count_tree_io(sharded, monkeypatch)
    sharded.commit("add one file", [f"d/{name}"], identity_mode="pointer")

    assert len(writes) <= 4, f"add wrote {len(writes)} tree nodes"
    assert len(reads) <= 6, f"add read {len(reads)} tree nodes"
    assert sharded.resolve_entry("main", f"d/{name}") is not None
    assert bucket_for_name(name) in _bucket_pointers(sharded)
    assert len(_flattened(sharded)) == TEST_SHARD_LIMIT * 3 + 3


def test_removal_of_nested_subdirectory_in_bucketed_directory(
    sharded: ReflakeRepository,
) -> None:
    nested = sharded.root / "d" / "nested"
    nested.mkdir()
    (nested / "leaf.txt").touch()
    sharded.commit("add nested", ["d/nested"], identity_mode="pointer")

    paths_before = _flattened(sharded)
    sharded.rm(["d/nested"])

    paths = _flattened(sharded)
    assert not [p for p in paths if p.startswith("d/nested")]
    assert len(paths) == len(paths_before) - 1
    assert paths == sorted(paths)


def test_promote_rebuilds_bucketed_tree(sharded: ReflakeRepository) -> None:
    all_paths = _flattened(sharded)
    extra = sharded.root / "d" / "extra.txt"
    extra.write_text("extra")
    sharded.commit("add pointer", ["d/extra.txt"], identity_mode="pointer")

    result = sharded.promote()
    assert result.verified_entries == len(all_paths) + 1
    paths = _flattened(sharded)
    assert paths == sorted(set(paths))
    assert "d/extra.txt" in paths
    for path in paths:
        assert sharded.resolve_entry("main", path) is not None


def test_prefix_matching_is_component_aware(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    for path in ("foobar/2.txt", "foo/1.txt"):
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(path)
    repo.commit("seed")

    assert sorted(repo.resolve_entries("main", logical_prefix="foo")) == ["foo/1.txt"]


def test_prefix_listing_covers_every_bucket(sharded: ReflakeRepository) -> None:
    paths = _flattened(sharded)
    listed = sorted(sharded.resolve_entries("main", logical_prefix="d"))
    assert listed == sorted(paths)
    one = paths[len(paths) // 2]
    assert list(sharded.resolve_entries("main", logical_prefix=one)) == [one]
    assert sorted(sharded.resolve_entries("main", logical_prefix="d/")) == sorted(paths)
