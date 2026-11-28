"""Mandatory validation: memory bounds, streaming invariants, CAS, and scale."""

from __future__ import annotations

import time
import tracemalloc
from pathlib import Path

import pytest

from reflake import ReflakeFileSystem, create_repository, open_repository
from reflake.core.models import ConflictError, Entry
from reflake.core.storage import ObstoreObjectStore, memory_store
from reflake.core.tree import parse_tree_object
from reflake.core.utils import FileEntry, walk_files


def test_metadata_only_diff_rm_mv_do_not_read_blobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("alpha")
    (tmp_path / "b.txt").write_text("beta")
    repo = create_repository(tmp_path)
    c1 = repo.commit("c1")

    def forbid_blob_read(*_args, **_kwargs):
        raise AssertionError("Metadata operation must never read blob bytes")

    monkeypatch.setattr(ObstoreObjectStore, "read_blob_bytes", forbid_blob_read)
    monkeypatch.setattr(ObstoreObjectStore, "open_blob", forbid_blob_read)

    repo.mv("a.txt", "a_moved.txt")
    repo.rm(["b.txt"])
    c2 = repo.head_commit()
    assert c2 is not None
    changes = repo.diff(c1, c2)
    assert {(c.path, c.change) for c in changes} == {
        ("a.txt", "removed"),
        ("a_moved.txt", "added"),
        ("b.txt", "removed"),
    }


def test_memory_safe_tree_build_100k_entries(tmp_path: Path) -> None:
    """Building a 100k-entry tree with 256-hash-bucketing stays bounded in RAM."""
    repo = create_repository(tmp_path)
    digest = "a" * 64

    def entry_gen():
        for i in range(100_000):
            yield Entry(
                path=f"dir_{i // 1000:03d}/file_{i:06d}.bin",
                kind="b",
                hash=digest,
                size=1024,
            )

    tracemalloc.start()
    try:
        root_tree = repo.tree_writer.build_from_entries(entry_gen())
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert len(root_tree) == 64
    assert peak_bytes < 80 * 1024 * 1024, f"peak memory {peak_bytes / 1e6:.1f} MiB"
    found = repo.store.lookup_entry(root_tree, "dir_042/file_042123.bin")
    assert found is not None and found.size == 1024


def test_entry_validation_rejects_invalid_payloads() -> None:
    with pytest.raises(ValueError):
        Entry(path="", kind="b", hash="a" * 64, size=1)
    with pytest.raises(ValueError):
        Entry(path="a.txt", kind="b", hash="not-a-hash", size=1)
    with pytest.raises(ValueError):
        Entry(path="a.txt", kind="b", hash="a" * 64, size=-1)
    with pytest.raises(ValueError):
        Entry(path="a.txt", kind="m", hash="a" * 64, size=1, source_uri=None)
    with pytest.raises(ValueError):
        Entry.parse("not-json")


def test_corrupt_tree_object_payloads_are_rejected() -> None:
    with pytest.raises(ValueError):
        parse_tree_object(b"not json\n")
    # Unsorted names rejected.
    unsorted = f'["b","z.txt","{"a" * 64}",1]\n["b","a.txt","{"a" * 64}",1]\n'.encode()
    with pytest.raises(ValueError, match="sorted by name"):
        parse_tree_object(unsorted)


def test_exact_lookup_does_not_full_walk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for d in range(20):
        folder = tmp_path / f"dir_{d:02d}"
        folder.mkdir()
        (folder / "f.txt").write_text(f"v{d}")
    repo = create_repository(tmp_path)
    repo.commit("seed")

    repo.store.tree_cache._entries.clear()
    reads: list[str] = []
    real = repo.store._walker._read_tree  # noqa: SLF001

    def counting(h: str) -> bytes | None:
        reads.append(h)
        return real(h)

    monkeypatch.setattr(repo.store._walker, "_read_tree", counting)  # noqa: SLF001
    entry = repo.resolve_entry("main", "dir_10/f.txt")
    assert entry is not None
    assert len(reads) == 2  # root + dir_10 only


def test_commit_cache_is_bounded(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "f.txt").write_text("0")
    repo.refs._commit_cache._maxsize = 5  # noqa: SLF001
    for i in range(10):
        (tmp_path / "f.txt").write_text(str(i))
        repo.commit(f"c{i}")
    assert len(repo.refs._commit_cache) <= 5  # noqa: SLF001


def test_uri_routing_supports_blob_and_pointer_entries(tmp_path: Path) -> None:
    (tmp_path / "blob.txt").write_text("blob-data")
    (tmp_path / "ptr.txt").write_text("ptr-data")
    repo = create_repository(tmp_path)
    repo.commit("c1", ["blob.txt"], identity_mode="content")
    repo.commit("c2", ["ptr.txt"], identity_mode="pointer")

    fs = ReflakeFileSystem(dataset_roots={"ds": tmp_path})
    with fs.open("reflake://ds@main/blob.txt", "rb") as f:
        assert f.read() == b"blob-data"
    with fs.open("reflake://ds@main/ptr.txt", "rb") as f:
        assert f.read() == b"ptr-data"


def test_current_branch_preference_is_local_per_client(tmp_path: Path) -> None:
    store = memory_store()
    wt_a = tmp_path / "a"
    wt_b = tmp_path / "b"
    wt_a.mkdir()
    wt_b.mkdir()
    (wt_a / "seed.txt").write_text("seed")

    repo_a = open_repository(wt_a, store=store, client_root=tmp_path / "ca")
    repo_a.commit("seed")
    repo_a.branch("dev")
    repo_a.checkout("dev")

    repo_b = open_repository(wt_b, store=store, client_root=tmp_path / "cb")
    assert repo_a.current_branch() == "dev"
    assert repo_b.current_branch() == "main"


def test_commit_and_merge_fail_clearly_on_branch_conflict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("a")
    repo = create_repository(tmp_path)
    repo.commit("base")

    monkeypatch.setattr(repo.store, "compare_and_set_branch_ref", lambda *a, **k: False)
    (tmp_path / "b.txt").write_text("b")
    with pytest.raises(ConflictError):
        repo.commit("conflict", ["b.txt"])


def test_walk_files_sorted_and_carries_stat_info(tmp_path: Path) -> None:
    for rel in ("z.txt", "a/b.txt", "a/a.txt", "m.txt"):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(rel)
    entries = list(walk_files(tmp_path))
    assert [e.relative_path for e in entries] == [
        "a/a.txt",
        "a/b.txt",
        "m.txt",
        "z.txt",
    ]
    assert all(
        isinstance(e, FileEntry) and e.size > 0 and e.mtime_ns > 0 for e in entries
    )


def test_streaming_diff_20k_files_performance(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    digest_a = "a" * 64
    digest_b = "b" * 64

    t1 = repo.tree_writer.build_from_entries(
        Entry(path=f"d{i // 200:03d}/f{i:05d}.txt", kind="b", hash=digest_a, size=1)
        for i in range(20_000)
    )
    t2 = repo.tree_writer.splice_tree(
        parent_tree=t1,
        additions=[Entry(path="d050/f10005.txt", kind="b", hash=digest_b, size=2)],
        removed_prefixes=set(),
    )

    start = time.perf_counter()
    diff = repo.tree_writer.diff_trees(t1, t2)
    elapsed = time.perf_counter() - start
    assert [(d.path, d.change) for d in diff] == [("d050/f10005.txt", "modified")]
    assert elapsed < 1.0, f"diff of 20k files took {elapsed:.2f}s"


def test_three_way_merge_disjoint_and_conflict(tmp_path: Path) -> None:
    (tmp_path / "shared.txt").write_text("base")
    repo = create_repository(tmp_path)
    repo.commit("base")
    repo.branch("side")

    repo.checkout("side")
    (tmp_path / "side.txt").write_text("side")
    repo.commit("side", ["side.txt"])

    repo.checkout("main")
    (tmp_path / "main.txt").write_text("main")
    repo.commit("main", ["main.txt"])

    assert repo.merge("side", "main").updated is True
    assert sorted(repo.resolve_entries("main")) == [
        "main.txt",
        "shared.txt",
        "side.txt",
    ]

    # Conflict case
    repo.branch("c1")
    repo.checkout("c1")
    (tmp_path / "shared.txt").write_text("c1")
    repo.commit("c1", ["shared.txt"])

    repo.checkout("main")
    (tmp_path / "shared.txt").write_text("main2")
    repo.commit("main2", ["shared.txt"])

    with pytest.raises(ConflictError):
        repo.merge("c1", "main")


def test_reflog_and_branches_listing(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("a")
    repo = create_repository(tmp_path)
    c1 = repo.commit("first")
    assert any(c1 in line for line in repo.reflog("main"))
    assert [b["branch"] for b in repo.branches()] == ["main"]
