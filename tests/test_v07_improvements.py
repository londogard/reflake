"""Tests for v0.7+ architectural, performance, usability, and ecosystem upgrades."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import reflake.core.ops as ops_mod
import reflake.core.storage as storage_mod
import reflake.core.tree as tree_mod
from reflake import (
    DiffSummary,
    NotFoundError,
    ReflakeFileSystem,
    create_repository,
    open_repository,
    push,
)
from reflake.cli import run_cli
from reflake.core.storage import ObstoreObjectStore


def test_bucketed_tree_collapses_canonically_on_shrink_and_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Shrinking or merging a bucketed dir <= MAX_TREE_ENTRIES restores hash."""
    monkeypatch.setattr(tree_mod, "MAX_TREE_ENTRIES", 4)

    # Repo 1: grows > 4 (bucketed), then removes files back down to 2.
    r1 = create_repository(tmp_path / "r1")
    for i in range(8):
        (tmp_path / "r1" / f"file_{i}.txt").write_text(f"payload-{i}")
    c_wide = r1.commit("wide")
    wide_entries = tree_mod.parse_tree_object(
        r1.store.read_tree_bytes(r1.read_commit(c_wide).tree) or b""
    )
    assert tree_mod.is_bucketed(wide_entries)

    c_shrunk = r1.rm([f"file_{i}.txt" for i in range(2, 8)])
    shrunk_tree = r1.read_commit(c_shrunk.commit_id).tree

    # Repo 2: fresh repo with only those 2 files from the start.
    r2 = create_repository(tmp_path / "r2")
    for i in range(2):
        (tmp_path / "r2" / f"file_{i}.txt").write_text(f"payload-{i}")
    c_fresh = r2.commit("fresh")
    fresh_tree = r2.read_commit(c_fresh).tree

    assert shrunk_tree == fresh_tree

    # Also verify 3-way merge collapsing from bucketed branches to <= MAX_TREE_ENTRIES.
    r3 = create_repository(tmp_path / "r3")
    for i in range(8):
        (tmp_path / "r3" / f"file_{i}.txt").write_text(f"payload-{i}")
    r3.commit("base")
    r3.branch("side")
    r3.rm(["file_2.txt", "file_3.txt", "file_4.txt"])
    r3.checkout("side")
    r3.rm(["file_5.txt", "file_6.txt", "file_7.txt"])
    r3.checkout("main")
    merged = r3.merge("side", "main")
    assert r3.read_commit(merged.commit_id).tree == fresh_tree


def test_recursive_hamt_bucketing_handles_deep_splits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When individual hash buckets exceed MAX_TREE_ENTRIES, HAMT splits recursively."""
    monkeypatch.setattr(tree_mod, "MAX_TREE_ENTRIES", 2)
    repo = create_repository(tmp_path)
    # Force collisions in the same top-level bucket ("00".."ff") so depth>=1 engages.
    target_bucket = tree_mod.bucket_for_name("seed_0", depth=0)
    colliding: list[str] = []
    idx = 0
    while len(colliding) < 6:
        candidate = f"item_{idx}.txt"
        if tree_mod.bucket_for_name(candidate, depth=0) == target_bucket:
            colliding.append(candidate)
        idx += 1

    for name in colliding:
        (tmp_path / name).write_text(f"data-{name}")
    cid = repo.commit("deep hamt")
    assert repo.read_commit(cid).tree

    assert sorted(repo.resolve_entries("main")) == sorted(colliding)
    for name in colliding:
        found = repo.resolve_entry("main", name)
        assert found is not None and found.path == name

    # Splice add + rm inside multi-level HAMT and verify canonical collapse.
    (tmp_path / "extra.txt").write_text("extra")
    repo.commit("add extra", ["extra.txt"])
    repo.rm(colliding[1:] + ["extra.txt"])
    assert list(repo.resolve_entries("main")) == [colliding[0]]


def test_status_supports_tags_commit_ids_and_rejects_unknown_ref(
    tmp_path: Path,
) -> None:
    (tmp_path / "a.txt").write_text("alpha")
    (tmp_path / "b.txt").write_text("beta")
    repo = create_repository(tmp_path)
    c1 = repo.commit("v1 commit")
    repo.tag("v1")

    assert repo.status(ref="v1").clean
    assert repo.status(ref=str(c1)).clean

    (tmp_path / "b.txt").write_text("beta-updated")
    (tmp_path / "c.txt").write_text("gamma")
    repo.commit("v2 commit")

    st_v1 = repo.status(ref="v1")
    assert st_v1.added == ["c.txt"]
    assert st_v1.modified == ["b.txt"]
    assert st_v1.removed == []

    with pytest.raises(NotFoundError):
        repo.status(ref="does-not-exist")


def test_deduplicated_stale_blob_refreshes_mtime_for_gc_safety(
    tmp_path: Path,
) -> None:
    """Re-referencing an old orphan blob refreshes mtime so concurrent GC skips it."""
    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()
    repo = create_repository(repo_dir)
    (repo_dir / "seed.txt").write_text("seed")
    repo.commit("seed")

    # Fabricate an orphan blob from 10 days ago matching incoming content.
    incoming = tmp_path / "incoming.bin"
    incoming.write_bytes(b"reused-old-content" * 50)
    from reflake.core.utils import blake3_digest_file

    digest = blake3_digest_file(incoming)
    blob_path = repo.store.blob_path(digest)
    blob_path.parent.mkdir(parents=True, exist_ok=True)
    blob_path.write_bytes(incoming.read_bytes())
    ten_days_ago = time.time() - 10 * 86400
    os.utime(blob_path, (ten_days_ago, ten_days_ago))

    # Materialize blob as an in-flight writer would BEFORE branch CAS completes.
    repo.store.materialize_blob_file(incoming, known_digest=digest)

    # Concurrent GC with 1-day grace window must see the refreshed mtime and keep it!
    gc_res = repo.gc(dry_run=False, grace_seconds=86400)
    assert gc_res.skipped_young >= 1
    assert repo.store.object_exists("blob", digest)


def test_gc_sqlite_spill_bounds_ram_and_cleans_temp_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ops_mod, "_GC_MEMORY_SET_LIMIT", 4)
    repo = create_repository(tmp_path)
    for i in range(15):
        (tmp_path / f"f_{i:02d}.txt").write_text(f"unique-blob-{i}")
    repo.commit("many blobs")

    # Add an old orphan blob that should be pruned, and a young one that should stay.
    old_hash = "e" * 64
    young_hash = "f" * 64
    for bh in (old_hash, young_hash):
        bp = repo.store.blob_path(bh)
        bp.parent.mkdir(parents=True, exist_ok=True)
        bp.write_bytes(b"orphan")
    past = time.time() - 5 * 86400
    os.utime(repo.store.blob_path(old_hash), (past, past))

    res = repo.gc(dry_run=False, grace_seconds=86400)
    assert res.reachable_blobs == 15
    assert res.orphan_blobs == 2
    assert res.skipped_young == 1
    assert res.pruned is True
    assert not repo.store.object_exists("blob", old_hash)
    assert repo.store.object_exists("blob", young_hash)


def test_full_worktree_commit_is_o_changes_and_supports_no_allow_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for d in range(25):
        sub = tmp_path / f"dir_{d:02d}"
        sub.mkdir()
        (sub / "a.txt").write_text(f"stable-{d}")
    repo = create_repository(tmp_path)
    repo.commit("initial")

    # Modify 1 file: full-worktree commit must not read untouched sibling subtrees.
    (tmp_path / "dir_07" / "a.txt").write_text("updated-07")
    repo.store.tree_cache._entries.clear()

    def forbid_lookup(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Worktree delta must not call per-file lookup_entry")

    monkeypatch.setattr(repo.store, "lookup_entry", forbid_lookup)
    c2 = repo.commit("one edit")
    assert c2.stats.modified == 1 and c2.stats.added == 0 and c2.stats.removed == 0

    with pytest.raises(ValueError, match="Nothing to commit"):
        repo.commit("should fail", allow_empty=False)
    assert (
        run_cli(["--repo", str(tmp_path), "commit", "-m", "empty", "--no-allow-empty"])
        == 1
    )


def test_incremental_push_prunes_unchanged_subtrees_and_skips_tmp_spool(
    tmp_path: Path, memory_remote, monkeypatch: pytest.MonkeyPatch
) -> None:
    memory_remote()
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    # Create > EXISTENCE_PROBE_THRESHOLD (64) files across directories.
    for i in range(80):
        sub = src_dir / f"d_{i // 4:02d}"
        sub.mkdir(exist_ok=True)
        (sub / f"f_{i:03d}.txt").write_text(f"blob-{i}")
    repo = create_repository(src_dir)
    repo.commit("seed 80")
    remote_uri = "s3://demo-bucket/repos/inc-sync"
    push(repo, remote_uri)

    # Incremental 1-file edit + push must NOT call iter_object_ids (no S3 bucket LIST)
    # and must NOT call write_blob_stream (uploads directly from local blob file).
    (src_dir / "d_03" / "f_012.txt").write_text("blob-12-edited")
    repo.commit("edit 1")

    def forbid_list(self: Any, kind: str) -> Any:
        raise AssertionError(f"Unexpected full bucket listing for {kind}")

    def forbid_stream(self: Any, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Local push should use write_blob_file, not stream spool")

    orig_iter = ObstoreObjectStore.iter_object_ids
    orig_stream = ObstoreObjectStore.write_blob_stream
    monkeypatch.setattr(ObstoreObjectStore, "iter_object_ids", forbid_list)
    monkeypatch.setattr(ObstoreObjectStore, "write_blob_stream", forbid_stream)

    res = push(repo, remote_uri)
    assert res.updated is True
    assert res.commits == 1
    assert res.blobs == 1

    # Same-bucket remote-to-remote push uses server-side obstore.copy!
    monkeypatch.setattr(ObstoreObjectStore, "iter_object_ids", orig_iter)
    monkeypatch.setattr(ObstoreObjectStore, "write_blob_stream", orig_stream)
    remote_src = open_repository(remote_uri, worktree=tmp_path)
    copy_calls: list[str] = []
    real_copy = ObstoreObjectStore.copy_blob_from

    def track_copy(self: Any, source_uri: str, blob_hash: str) -> bool:
        copy_calls.append(blob_hash)
        return real_copy(self, source_uri, blob_hash)

    monkeypatch.setattr(ObstoreObjectStore, "copy_blob_from", track_copy)
    push(remote_src, "s3://demo-bucket/repos/same-bucket-clone")
    # 80 initial blobs + 1 edited blob in history = 81 server-side copies!
    assert len(copy_calls) == 81


def test_source_backend_connection_pooling(
    tmp_path: Path, memory_remote, monkeypatch: pytest.MonkeyPatch
) -> None:
    hub = memory_remote({f"raw/f_{i}.txt": f"v{i}".encode() for i in range(12)})
    assert hub.keys()

    calls = 0
    current_from_url = storage_mod.from_url

    def counting_from_url(url: str, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return current_from_url(url, **kwargs)

    monkeypatch.setattr(storage_mod, "from_url", counting_from_url)
    repo = create_repository(tmp_path)
    repo.commit("pointers", ["s3://demo-bucket/raw"], identity_mode="pointer")
    assert calls == 1
    ver = repo.verify(drift_check=True)
    assert ver.candidate_entries == 12
    assert ver.drifted_paths == []
    # Reused pooled backend across commit + all 12 drift HEAD checks (still 1 total!).
    assert calls == 1


def test_resolve_storage_uris_and_self_describing_vfs(
    tmp_path: Path, memory_remote, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    memory_remote()
    src = tmp_path / "src"
    src.mkdir()
    pq.write_table(
        pa.table({"id": [1, 2, 3], "val": ["a", "b", "c"]}), src / "part0.parquet"
    )
    (src / "notes.txt").write_text("notes")

    remote_uri = "s3://demo-bucket/datasets/multimodal"
    monkeypatch.chdir(src)
    assert run_cli(["--repo", remote_uri, "init"]) == 0
    assert run_cli(["--repo", remote_uri, "commit", "-m", "v1"]) == 0
    capsys.readouterr()

    remote_repo = open_repository(remote_uri)
    parquet_uris = remote_repo.resolve_storage_uris("main", "*.parquet")
    assert list(parquet_uris) == ["part0.parquet"]
    assert parquet_uris["part0.parquet"].startswith(
        "s3://demo-bucket/datasets/multimodal/blobs/"
    )

    # CLI `reflake uris --values-only`
    assert run_cli(["--repo", remote_uri, "uris", "*.parquet", "--values-only"]) == 0
    assert capsys.readouterr().out.strip() == parquet_uris["part0.parquet"]

    # Zero-catalog self-describing reflake://s3://... URI in DuckDB!
    fs = ReflakeFileSystem()
    self_uri = f"reflake://{remote_uri}@main/part0.parquet"
    pinned = fs.resolve_uri(self_uri)
    assert "@main/" not in pinned and remote_uri in pinned

    duckdb.register_filesystem(fs)
    try:
        rows = duckdb.sql(
            f"SELECT count(*), max(val) FROM read_parquet('{self_uri}')"
        ).fetchall()
    finally:
        duckdb.unregister_filesystem("reflake")
    assert rows == [(3, "c")]

    # Traversal inside self-describing remote prefix is rejected.
    with pytest.raises(ValueError, match="cannot traverse"):
        fs.info("reflake://s3://demo-bucket/datasets/../evil@main/part0.parquet")


def test_cli_flag_safety_checkout_restore_and_parquet_markdown_diff(
    tmp_path: Path, capsys
) -> None:
    pq.write_table(
        pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]}), tmp_path / "table.parquet"
    )
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    # Commit message "-m=--json" and nested subcommand globals both parse cleanly.
    assert run_cli(["--repo", str(tmp_path), "commit", "-m=--json"]) == 0
    capsys.readouterr()
    repo = open_repository(tmp_path)
    head = repo.head_commit()
    assert head is not None and repo.read_commit(head).message == "--json"

    assert run_cli(["--repo", str(tmp_path), "branch", "exp"]) == 0
    assert run_cli(["--repo", str(tmp_path), "checkout", "exp"]) == 0
    pq.write_table(
        pa.table(
            {
                "id": [1, 2, 3, 4, 5],
                "name": ["a", "b", "c", "d", "e"],
                "score": [0.1, 0.2, 0.3, 0.4, 0.5],
            }
        ),
        tmp_path / "table.parquet",
    )
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "add rows and score"]) == 0
    capsys.readouterr()

    # Diff summary & Markdown report capture exact Parquet row & schema deltas.
    summary: DiffSummary = open_repository(tmp_path).diff_summary("main", "exp")
    assert summary.modified == 1
    assert len(summary.parquet_diffs) == 1
    pq_diff = summary.parquet_diffs[0]
    assert pq_diff.rows_before == 3 and pq_diff.rows_after == 5
    assert pq_diff.added_columns == ["score: double"]

    assert run_cli(["--repo", str(tmp_path), "diff", "main..exp", "--markdown"]) == 0
    md = capsys.readouterr().out
    assert "3 → 5 (+2)" in md
    assert "`+score: double`" in md

    # `ls -H` human-readable output
    assert run_cli(["--repo", str(tmp_path), "ls", "-H"]) == 0
    ls_out = capsys.readouterr().out
    assert "table.parquet" in ls_out and ("B" in ls_out or "KiB" in ls_out)

    # `checkout main --restore --force` restores main's 3-row Parquet table!
    assert (
        run_cli(["--repo", str(tmp_path), "checkout", "main", "--restore", "--force"])
        == 0
    )
    capsys.readouterr()
    assert pq.read_table(tmp_path / "table.parquet").num_rows == 3


def test_diff_summary_is_o_changed_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """diff_summary computes byte & Parquet deltas without walking all subtrees."""
    for d in range(30):
        sub = tmp_path / f"dir_{d:02d}"
        sub.mkdir()
        (sub / "f.txt").write_text(f"payload-{d}")
    repo = create_repository(tmp_path)
    repo.commit("base")
    repo.branch("exp")
    repo.checkout("exp")
    (tmp_path / "dir_15" / "f.txt").write_text("payload-15-longer-bytes")
    repo.commit("edit one", ["dir_15/f.txt"])

    repo.store.tree_cache._entries.clear()
    reads: list[str] = []
    real_read = repo.tree_writer._walker._read_tree  # noqa: SLF001

    def counting_read(th: str) -> bytes | None:
        reads.append(th)
        return real_read(th)

    monkeypatch.setattr(repo.tree_writer._walker, "_read_tree", counting_read)  # noqa: SLF001
    summary = repo.diff_summary("main", "exp")
    assert summary.modified == 1
    assert summary.bytes_delta == len("payload-15-longer-bytes") - len("payload-15")
    # Touches only root + dir_15 on each side (<= 6 reads), never all 30 directories!
    assert len(reads) <= 6, f"diff_summary read {len(reads)} tree nodes"
