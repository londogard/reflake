"""Tests for short SHAs, ~N/^N ancestry, checkout -b, single-arg diff,
optimistic CAS retries, promisor-aware fsck, and shared GC retentions."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import msgspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from reflake import ConflictError, NotFoundError, create_repository, open_repository
from reflake.cli import run_cli
from reflake.core.storage import memory_store


def test_short_commit_prefixes_head_and_relative_ancestry(
    tmp_path: Path, capsys
) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "f.txt").write_text("v1")
    c1 = str(repo.commit("c1"))
    (tmp_path / "f.txt").write_text("v2")
    c2 = str(repo.commit("c2"))
    (tmp_path / "f.txt").write_text("v3")
    c3 = str(repo.commit("c3"))

    # Short commit prefixes (7..12 chars), HEAD, ~N, and ^N.
    assert repo.resolve_ref(c1[:7]) == c1
    assert repo.resolve_ref(c2[:12]) == c2
    assert repo.resolve_ref("HEAD") == c3
    assert repo.resolve_ref("HEAD~") == c2
    assert repo.resolve_ref("HEAD~2") == c1
    assert repo.resolve_ref("main^") == c2
    assert repo.resolve_ref(f"{c3[:8]}~2") == c1

    with pytest.raises(NotFoundError):
        repo.resolve_ref("HEAD~5")

    # Merge commit second parent (`^2`).
    repo.branch("side", start_ref=c1[:8])
    repo.checkout("side")
    (tmp_path / "side.txt").write_text("side")
    c_side = str(repo.commit("side work", ["side.txt"]))
    repo.checkout("main")
    merged = repo.merge("side", "main")
    assert repo.resolve_ref(f"{merged.commit_id[:10]}^1") == c3
    assert repo.resolve_ref(f"{merged.commit_id[:10]}^2") == c_side

    # DuckDB time-travel query directly over `@main~1`!
    pq.write_table(pa.table({"v": [10]}), tmp_path / "t.parquet")
    repo.commit("t v1", ["t.parquet"])
    pq.write_table(pa.table({"v": [20]}), tmp_path / "t.parquet")
    repo.commit("t v2", ["t.parquet"])

    duckdb.register_filesystem(repo.vfs("ds"))
    try:
        prev = duckdb.sql(
            "SELECT v FROM read_parquet('reflake://ds@main~1/t.parquet')"
        ).fetchall()
        curr = duckdb.sql(
            "SELECT v FROM read_parquet('reflake://ds@HEAD/t.parquet')"
        ).fetchall()
    finally:
        duckdb.unregister_filesystem("reflake")
    assert prev == [(10,)]
    assert curr == [(20,)]
    capsys.readouterr()


def test_checkout_dash_b_and_single_arg_diff(tmp_path: Path, capsys) -> None:
    # `checkout -b` even works on an unborn repository before the first commit!
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    assert run_cli(["--repo", str(tmp_path), "checkout", "-b", "trunk"]) == 0
    (tmp_path / "a.txt").write_text("base")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "base"]) == 0
    assert run_cli(["--repo", str(tmp_path), "tag", "v1"]) == 0

    (tmp_path / "b.txt").write_text("trunk-extra")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "trunk2", "b.txt"]) == 0

    # `checkout -b hotfix v1` branches off historical tag `v1` and switches to it!
    assert run_cli(["--repo", str(tmp_path), "checkout", "-b", "hotfix", "v1"]) == 0
    repo = open_repository(tmp_path)
    assert repo.current_branch() == "hotfix"
    assert list(repo.resolve_entries("hotfix")) == ["a.txt"]

    (tmp_path / "fix.txt").write_text("patched")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "patch", "fix.txt"]) == 0
    capsys.readouterr()

    # Single-argument `reflake diff v1` diffs `v1` -> current branch (`hotfix`)!
    assert run_cli(["--repo", str(tmp_path), "diff", "v1"]) == 0
    out = capsys.readouterr().out.strip()
    assert out == "A fix.txt"


def test_optimistic_cas_auto_retry_merges_disjoint_and_rejects_overlap(
    tmp_path: Path,
) -> None:
    store = memory_store()
    seed_wt = tmp_path / "seed"
    seed_wt.mkdir()
    (seed_wt / "shared.txt").write_text("v0")
    seed_repo = open_repository(seed_wt, store=store, client_root=tmp_path / "cs-seed")
    seed_repo.commit("seed")

    # 1. Deterministic race on DISJOINT paths: tx_a pins base before repo_b commits,
    # then tx_a commits with retries=2 -> succeeds via metadata re-splice!
    wt_a = tmp_path / "wt_a"
    wt_b = tmp_path / "wt_b"
    wt_a.mkdir()
    wt_b.mkdir()
    (wt_a / "part_a.txt").write_text("alpha")
    (wt_b / "part_b.txt").write_text("beta")

    repo_a = open_repository(wt_a, store=store, client_root=tmp_path / "ca")
    repo_b = open_repository(wt_b, store=store, client_root=tmp_path / "cb")

    tx_a = repo_a.transaction("add part_a", retries=2)
    tx_a.add(["part_a.txt"])  # Pins base to seed commit and uploads blob once.
    repo_b.commit("add part_b", ["part_b.txt"])  # Advances main underneath tx_a!

    cid_a = tx_a.commit()
    assert cid_a is not None
    entries = seed_repo.resolve_entries("main")
    assert {"shared.txt", "part_a.txt", "part_b.txt"} <= set(entries)

    # 2. Race on OVERLAPPING path: must STILL fail closed with ConflictError!
    (wt_a / "shared.txt").write_text("from-a")
    (wt_b / "shared.txt").write_text("from-b")
    tx_conflict = repo_a.transaction("edit shared a", retries=3)
    tx_conflict.add(["shared.txt"])
    repo_b.commit("edit shared b", ["shared.txt"])
    with pytest.raises(ConflictError, match="shared.txt"):
        tx_conflict.commit()

    # 3. Multi-threaded parallel partition writers (6 workers hitting CAS at once).
    def write_shard(idx: int) -> str:
        w_dir = tmp_path / f"worker_{idx}"
        w_dir.mkdir()
        f_path = w_dir / "data.txt"
        f_path.write_text(f"shard-{idx}")
        w_repo = open_repository(w_dir, store=store, client_root=tmp_path / f"cw_{idx}")
        return str(
            w_repo.commit(
                f"shard {idx}",
                [str(f_path)],
                destination_path=f"shards/p={idx}/data.txt",
                retries=8,
            )
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(write_shard, range(6)))
    assert len(results) == 6
    final_entries = seed_repo.resolve_entries("main", logical_prefix="shards")
    assert len(final_entries) == 6


def test_promisor_aware_fsck_on_metadata_only_clone(
    tmp_path: Path, memory_remote, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    hub = memory_remote()
    src = tmp_path / "src"
    src.mkdir()
    (src / "a.txt").write_text("alpha-bytes")
    remote_uri = "s3://demo-bucket/repos/fsck-promisor"
    monkeypatch.chdir(src)
    assert run_cli(["--repo", remote_uri, "init"]) == 0
    assert run_cli(["--repo", remote_uri, "commit", "-m", "seed"]) == 0
    capsys.readouterr()

    clone_dir = tmp_path / "clone"
    assert run_cli(["clone", remote_uri, str(clone_dir)]) == 0
    capsys.readouterr()

    cloned = open_repository(clone_dir)
    assert list(cloned.store.iter_object_ids("blob")) == []

    # Both fast `fsck` and `fsck --verify-blobs` pass on the metadata-only clone!
    assert cloned.fsck().ok
    res_verified = cloned.fsck(verify_blobs=True)
    assert res_verified.ok and res_verified.verified_blobs == 1
    # Verifying via promisor does NOT force-download blobs into local `.reflake/blobs/`.
    assert list(cloned.store.iter_object_ids("blob")) == []

    # If the blob is actually deleted from the remote promisor too, fsck catches it!
    for key in hub.keys():
        if "/blobs/" in key:
            hub.delete(f"s3://demo-bucket/{key}")
    broken = open_repository(clone_dir).fsck()
    assert not broken.ok and len(broken.missing_objects) == 1


def test_shared_retention_pins_protect_across_clients_and_expire(
    tmp_path: Path, capsys
) -> None:
    store = memory_store()
    wt_a = tmp_path / "a"
    wt_b = tmp_path / "b"
    wt_a.mkdir()
    wt_b.mkdir()

    # Client A commits c1, then commits `dangling`, resets main back to c1,
    # and pins `dangling` via shared `retain` so Client B's GC keeps it!
    (wt_a / "base.txt").write_text("base")
    repo_a = open_repository(wt_a, store=store, client_root=tmp_path / "ca")
    c1 = str(repo_a.commit("c1"))

    (wt_a / "old.txt").write_text("protected-by-pin")
    dangling = str(repo_a.commit("dangling", ["old.txt"]))
    repo_a.reset(c1)

    pin = repo_a.retain("audit-hold", dangling[:10], ttl_seconds=3600)
    assert pin["commit_id"] == dangling

    # Client B (no local reflog for `dangling`!) runs aggressive GC (`grace_seconds=0`).
    repo_b = open_repository(wt_b, store=store, client_root=tmp_path / "cb")
    gc1 = repo_b.gc(dry_run=False, grace_seconds=0)
    assert gc1.orphan_commits == 0
    assert repo_b.cat(dangling[:10], "old.txt") == b"protected-by-pin"

    # Expire the retention pin and re-run Client B's GC: expired pin + commit swept!
    expired_payload = msgspec.json.encode(
        {
            "name": "audit-hold",
            "commit_id": dangling,
            "created_at": datetime.now(UTC).isoformat(),
            "expires_at": (datetime.now(UTC) - timedelta(seconds=10)).isoformat(),
        }
    )
    store.write_keep_ref("audit-hold", expired_payload)
    gc2 = repo_b.gc(dry_run=False, grace_seconds=0)
    assert gc2.pruned is True
    assert repo_b.retentions() == []
    assert not store.object_exists("commit", dangling)

    # Verify CLI `reflake retain` create / list / delete lifecycle.
    local_dir = tmp_path / "cli_ret"
    local_dir.mkdir()
    (local_dir / "x.txt").write_text("x")
    assert run_cli(["--repo", str(local_dir), "init"]) == 0
    assert run_cli(["--repo", str(local_dir), "commit", "-m", "seed"]) == 0
    assert run_cli(["--repo", str(local_dir), "retain", "job-1", "--ttl", "600"]) == 0
    assert run_cli(["--repo", str(local_dir), "retain", "-l"]) == 0
    assert "job-1" in capsys.readouterr().out
    assert run_cli(["--repo", str(local_dir), "retain", "-d", "job-1"]) == 0
    capsys.readouterr()
