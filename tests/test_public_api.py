"""Public API surface, obstore CAS, VFS + DuckDB reads, and lazy-import contract."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from reflake import (
    NotFoundError,
    ReflakeFileSystem,
    create_repository,
    open_repository,
)
from reflake.cli import run_cli
from reflake.core.storage import memory_store


def test_top_level_exports_are_the_stable_surface() -> None:
    import reflake

    for name in (
        "init_repository",
        "create_repository",
        "open_repository",
        "ReflakeRepository",
        "Transaction",
        "ReflakeFileSystem",
        "ReflakeURI",
        "push",
        "pull",
        "fetch",
        "ReflakeError",
        "ConflictError",
        "NotFoundError",
        "IntegrityError",
        "StorageError",
        "SquashResult",
        "SyncResult",
        "WorktreeStatus",
    ):
        assert hasattr(reflake, name), name

    for internal in (
        "ObstoreObjectStore",
        "ObjectStore",
        "Entry",
        "blake3_digest_file",
    ):
        assert not hasattr(reflake, internal), internal


def test_obstore_atomic_cas_conditional_write() -> None:
    store = memory_store()

    assert (
        store.compare_and_set_branch_ref("main", "1" * 64, expected_commit_id=None)
        is True
    )
    ref_state = store.read_branch_ref("main")
    assert ref_state is not None and ref_state.commit_id == "1" * 64

    # Create-only CAS on an existing branch fails.
    assert (
        store.compare_and_set_branch_ref("main", "2" * 64, expected_commit_id=None)
        is False
    )

    # CAS with wrong expected commit fails.
    assert (
        store.compare_and_set_branch_ref("main", "2" * 64, expected_commit_id="0" * 64)
        is False
    )

    # CAS with matching expected commit succeeds.
    assert (
        store.compare_and_set_branch_ref("main", "2" * 64, expected_commit_id="1" * 64)
        is True
    )
    updated_state = store.read_branch_ref("main")
    assert updated_state is not None and updated_state.commit_id == "2" * 64


def test_vfs_remote_dataset_roots(memory_remote, tmp_path: Path, monkeypatch) -> None:
    memory_remote()
    repo_uri = "s3://demo-bucket/repos/remote_demo"
    monkeypatch.chdir(tmp_path)

    (tmp_path / "data.txt").write_text("s3 dataset content")
    assert run_cli(["--repo", repo_uri, "init"]) == 0
    assert run_cli(["--repo", repo_uri, "commit", "-m", "remote seed"]) == 0

    fs = ReflakeFileSystem(dataset_roots={"remote": repo_uri})
    assert fs.dataset_roots["remote"] == repo_uri

    with fs.open("reflake://remote@main/data.txt", "rb") as handle:
        assert handle.read() == b"s3 dataset content"

    # Reads are seekable ranged reads via ObstoreReader.
    with fs.open("reflake://remote@main/data.txt", "rb") as handle:
        assert handle.seekable()
        handle.seek(-7, 2)
        assert handle.read(7) == b"content"

    entries = fs.ls("reflake://remote@main/")
    assert len(entries) == 1
    assert entries[0]["name"] == "reflake://remote@main/data.txt"


def test_duckdb_reads_reflake_uris(tmp_path: Path) -> None:
    """DuckDB registers ReflakeFileSystem and queries Parquet via ObstoreReader."""
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(
        pa.table({"id": pa.array(range(1000), pa.int64())}),
        tmp_path / "data.parquet",
        row_group_size=100,
    )
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "seed"]) == 0

    duckdb.register_filesystem(ReflakeFileSystem(dataset_roots={"ds": tmp_path}))
    try:
        rows = duckdb.sql(
            "SELECT count(*) FROM "
            "read_parquet('reflake://ds@main/data.parquet') WHERE id >= 900"
        ).fetchall()
    finally:
        duckdb.unregister_filesystem("reflake")
    assert rows == [(100,)]


def test_duckdb_reads_remote_reflake_uris(
    tmp_path: Path, memory_remote, monkeypatch
) -> None:
    """DuckDB also queries Parquet stored on a remote obstore repository."""
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    memory_remote()
    repo_uri = "s3://demo-bucket/repos/duckdb_remote"
    pq.write_table(
        pa.table({"id": pa.array(range(500), pa.int64())}),
        tmp_path / "remote.parquet",
        row_group_size=100,
    )
    monkeypatch.chdir(tmp_path)
    assert run_cli(["--repo", repo_uri, "init"]) == 0
    assert run_cli(["--repo", repo_uri, "commit", "-m", "seed"]) == 0

    duckdb.register_filesystem(ReflakeFileSystem(dataset_roots={"rds": repo_uri}))
    try:
        rows = duckdb.sql(
            "SELECT count(*) FROM "
            "read_parquet('reflake://rds@main/remote.parquet') WHERE id < 50"
        ).fetchall()
    finally:
        duckdb.unregister_filesystem("reflake")
    assert rows == [(50,)]


def test_repository_methods_cover_convenience_operations(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("content a")
    repo = create_repository(tmp_path)
    commit_id = repo.commit("commit 1")
    assert len(commit_id) == 64

    assert repo.cat("main", "a.txt") == b"content a"
    logs = list(repo.reflog("main"))
    assert len(logs) >= 1 and "commit" in logs[0]

    branches = repo.branches()
    assert len(branches) == 1
    assert branches[0]["branch"] == "main"
    assert branches[0]["commit_id"] == commit_id

    gc_res = repo.gc(dry_run=True)
    assert gc_res.reachable_commits == 1
    assert gc_res.orphan_commits == 0


def test_not_a_repository_validation(tmp_path: Path, capsys) -> None:
    empty_dir = tmp_path / "uninitialized"
    empty_dir.mkdir()

    assert run_cli(["--repo", str(empty_dir), "status"]) == 3
    err = capsys.readouterr().err
    assert "not a reflake repository" in err

    with pytest.raises(NotFoundError):
        open_repository(empty_dir, must_exist=True)


def test_commit_json_flag(tmp_path: Path, capsys) -> None:
    (tmp_path / "file.txt").write_text("hello json")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "--json", "commit", "-m", "init"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert "commit_id" in out and len(out["commit_id"]) == 64


def test_import_reflake_does_not_pull_optional_backends() -> None:
    """`import reflake` stays cheap: optional extras load on first use only."""
    program = (
        "import sys, reflake\n"
        "heavy = {'boto3', 'botocore', 'duckdb', 'pyarrow', 'fsspec'}\n"
        "print(sorted(m for m in heavy if m in sys.modules))\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", program], capture_output=True, text=True, check=False
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "[]", completed.stdout


def test_optional_exports_resolve_on_access() -> None:
    import reflake

    assert "ReflakeFileSystem" in reflake.__all__
    assert reflake.ReflakeFileSystem.protocol == "reflake"
    assert reflake.ReflakeFileSystem is reflake.ReflakeFileSystem
