"""Regression & feature tests for v0.7 review fixes (P0/P1/P2)."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import obstore
import pytest

from reflake import (
    ConflictError,
    IntegrityError,
    ReflakeFileSystem,
    StorageError,
    create_repository,
    open_repository,
    pull,
    push,
)
from reflake.cli import run_cli
from reflake.core.storage import ObstoreObjectStore, memory_store


def test_write_commit_bytes_if_missing_is_idempotent(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "a.txt").write_text("alpha")
    cid = repo.commit("seed")
    payload = repo.store.read_commit_bytes(cid)
    assert payload is not None
    # Content-addressed duplicate write with if_missing=True must not raise.
    repo.store.write_commit_bytes(cid, payload, if_missing=True)


def test_transaction_composes_add_mv_rm_and_pins_base_for_cas(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "incoming.txt").write_text("hello")
    # Unborn branch: add then mv then rm within one transaction.
    with repo.transaction("compose unborn") as tx:
        tx.add(["incoming.txt"])
        tx.mv("incoming.txt", "staged/moved.txt")
        tx.add(["incoming.txt"])
        tx.rm(["incoming.txt"])
    assert sorted(repo.resolve_entries("main")) == ["staged/moved.txt"]

    # Delete a path and move another file into that freed destination.
    (tmp_path / "second.txt").write_text("world")
    repo.commit("add second", ["second.txt"])
    with repo.transaction("replace via rm+mv") as tx:
        tx.rm(["staged/moved.txt"])
        tx.mv("second.txt", "staged/moved.txt")
    assert sorted(repo.resolve_entries("main")) == ["staged/moved.txt"]
    assert repo.cat("main", "staged/moved.txt") == b"world"

    # Base commit is pinned on first read: concurrent advance triggers ConflictError.
    store = memory_store()
    wt_a = tmp_path / "wt_a"
    wt_b = tmp_path / "wt_b"
    wt_a.mkdir()
    wt_b.mkdir()
    (wt_a / "x.txt").write_text("x")
    repo_a = open_repository(wt_a, store=store, client_root=tmp_path / "ca")
    repo_a.commit("base")

    repo_b = open_repository(wt_b, store=store, client_root=tmp_path / "cb")
    tx = repo_a.transaction("tx race")
    tx.mv("x.txt", "y.txt")
    (wt_b / "z.txt").write_text("z")
    repo_b.commit("concurrent winner", ["z.txt"])
    with pytest.raises(ConflictError):
        tx.commit()


def test_status_on_unborn_remote_repo_does_not_mutate_store(
    tmp_path: Path, memory_remote
) -> None:
    hub = memory_remote()
    repo = open_repository("s3://demo-bucket/repos/ro-status", worktree=tmp_path)
    (tmp_path / "local.txt").write_text("data")
    st = repo.status()
    assert st.added == ["local.txt"]
    assert hub.keys() == []


def test_fsck_verify_blobs_flags_unreadable_blob(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("alpha")
    repo = create_repository(tmp_path)
    repo.commit("seed")
    entry = repo.resolve_entry("main", "a.txt")
    assert entry is not None and entry.blob_hash is not None

    def failing_open(_self: Any, _bh: str) -> Any:
        raise OSError("disk read error")

    monkeypatch.setattr(ObstoreObjectStore, "open_blob", failing_open)
    res = repo.fsck(verify_blobs=True)
    assert not res.ok
    assert res.corrupt_blobs == [entry.blob_hash]


def test_sync_waves_bounded_walk_and_tag_metadata_only(
    tmp_path: Path, memory_remote, monkeypatch: pytest.MonkeyPatch
) -> None:
    memory_remote()
    import reflake.core.sync as sync_mod

    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "a.txt").write_text("alpha")
    src = create_repository(src_dir)
    c0 = src.commit("c0")
    (src_dir / "a2.txt").write_text("alpha2")
    c1 = src.commit("c1", ["a2.txt"])
    src.tag("v1", c0)

    copied_kinds: list[str] = []
    real_copy = sync_mod._copy_object  # noqa: SLF001

    def recording_copy(src_s, dst_s, kind, oid):
        copied_kinds.append(kind)
        return real_copy(src_s, dst_s, kind, oid)

    monkeypatch.setattr(sync_mod, "_copy_object", recording_copy)
    remote = "s3://demo-bucket/repos/waves"
    push(src, remote)
    max_blob = max(i for i, k in enumerate(copied_kinds) if k == "blob")
    min_tree = min(i for i, k in enumerate(copied_kinds) if k == "tree")
    max_tree = max(i for i, k in enumerate(copied_kinds) if k == "tree")
    min_commit = min(i for i, k in enumerate(copied_kinds) if k == "commit")
    assert max_blob < min_tree <= max_tree < min_commit

    # Second push stops DAG walk at dst_head (does not re-read c0 ancestor).
    (src_dir / "b.txt").write_text("beta")
    src.commit("c2", ["b.txt"])
    src.refs.clear_commit_cache()
    read_commits: list[str] = []
    real_read_commit = src.refs.read_commit

    def counting_read(cid: str):
        read_commits.append(cid)
        return real_read_commit(cid)

    monkeypatch.setattr(src.refs, "read_commit", counting_read)
    push(src, remote)
    assert c0 not in read_commits
    assert c1 in read_commits

    # Tag metadata-only pull skips blobs and hydrates on full pull.
    push(src, remote, ref="v1")
    dst_dir = tmp_path / "dst"
    dst_dir.mkdir()
    dst = create_repository(dst_dir)
    meta_res = pull(dst, remote, ref="v1", metadata_only=True)
    assert meta_res.updated is True and meta_res.blobs == 0
    full_res = pull(dst, remote, ref="v1", metadata_only=False)
    assert full_res.blobs == 1
    assert dst.cat("v1", "a.txt") == b"alpha"


def test_stat_cache_skips_rehashing_and_can_be_disabled(
    tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    import reflake.core.entries as entries_mod
    import reflake.core.ops as ops_mod

    file_path = tmp_path / "data.txt"
    file_path.write_text("stable-content")
    past = time.time() - 5.0
    os.utime(file_path, (past, past))

    repo = create_repository(tmp_path)
    repo.commit("seed")

    # Reopen cleanly and verify stat cache skips both file hashing and blob writes.
    reopened = open_repository(tmp_path)
    hash_calls: list[Path] = []

    def fail_hash(path: str | Path, **_kwargs: Any) -> str:
        hash_calls.append(Path(path))
        raise AssertionError(f"Unexpected re-hash of {path}")

    def fail_blob_write(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("Unexpected blob write on unchanged file")

    monkeypatch.setattr(ops_mod, "blake3_digest_file", fail_hash)
    monkeypatch.setattr(entries_mod, "blake3_digest_file", fail_hash)
    monkeypatch.setattr(reopened.store, "write_blob_file", fail_blob_write)

    assert reopened.status().clean
    reopened.commit("noop")
    assert hash_calls == []

    # Modifying the file invalidates the stat cache entry.
    monkeypatch.undo()
    file_path.write_text("updated-content-size")
    assert reopened.status().modified == ["data.txt"]

    # Config toggle disables stat cache.
    assert (
        run_cli(["--repo", str(tmp_path), "config", "set", "stat_cache", "false"]) == 0
    )
    capsys.readouterr()
    assert open_repository(tmp_path).stat_cache is None


def test_vfs_ls_is_o_dir_and_supports_catalog_and_resolve_uri(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "dir_a" / "nested").mkdir(parents=True)
    (tmp_path / "dir_a" / "nested" / "deep.txt").write_text("deep")
    (tmp_path / "dir_b").mkdir()
    (tmp_path / "dir_b" / "leaf.txt").write_text("leaf")
    (tmp_path / "top.txt").write_text("top")

    repo = create_repository(tmp_path)
    cid = repo.commit("seed")

    repo.store.tree_cache._entries.clear()  # noqa: SLF001
    reads: list[str] = []
    real_read = repo.store._walker._read_tree  # noqa: SLF001

    def counting_read(th: str) -> bytes | None:
        reads.append(th)
        return real_read(th)

    monkeypatch.setattr(repo.store._walker, "_read_tree", counting_read)  # noqa: SLF001
    fs = ReflakeFileSystem(dataset_roots={"ds": repo})
    top_entries = fs.ls("reflake://ds@main/", detail=False)
    assert top_entries == [
        "reflake://ds@main/dir_a",
        "reflake://ds@main/dir_b",
        "reflake://ds@main/top.txt",
    ]
    # Root listing reads ONLY the root node (1 read), never descending into subdirs.
    assert len(reads) == 1

    # Catalog discovery + resolve_uri pinning.
    catalog_path = tmp_path / "catalog.json"
    catalog_path.write_text(json.dumps({"datasets": {"cat_ds": str(tmp_path)}}))
    monkeypatch.setenv("REFLAKE_CATALOG", str(catalog_path))
    cat_fs = ReflakeFileSystem()
    assert cat_fs.resolve_uri("reflake://cat_ds@main/top.txt") == (
        f"reflake://cat_ds@{cid}/top.txt"
    )


def test_iter_cat_streams_and_detects_corruption(tmp_path: Path, capsys) -> None:
    payload = b"0123456789abcdef" * 4
    (tmp_path / "stream.bin").write_bytes(payload)
    repo = create_repository(tmp_path)
    repo.commit("seed")

    chunks = list(repo.iter_cat("main", "stream.bin", chunk_size=10))
    assert len(chunks) > 1
    assert b"".join(chunks) == payload

    assert run_cli(["--repo", str(tmp_path), "cat", "stream.bin"]) == 0
    assert capsys.readouterr().out.encode() == payload

    entry = repo.resolve_entry("main", "stream.bin")
    assert entry is not None and entry.blob_hash is not None
    repo.store.blob_path(entry.blob_hash).write_bytes(b"corrupt")  # type: ignore[attr-defined]
    with pytest.raises(IntegrityError, match="hash mismatch"):
        list(repo.iter_cat("main", "stream.bin", chunk_size=4))


def test_cli_ergonomics_and_export_and_client_isolation(
    tmp_path: Path, memory_remote, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    memory_remote()
    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()
    (repo_dir / "a.txt").write_text("a")
    (repo_dir / "b.txt").write_text("b")

    assert run_cli(["--repo", str(repo_dir), "init"]) == 0
    c1 = open_repository(repo_dir).commit("c1")
    (repo_dir / "c.txt").write_text("c")
    c2 = open_repository(repo_dir).commit("c2", ["c.txt"])
    capsys.readouterr()

    # diff a..b syntax
    assert run_cli(["--repo", str(repo_dir), "--json", "diff", f"{c1}..{c2}"]) == 0
    diff_rows = json.loads(capsys.readouterr().out)
    assert [(r["path"], r["change"]) for r in diff_rows] == [("c.txt", "added")]

    # log -n limit
    assert run_cli(["--repo", str(repo_dir), "--json", "log", "-n", "1"]) == 0
    log_rows = json.loads(capsys.readouterr().out)
    assert len(log_rows) == 1 and log_rows[0]["id"] == str(c2)

    # status hint + commit --sync-deletes
    (repo_dir / "b.txt").unlink()
    assert run_cli(["--repo", str(repo_dir), "status"]) == 0
    status_out = capsys.readouterr().out
    assert "--sync-deletes" in status_out
    assert (
        run_cli(["--repo", str(repo_dir), "commit", "-m", "drop b", "--sync-deletes"])
        == 0
    )
    capsys.readouterr()
    assert "b.txt" not in open_repository(repo_dir).resolve_entries("main")

    # export outside repo
    export_dir = tmp_path / "exported"
    assert run_cli(["--repo", str(repo_dir), "export", str(export_dir)]) == 0
    capsys.readouterr()
    assert (export_dir / "a.txt").read_text() == "a"
    assert not (export_dir / ".reflake").exists()

    # remote CLI must not pollute CWD with .reflake/
    cwd_dir = tmp_path / "clean_cwd"
    cwd_dir.mkdir()
    monkeypatch.chdir(cwd_dir)
    remote_uri = "s3://demo-bucket/repos/clean-cwd"
    assert (
        run_cli(["init", "--repo", remote_uri, "--endpoint", "http://127.0.0.1:9000"])
        == 0
    )
    assert (
        run_cli(
            ["branches", "--repo", remote_uri, "--endpoint", "http://127.0.0.1:9000"]
        )
        == 0
    )
    assert (
        run_cli(
            [
                "config",
                "set",
                "gc_grace_seconds",
                "120",
                "--repo",
                remote_uri,
                "--endpoint",
                "http://127.0.0.1:9000",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert not (cwd_dir / ".reflake").exists()


def test_commit_provenance_author_and_metadata(
    tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("same")
    repo = create_repository(tmp_path)
    cid = repo.commit(
        "with provenance",
        author="alice",
        metadata={"run_id": "r-42", "env": "prod"},
    )
    loaded = open_repository(tmp_path).read_commit(cid)
    assert loaded.author == "alice"
    assert loaded.metadata == {"env": "prod", "run_id": "r-42"}

    # Tampering author/metadata breaks content-hash verification.
    commit_path = repo.store.object_path("commit", cid)  # type: ignore[attr-defined]
    raw = json.loads(commit_path.read_text("utf-8"))
    raw["author"] = "mallory"
    commit_path.write_text(json.dumps(raw), "utf-8")
    with pytest.raises(IntegrityError, match="hash mismatch"):
        open_repository(tmp_path).read_commit(cid)

    # CLI --author / REFLAKE_AUTHOR and --meta
    repo2_dir = tmp_path / "cli-prov"
    repo2_dir.mkdir()
    (repo2_dir / "x.txt").write_text("x")
    monkeypatch.setenv("REFLAKE_AUTHOR", "env-bot")
    assert run_cli(["--repo", str(repo2_dir), "init"]) == 0
    assert (
        run_cli(
            [
                "--repo",
                str(repo2_dir),
                "commit",
                "-m",
                "prov",
                "--meta",
                "job=nightly",
            ]
        )
        == 0
    )
    capsys.readouterr()
    c_cli = next(open_repository(repo2_dir).log("main"))
    assert c_cli.author == "env-bot"
    assert c_cli.metadata == {"job": "nightly"}


def test_probe_cas_passes_and_fails_closed(
    tmp_path: Path, memory_remote, monkeypatch: pytest.MonkeyPatch
) -> None:
    memory_remote()
    uri = "s3://demo-bucket/repos/cas-probe"
    assert run_cli(["--repo", uri, "init", "--verify-cas"]) == 0
    assert run_cli(["--repo", uri, "fsck", "--check-cas"]) == 0

    # Simulate an object store that silently ignores conditional writes.
    real_put = obstore.put

    def broken_put(store: Any, path: str, data: Any, **kwargs: Any) -> Any:
        kwargs.pop("mode", None)
        return real_put(store, path, data)

    monkeypatch.setattr(obstore, "put", broken_put)
    repo = open_repository(uri, worktree=tmp_path)
    with pytest.raises(StorageError, match="CAS is unsafe"):
        repo.check_cas()
