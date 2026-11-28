"""End-to-end CLI tests covering local, remote (obstore MemoryStore), and VFS flows."""

from __future__ import annotations

import json
from pathlib import Path

from conftest import head_commit

from reflake import ReflakeFileSystem
from reflake.cli import run_cli
from reflake.core import open_repository


def test_cli_global_repo_flag_works_before_and_after_subcommand(
    tmp_path: Path, memory_remote, capsys, monkeypatch
) -> None:
    memory_remote()
    repo_uri = "s3://demo-bucket/repos/flag-order"
    (tmp_path / "a.txt").write_text("alpha")
    monkeypatch.chdir(tmp_path)

    assert run_cli(["init", "--repo", repo_uri]) == 0
    capsys.readouterr()
    assert run_cli(["commit", "-m", "first", "--repo", repo_uri]) == 0
    capsys.readouterr()
    assert run_cli(["list", "--json", "--repo", repo_uri]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [r["path"] for r in rows] == ["a.txt"]


def test_cli_commit_branch_diff_and_squash(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_text("v1")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "first"]) == 0
    c1 = head_commit(capsys, tmp_path)

    assert run_cli(["--repo", str(tmp_path), "branch", "feature"]) == 0
    assert "Created branch feature" in capsys.readouterr().out
    assert run_cli(["--repo", str(tmp_path), "checkout", "feature"]) == 0
    capsys.readouterr()

    (tmp_path / "b.txt").write_text("v2")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "second", "b.txt"]) == 0
    capsys.readouterr()
    (tmp_path / "c.txt").write_text("v3")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "third", "c.txt"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "--json", "diff", "main", "feature"]) == 0
    diff_rows = json.loads(capsys.readouterr().out)
    assert [(r["path"], r["change"]) for r in diff_rows] == [
        ("b.txt", "added"),
        ("c.txt", "added"),
    ]

    # O(1) squash collapses feature's two commits into one onto c1.
    assert (
        run_cli(["--repo", str(tmp_path), "--json", "squash", c1, "-m", "squashed"])
        == 0
    )
    sq = json.loads(capsys.readouterr().out)
    assert sq["base_commit_id"] == c1
    assert run_cli(["--repo", str(tmp_path), "--json", "log", "feature"]) == 0
    log_rows = json.loads(capsys.readouterr().out)
    assert [r["message"] for r in log_rows] == ["squashed", "first"]


def test_cli_cat_reads_file_bytes_and_reports_missing(tmp_path: Path, capsys) -> None:
    (tmp_path / "hello.txt").write_text("hello world")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "seed"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "cat", "hello.txt"]) == 0
    assert capsys.readouterr().out == "hello world"

    assert run_cli(["--repo", str(tmp_path), "cat", "missing.txt"]) == 3
    assert "not found" in capsys.readouterr().err.lower()


def test_cli_remote_rm_and_mv_without_local_repo(
    tmp_path: Path, memory_remote, capsys, monkeypatch
) -> None:
    memory_remote({"raw/a.txt": b"alpha", "raw/b.txt": b"beta"})
    repo_uri = "s3://demo-bucket/repos/virtual"
    monkeypatch.chdir(tmp_path)

    assert run_cli(["--repo", repo_uri, "init"]) == 0
    assert (
        run_cli(
            [
                "--repo",
                repo_uri,
                "commit",
                "-m",
                "import raw",
                "--identity",
                "pointer",
                "--as",
                "data",
                "s3://demo-bucket/raw",
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert run_cli(["--repo", repo_uri, "mv", "data", "curated"]) == 0
    assert run_cli(["--repo", repo_uri, "rm", "curated/b.txt"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", repo_uri, "--json", "list"]) == 0
    entries = json.loads(capsys.readouterr().out)
    assert [e["path"] for e in entries] == ["curated/a.txt"]
    assert entries[0]["identity"] == "pointer"


def test_cli_commit_missing_source_returns_exit_3(tmp_path: Path, capsys) -> None:
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert (
        run_cli(["--repo", str(tmp_path), "commit", "-m", "missing", "nope.txt"]) == 3
    )
    assert capsys.readouterr().err


def test_cli_verify_and_promote_pointer_entries(tmp_path: Path, capsys) -> None:
    (tmp_path / "doc.txt").write_text("content")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    assert (
        run_cli(
            [
                "--repo",
                str(tmp_path),
                "commit",
                "-m",
                "pointer",
                "--identity",
                "pointer",
                "doc.txt",
            ]
        )
        == 0
    )
    capsys.readouterr()

    # Pointer present -> verify exits 1 (unpromoted candidate).
    assert run_cli(["--repo", str(tmp_path), "--json", "identity", "verify"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["candidate_entries"] == 1

    # Promote converts pointer -> content blob.
    assert run_cli(["--repo", str(tmp_path), "--json", "identity", "promote"]) == 0
    promoted = json.loads(capsys.readouterr().out)
    assert promoted["verified_entries"] == 1
    assert promoted["created_commit"] is True

    # Now verify passes with exit 0.
    assert run_cli(["--repo", str(tmp_path), "--json", "identity", "verify"]) == 0
    clean = json.loads(capsys.readouterr().out)
    assert clean["candidate_entries"] == 0


def test_cli_external_file_and_dir_with_as_destination(tmp_path: Path, capsys) -> None:
    repo_dir = tmp_path / "repo"
    ext_dir = tmp_path / "ext"
    (ext_dir / "nested").mkdir(parents=True)
    (ext_dir / "single.txt").write_text("one")
    (ext_dir / "nested" / "deep.txt").write_text("two")

    assert run_cli(["--repo", str(repo_dir), "init"]) == 0
    assert (
        run_cli(
            [
                "--repo",
                str(repo_dir),
                "commit",
                "-m",
                "single",
                "--as",
                "mounted/one.txt",
                str(ext_dir / "single.txt"),
            ]
        )
        == 0
    )
    assert (
        run_cli(
            [
                "--repo",
                str(repo_dir),
                "commit",
                "-m",
                "dir",
                "--as",
                "bundle",
                str(ext_dir / "nested"),
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert run_cli(["--repo", str(repo_dir), "--json", "list"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert sorted(r["path"] for r in rows) == ["bundle/deep.txt", "mounted/one.txt"]


def test_cli_merge_fast_forward_and_three_way(tmp_path: Path, capsys) -> None:
    (tmp_path / "base.txt").write_text("base")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "base"]) == 0
    assert run_cli(["--repo", str(tmp_path), "branch", "feature"]) == 0
    assert run_cli(["--repo", str(tmp_path), "checkout", "feature"]) == 0

    (tmp_path / "feat.txt").write_text("feat")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "feat", "feat.txt"]) == 0
    feat_head = head_commit(capsys, tmp_path)

    # Fast-forward merge into main.
    assert run_cli(["--repo", str(tmp_path), "--json", "merge", "feature", "main"]) == 0
    ff = json.loads(capsys.readouterr().out)
    assert ff["updated"] is True and ff["commit_id"] == feat_head

    # Diverge and 3-way merge.
    assert run_cli(["--repo", str(tmp_path), "checkout", "main"]) == 0
    (tmp_path / "m.txt").write_text("m")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "m", "m.txt"]) == 0
    assert run_cli(["--repo", str(tmp_path), "checkout", "feature"]) == 0
    (tmp_path / "f2.txt").write_text("f2")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "f2", "f2.txt"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "--json", "merge", "feature", "main"]) == 0
    m3 = json.loads(capsys.readouterr().out)
    assert m3["updated"] is True
    assert sorted(open_repository(tmp_path).resolve_entries("main")) == [
        "base.txt",
        "f2.txt",
        "feat.txt",
        "m.txt",
    ]


def test_cli_status_clean_and_dirty_and_empty(tmp_path: Path, capsys) -> None:
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "--json", "status"]) == 0
    empty_st = json.loads(capsys.readouterr().out)
    assert empty_st["clean"] is True

    (tmp_path / "a.txt").write_text("a")
    assert run_cli(["--repo", str(tmp_path), "--json", "status"]) == 0
    dirty = json.loads(capsys.readouterr().out)
    assert dirty["added"] == ["a.txt"] and dirty["clean"] is False

    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "seed"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "status"]) == 0
    assert "clean" in capsys.readouterr().out

    (tmp_path / "a.txt").write_text("modified")
    (tmp_path / "new.txt").write_text("new")
    assert run_cli(["--repo", str(tmp_path), "status"]) == 0
    human = capsys.readouterr().out
    assert "+ new.txt" in human and "~ a.txt" in human


def test_cli_restore_all_specific_safe_and_force(tmp_path: Path, capsys) -> None:
    (tmp_path / "a.txt").write_text("alpha")
    (tmp_path / "b.txt").write_text("beta")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "seed"]) == 0
    capsys.readouterr()

    # Safe restore skips existing modified file.
    (tmp_path / "a.txt").write_text("local edit")
    (tmp_path / "b.txt").unlink()
    assert run_cli(["--repo", str(tmp_path), "restore"]) == 0
    assert "Restored 1 file(s)" in capsys.readouterr().out
    assert (tmp_path / "a.txt").read_text() == "local edit"
    assert (tmp_path / "b.txt").read_text() == "beta"

    # Force overwrites.
    assert run_cli(["--repo", str(tmp_path), "restore", "a.txt", "--force"]) == 0
    capsys.readouterr()
    assert (tmp_path / "a.txt").read_text() == "alpha"

    # Unknown ref exits 3.
    assert run_cli(["--repo", str(tmp_path), "restore", "--ref", "nope"]) == 3


def test_vfs_obstore_reader_streaming_and_seek(tmp_path: Path) -> None:
    payload = b"0123456789abcdefghijklmnopqrstuvwxyz" * 500
    (tmp_path / "blob.bin").write_bytes(payload)
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "bin"]) == 0

    fs = ReflakeFileSystem(dataset_roots={"ds": tmp_path})
    with fs.open("reflake://ds@main/blob.bin", "rb") as handle:
        assert type(handle).__name__ == "ObstoreReader"
        assert handle.seekable() and handle.readable()
        chunk1 = handle.read(16)
        assert chunk1 == payload[:16]
        handle.seek(100)
        assert handle.read(20) == payload[100:120]
        handle.seek(-10, 2)
        assert handle.read() == payload[-10:]
