"""Pointer drift detection (`identity verify --drift`) and obstore source access."""

from __future__ import annotations

from pathlib import Path

from reflake.cli import run_cli
from reflake.core import create_repository, open_repository


def test_verify_drift_detects_changed_local_source(tmp_path: Path, capsys) -> None:
    repo_root = tmp_path / "repo"
    repo_root.mkdir()
    source = tmp_path / "incoming.txt"
    source.write_text("v1")

    assert run_cli(["--repo", str(repo_root), "init"]) == 0
    capsys.readouterr()
    assert (
        run_cli(
            [
                "--repo",
                str(repo_root),
                "commit",
                "-m",
                "pointer",
                "--identity",
                "pointer",
                "--as",
                "imports/incoming.txt",
                str(source),
            ]
        )
        == 0
    )
    capsys.readouterr()

    repo = create_repository(str(repo_root))
    clean = repo.verify(drift_check=True)
    assert clean.drifted_paths == []
    assert clean.candidate_entries == 1

    source.write_text("v2-changed-size")
    drifted = repo.verify(drift_check=True)
    assert drifted.drifted_paths == ["imports/incoming.txt"]

    # Read-only audit reports drift and exits 1.
    exit_code = run_cli(["--repo", str(repo_root), "identity", "verify", "--drift"])
    captured = capsys.readouterr()
    assert exit_code == 1
    assert "drifted" in captured.err.lower()
    assert repo.head_commit() == drifted.commit_id


def test_remote_pointer_uses_etag_and_detects_drift(
    tmp_path: Path, memory_remote
) -> None:
    """Remote pointer imports record the object's ETag and detect mutations via HEAD."""
    hub = memory_remote({"source.txt": b"payload"})

    repo = open_repository(
        "s3://demo-bucket/repos/source-threading",
        worktree=tmp_path,
    )
    commit_id = repo.commit(
        "pointer import", ["s3://demo-bucket/source.txt"], identity_mode="pointer"
    )

    entry = repo.store.lookup_entry(repo.read_commit(commit_id).tree, "source.txt")
    assert entry is not None
    assert entry.identity_mode == "pointer"
    assert entry.source_etag, "pointer entries from object storage must record ETag"

    # Overwrite the source: metadata-only drift check catches it.
    hub.put("s3://demo-bucket/source.txt", b"a much longer payload")
    report = repo.verify(drift_check=True)
    assert report.drifted_paths == ["source.txt"]
