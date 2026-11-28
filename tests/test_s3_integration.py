"""Live S3-compatible integration tests (opt-in via REFLAKE_MINISTACK_ENDPOINT)."""

from __future__ import annotations

import os
from pathlib import Path
from uuid import uuid4

import obstore
import pytest
from obstore.store import from_url

from reflake.cli import run_cli
from reflake.core import ConflictError, open_repository
from reflake.core.storage import split_remote_uri

pytestmark = pytest.mark.integration


def _endpoint() -> str | None:
    return os.getenv("REFLAKE_IT_ENDPOINT") or os.getenv("REFLAKE_MINISTACK_ENDPOINT")


def test_s3_integration_branch_commit_and_merge(
    tmp_path: Path, s3_repo_root: str
) -> None:
    wt_main = tmp_path / "main"
    wt_feat = tmp_path / "feat"
    wt_main.mkdir()
    wt_feat.mkdir()

    (wt_main / "shared.txt").write_text("base")
    repo_main = open_repository(
        s3_repo_root,
        worktree=wt_main,
        client_root=tmp_path / "c-main",
        endpoint_url=_endpoint(),
    )
    base = repo_main.commit("base")
    repo_main.branch("feature")

    (wt_feat / "feature.txt").write_text("feature")
    repo_feat = open_repository(
        s3_repo_root,
        worktree=wt_feat,
        client_root=tmp_path / "c-feat",
        endpoint_url=_endpoint(),
    )
    repo_feat.checkout("feature")
    feat = repo_feat.commit("feature commit", ["feature.txt"])

    res = repo_main.merge("feature", "main")
    assert res.updated is True and res.commit_id == feat
    changes = repo_main.diff(base, "main")
    assert [(c.path, c.change) for c in changes] == [("feature.txt", "added")]


def test_s3_integration_pointer_import_verify_promote_mv_rm(
    tmp_path: Path, s3_repo_root: str
) -> None:
    root_uri, _ = split_remote_uri(s3_repo_root)
    prefix = f"imports/{uuid4().hex}"
    ep = _endpoint()
    opts = {"endpoint": ep, "allow_http": ep.startswith("http://")} if ep else {}
    raw = from_url(root_uri, **opts)
    for rel, body in (
        ("root.txt", b"root"),
        ("images/cat.jpg", b"cat"),
        ("images/dog.jpg", b"dog"),
    ):
        obstore.put(raw, f"{prefix}/{rel}", body)

    repo = open_repository(
        s3_repo_root,
        worktree=tmp_path / "wt",
        client_root=tmp_path / "cs",
        endpoint_url=ep,
    )
    repo.commit(
        "pointer import",
        [f"{root_uri}/{prefix}"],
        identity_mode="pointer",
    )
    entries = repo.resolve_entries("main")
    assert sorted(entries) == ["images/cat.jpg", "images/dog.jpg", "root.txt"]
    assert all(e.blob_hash is None for e in entries.values())

    promoted = repo.promote("main", ["root.txt", "images/cat.jpg"])
    assert promoted.created_commit and promoted.verified_entries == 2

    repo.mv("images", "photos", "rename")
    repo.rm(["root.txt"], "drop root")
    final = repo.resolve_entries("main")
    assert sorted(final) == ["photos/cat.jpg", "photos/dog.jpg"]
    assert final["photos/cat.jpg"].blob_hash is not None
    assert final["photos/dog.jpg"].blob_hash is None


def test_s3_integration_cas_conflict(tmp_path: Path, s3_repo_root: str) -> None:
    wt_a = tmp_path / "a"
    wt_b = tmp_path / "b"
    wt_a.mkdir()
    wt_b.mkdir()
    (wt_a / "data.txt").write_text("alpha")

    repo_a = open_repository(
        s3_repo_root,
        worktree=wt_a,
        client_root=tmp_path / "ca",
        endpoint_url=_endpoint(),
    )
    c1 = repo_a.commit("base")

    repo_b = open_repository(
        s3_repo_root,
        worktree=wt_b,
        client_root=tmp_path / "cb",
        endpoint_url=_endpoint(),
    )
    (wt_b / "data.txt").write_text("gamma")
    c2 = repo_b.commit("winning update")
    assert c2 != c1

    with pytest.raises(ConflictError):
        repo_a.tree_writer.write_commit_object(
            branch="main",
            message="stale",
            parent_commit=c1,
            tree_hash=repo_a.read_commit(c1).tree,
            expected_commit_id=c1,
            operation="commit",
        )


def test_cloud_cas_probe_and_promisor_clone(tmp_path: Path, s3_repo_root: str) -> None:
    """Verify wire-level CAS enforcement (If-None-Match / If-Match) & promisor clone."""
    ep = _endpoint()
    wt = tmp_path / "wt"
    wt.mkdir()
    (wt / "dataset.txt").write_text("cloud-cas-verified")

    repo = open_repository(
        s3_repo_root,
        worktree=wt,
        client_root=tmp_path / "cs",
        endpoint_url=ep,
    )
    assert repo.check_cas() is True
    repo.commit("seed")
    assert repo.fsck(verify_blobs=True).ok

    clone_dir = tmp_path / "cloned"
    cli_args = ["clone", s3_repo_root, str(clone_dir)]
    if ep:
        cli_args.extend(["--endpoint", ep])
    assert run_cli(cli_args) == 0

    cloned = open_repository(clone_dir, endpoint_url=ep)
    assert list(cloned.store.iter_object_ids("blob")) == []
    assert cloned.cat("main", "dataset.txt") == b"cloud-cas-verified"
