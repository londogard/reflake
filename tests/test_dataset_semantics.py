"""Core dataset semantics: canonical entries, worktree safety, shared format,
O(1)-bucket lookups, and metadata-only sync."""

from __future__ import annotations

from pathlib import Path

import pytest

from reflake import init_repository, open_repository
from reflake.core.config import ReflakeConfig, RepoFormat
from reflake.core.models import Entry, decode_leaf
from reflake.core.tree import MAX_TREE_ENTRIES
from reflake.core.utils import pointer_identity


def _seed(tmp_path: Path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "keep.txt").write_text("keep")
    (tmp_path / "data" / "drop.txt").write_text("drop")
    (tmp_path / "data" / "other.txt").write_text("other")
    init_repository(tmp_path)
    repo = open_repository(tmp_path)
    repo.commit("base")
    return repo


# ── Canonical entries ─────────────────────────────────────────────────────


def test_entries_carry_no_filesystem_metadata() -> None:
    """A leaf line is content identity + optional source identity, nothing else."""
    line = Entry(kind="b", path="f.bin", hash="a" * 64, size=3).serialize()
    assert line == '["b","f.bin","' + "a" * 64 + '",3]'
    assert tuple(decode_leaf(line).__dict__.keys()) == (
        "path",
        "kind",
        "hash",
        "size",
        "source_uri",
        "source_etag",
    )


def test_identical_content_commits_to_identical_trees(tmp_path: Path) -> None:
    trees: list[str] = []
    for name in ("a", "b"):
        root = tmp_path / name
        root.mkdir()
        (root / "f.txt").write_text("same bytes")
        init_repository(root)
        repo = open_repository(root)
        commit_id = repo.commit("seed")
        trees.append(str(commit_id.stats.tree))
    assert trees[0] == trees[1]


def test_pointer_identity_tracks_the_source_version() -> None:
    first = pointer_identity(size=10, marker="etag:1")
    assert first == pointer_identity(size=10, marker="etag:1")
    assert first != pointer_identity(size=10, marker="etag:2")
    assert first != pointer_identity(size=11, marker="etag:1")


# ── Merge ────────────────────────────────────────────────────────────────


def test_merge_resolves_identical_deletions(tmp_path: Path) -> None:
    """Both sides deleting the same file is not a conflict."""
    repo = _seed(tmp_path)
    repo.branch("side")

    (tmp_path / "data" / "keep.txt").write_text("keep-main")
    with repo.transaction("main: delete drop, edit keep") as tx:
        tx.rm(["data/drop.txt"])
        tx.add(["data/keep.txt"])

    repo.checkout("side")
    (tmp_path / "data" / "other.txt").write_text("other-side")
    with repo.transaction("side: delete drop, edit other") as tx:
        tx.rm(["data/drop.txt"])
        tx.add(["data/other.txt"])

    repo.checkout("main")
    result = repo.merge("side", "main")
    assert result.updated
    paths = sorted(repo.resolve_entries("main"))
    assert paths == ["data/keep.txt", "data/other.txt"]


# ── Worktree safety ──────────────────────────────────────────────────────


def test_rm_is_metadata_only_by_default_and_worktree_opt_in(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    repo.rm(["data/drop.txt"])
    assert (tmp_path / "data" / "drop.txt").exists()
    assert "data/drop.txt" not in repo.resolve_entries("main")

    repo.rm(["data/other.txt"], worktree=True)
    assert not (tmp_path / "data" / "other.txt").exists()
    assert "data/other.txt" not in repo.resolve_entries("main")


def test_mv_renames_in_commit_and_optionally_worktree(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    repo.mv("data/keep.txt", "data/kept.txt", worktree=True)
    assert not (tmp_path / "data" / "keep.txt").exists()
    assert (tmp_path / "data" / "kept.txt").read_text() == "keep"
    assert sorted(repo.resolve_entries("main")) == [
        "data/drop.txt",
        "data/kept.txt",
        "data/other.txt",
    ]


def test_rm_of_a_missing_path_is_an_error(tmp_path: Path) -> None:
    from reflake import NotFoundError

    repo = _seed(tmp_path)
    with pytest.raises(NotFoundError):
        repo.rm(["data/nope.txt"])


def test_restored_files_are_immediately_clean(tmp_path: Path) -> None:
    repo = _seed(tmp_path)
    (tmp_path / "data" / "keep.txt").unlink()

    assert repo.restore_files("main") == ["data/keep.txt"]
    status = repo.status()
    assert status.clean


# ── Shared repository format ─────────────────────────────────────────────


def test_shared_format_is_written_on_init(tmp_path: Path) -> None:
    init_repository(tmp_path, default_branch="develop")
    payload = (tmp_path / ".reflake" / "repo.json").read_bytes()
    assert RepoFormat.parse(payload).default_branch == "develop"


def test_shared_format_lives_in_repo_json(tmp_path: Path) -> None:
    init_repository(tmp_path, identity="pointer")
    ReflakeConfig(gc_grace_seconds=60).save(tmp_path)
    repo = open_repository(tmp_path)
    assert repo.identity_mode == "pointer"


def test_default_branch_from_init_is_the_branch_that_gets_commits(
    tmp_path: Path,
) -> None:
    (tmp_path / "a.txt").write_text("a")
    init_repository(tmp_path, default_branch="develop")
    repo = open_repository(tmp_path)
    assert repo.current_branch() == "develop"
    repo.commit("first")
    assert [branch["branch"] for branch in repo.branches()] == ["develop"]


# ── Hash-bucketed wide directories ───────────────────────────────────────


def test_node_size_is_small_enough_for_cheap_lookups() -> None:
    assert MAX_TREE_ENTRIES <= 4096


def test_prefix_listing_reads_only_one_hash_bucket(tmp_path: Path) -> None:
    """A lookup or prefix query touches at most 1 bucket in a wide directory."""
    flat = tmp_path / "flat"
    flat.mkdir()
    count = MAX_TREE_ENTRIES + 50
    for index in range(count):
        (flat / f"f{index:06d}.txt").write_text("x")
    init_repository(tmp_path)
    repo = open_repository(tmp_path)
    commit = repo.commit("wide")
    tree = str(commit.stats.tree)

    reads: list[str] = []
    real = repo.store.read_tree_bytes

    def counting(tree_hash: str) -> bytes | None:
        reads.append(tree_hash)
        return real(tree_hash)

    repo.store.tree_cache._entries.clear()
    repo.store._walker._read_tree = counting  # type: ignore[attr-defined]

    target = f"flat/f{(count - 1):06d}.txt"
    found = repo.store.lookup_entry(tree, target)
    assert found is not None and found.path == target
    # root + flat dir + 1 hash bucket = 3 node reads!
    assert len(reads) == 3, f"lookup touched {len(reads)} nodes"

    reads.clear()
    repo.store.tree_cache._entries.clear()
    matches = list(repo.store.iter_entries_for_prefix(tree, target))
    assert [entry.path for entry in matches] == [target]
    assert len(reads) == 3, f"prefix listing touched {len(reads)} nodes"


# ── Sync ergonomics ──────────────────────────────────────────────────────


def test_clone_is_metadata_only_by_default(
    tmp_path: Path, capsys, monkeypatch, memory_remote
) -> None:
    """`clone` downloads commits/trees only unless `--with-data` is passed."""
    from reflake.cli import run_cli

    hub = memory_remote()
    source = tmp_path / "source"
    source.mkdir()
    (source / "data.txt").write_text("payload")
    remote = "s3://demo-bucket/datasets/demo"
    monkeypatch.chdir(source)
    assert run_cli(["--repo", remote, "init"]) == 0
    assert run_cli(["--repo", remote, "commit", "-m", "seed"]) == 0
    capsys.readouterr()

    target = tmp_path / "clone"
    assert run_cli(["clone", remote, str(target)]) == 0
    capsys.readouterr()

    # Remote holds blobs; local clone has metadata only.
    assert any("/blobs/" in key for key in hub.keys())
    local_repo = open_repository(target)
    assert list(local_repo.store.iter_object_ids("blob")) == []
    assert "data.txt" in local_repo.resolve_entries("main")

    # --with-data downloads blobs so cat works offline.
    full = tmp_path / "full-clone"
    assert run_cli(["clone", remote, str(full), "--with-data"]) == 0
    capsys.readouterr()
    assert open_repository(full).cat("main", "data.txt") == b"payload"


def test_pull_metadata_only_skips_blobs(
    tmp_path: Path, capsys, monkeypatch, memory_remote
) -> None:
    from reflake.cli import run_cli

    hub = memory_remote()
    source = tmp_path / "source"
    source.mkdir()
    (source / "data.txt").write_text("payload")
    remote = "s3://demo-bucket/datasets/demo2"
    monkeypatch.chdir(source)
    assert run_cli(["--repo", remote, "init"]) == 0
    assert run_cli(["--repo", remote, "commit", "-m", "seed"]) == 0
    capsys.readouterr()

    target = tmp_path / "target"
    target.mkdir()
    monkeypatch.chdir(target)
    assert run_cli(["--repo", str(target), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(target), "pull", remote, "--metadata-only"]) == 0
    output = capsys.readouterr().out
    assert "0 blobs" in output
    assert list(open_repository(target).store.iter_object_ids("blob")) == []
    assert hub.keys()
