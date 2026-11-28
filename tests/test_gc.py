"""GC reachability, merged lineages, grace window, and remote obstore pruning."""

from __future__ import annotations

import os
import time
from pathlib import Path

from reflake.core import create_repository, open_repository
from reflake.core.config import DEFAULT_GC_GRACE_SECONDS


def test_default_gc_grace_window_is_seven_days() -> None:
    assert DEFAULT_GC_GRACE_SECONDS == 7 * 86_400


def test_gc_dry_run_reports_young_orphans(tmp_path: Path) -> None:
    """A dry run reports what the grace window would hold back."""
    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()
    repo = create_repository(str(repo_dir))
    (repo_dir / "a.txt").write_text("a")
    repo.commit("first")

    orphan = "a" * 64
    orphan_path = repo.store.blob_path(orphan)  # type: ignore[attr-defined]
    orphan_path.parent.mkdir(parents=True, exist_ok=True)
    orphan_path.write_bytes(b"orphan")

    audit = repo.gc(dry_run=True)
    assert audit.orphan_blobs == 1
    assert audit.skipped_young == 1
    assert audit.pruned is False

    zero_grace = repo.gc(dry_run=True, grace_seconds=0)
    assert zero_grace.orphan_blobs == 1
    assert zero_grace.skipped_young == 0


def test_gc_prune_deletes_many_remote_orphans(memory_remote) -> None:
    """Remote streaming GC prunes thousands of orphan blobs cleanly via obstore."""
    repo_uri = "s3://demo-bucket/repos/gc-batch"
    objects = {
        f"repos/gc-batch/blobs/{index:064x}"[:23] + "/" + f"{index:064x}"[2:]: b"x"
        for index in range(1200)
    }
    memory_remote(objects)

    repo = open_repository(repo_uri)
    result = repo.gc(dry_run=False, grace_seconds=0)

    assert result.orphan_blobs == 1200
    assert result.pruned is True
    assert list(repo.store.iter_object_ids("blob")) == []


def _commit_file(repo_dir: Path, name: str, content: str, message: str) -> str:
    (repo_dir / name).write_text(content)
    repo = create_repository(str(repo_dir))
    return repo.commit(message, [name])


def test_gc_prune_keeps_merged_second_parent_blobs(tmp_path: Path) -> None:
    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()

    _commit_file(repo_dir, "base.txt", "base", "base commit")

    repo = create_repository(str(repo_dir))
    repo.branch("feature")
    repo.checkout("feature")
    _commit_file(repo_dir, "feature.txt", "feature-data", "feature commit")

    repo.checkout("main")
    _commit_file(repo_dir, "main.txt", "main-data", "main commit")

    result = repo.merge("feature", "main")
    assert result.updated is True
    merge_commit = repo.read_commit(result.commit_id)
    assert len(merge_commit.parents) == 2

    audit = repo.gc(dry_run=True)
    assert audit.orphan_blobs == 0, f"merged lineage reported as orphan: {audit}"
    assert audit.reachable_commits == 4

    pruned = repo.gc(dry_run=False, grace_seconds=0)
    assert pruned.pruned is False
    assert pruned.orphan_blobs == 0
    assert repo.cat("main", "feature.txt") == b"feature-data"


def test_gc_prune_skips_young_orphans(tmp_path: Path) -> None:
    """A freshly published orphan may belong to a writer mid-commit: never pruned."""
    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()
    (repo_dir / "a.txt").write_text("a")
    repo = create_repository(str(repo_dir))
    repo.commit("c1")

    young = repo.tree_writer._write_tree_bytes(  # noqa: SLF001
        ('["b","young","' + "a" * 64 + '",1]\n').encode()
    )
    old = repo.tree_writer._write_tree_bytes(  # noqa: SLF001
        ('["b","old","' + "b" * 64 + '",1]\n').encode()
    )
    old_path = repo.store.object_path("tree", old)  # type: ignore[attr-defined]
    past = time.time() - 3 * 86400
    os.utime(old_path, (past, past))

    result = repo.gc(dry_run=False, grace_seconds=86400)

    remaining = set(repo.store.iter_object_ids("tree"))
    assert old not in remaining
    assert young in remaining
    assert result.skipped_young == 1
