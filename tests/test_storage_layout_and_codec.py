"""Tests for unified entry codec, object key layout, and TreeWriter splicing."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from reflake.cli import run_cli
from reflake.core import create_repository
from reflake.core.config import object_relative_key
from reflake.core.models import Entry, decode_leaf, leaf_kind_for
from reflake.core.tree import TreeWriter, parse_tree_object

DIGEST = "a" * 64


def test_leaf_codec_round_trips_both_shapes() -> None:
    cases = [
        Entry(kind="b", path="f.txt", hash=DIGEST, size=1),
        Entry(
            kind="m",
            path="f.txt",
            hash=DIGEST,
            size=1,
            source_uri="s3://bucket/key",
            source_etag="etag-1",
        ),
    ]
    for record in cases:
        line = record.serialize()
        assert decode_leaf(line) == record


def test_subtree_lines_reject_leaf_fields() -> None:
    with pytest.raises(ValueError, match="Subtree entries only carry"):
        Entry(path="d", kind="t", hash=DIGEST, size=5)
    with pytest.raises(ValueError, match="Blob-backed entries cannot carry source"):
        Entry(
            path="f.txt",
            kind="b",
            hash=DIGEST,
            size=1,
            source_uri="file:///f.txt",
        )


def test_leaf_kind_derivation_is_single_sourced() -> None:
    assert leaf_kind_for("content") == "b"
    assert leaf_kind_for("pointer") == "m"


def test_tree_object_round_trip_with_mixed_entries() -> None:
    entries = [
        Entry(path="a.bin", kind="b", hash=DIGEST, size=1),
        Entry(path="sub", kind="t", hash=DIGEST),
        Entry(
            path="z.meta",
            kind="m",
            hash=DIGEST,
            size=1,
            source_uri="s3://bucket/z",
        ),
    ]
    payload = ("\n".join(entry.serialize() for entry in entries) + "\n").encode("utf-8")
    assert parse_tree_object(payload) == entries


def test_object_relative_key_matches_physical_layout() -> None:
    digest = "ab" + "c" * 62
    assert object_relative_key("blob", digest) == f"blobs/ab/{'c' * 62}"
    assert object_relative_key("commit", "f" * 64) == f"commits/{'f' * 64}.json"
    assert object_relative_key("tree", "e" * 64) == f"trees/{'e' * 64}"
    assert object_relative_key("ref", "main") == "refs/heads/main"


def test_empty_object_id_yields_directory_prefix() -> None:
    assert object_relative_key("blob", "") == "blobs/"
    assert object_relative_key("commit", "") == "commits/"
    assert object_relative_key("tree", "") == "trees/"
    assert object_relative_key("ref", "") == "refs/heads/"


def test_local_store_paths_derive_from_key_space(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "x.txt").write_text("base")
    commit_id = repo.commit("base")

    assert repo.store.blob_path("0" * 64) == tmp_path / ".reflake/blobs/00" / ("0" * 62)  # type: ignore[attr-defined]
    assert repo.store.object_path("commit", commit_id) == (  # type: ignore[attr-defined]
        tmp_path / ".reflake" / f"commits/{commit_id}.json"
    )
    tree_hash = repo.read_commit(commit_id).tree
    assert repo.store.object_path("tree", tree_hash) == (  # type: ignore[attr-defined]
        tmp_path / ".reflake" / "trees" / tree_hash
    )


def test_splice_tree_replaces_entry_in_place(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    (tmp_path / "b.txt").write_text("old")
    repo.commit("base")
    head = repo.head_commit()
    assert head is not None
    head_tree = repo.read_commit(head).tree

    writer = TreeWriter(store=repo.store, refs=repo.refs)
    replacement = Entry(path="b.txt", kind="b", hash="1" * 64, size=3)
    new_tree = writer.splice_tree(
        parent_tree=head_tree,
        additions=[replacement],
        removed_prefixes=set(),
    )
    entries = {entry.path: entry for entry in repo.store.iter_all_entries(new_tree)}
    assert set(entries) == {"b.txt"}
    assert entries["b.txt"].hash == "1" * 64


def test_cli_commit_and_branches_json(tmp_path: Path, capsys) -> None:
    (tmp_path / "z.txt").write_text("z")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "base"]) == 0
    capsys.readouterr()

    (tmp_path / "a.txt").write_text("a")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "a", "a.txt"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "--json", "branches"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert [item["branch"] for item in payload["branches"]] == ["main"]
