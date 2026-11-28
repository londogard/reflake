"""Tree-level three-way merge over flat and fixed hash-bucketed tree nodes."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .models import KIND_SHARD, ConflictError, Entry, entry_to_leaf_line, subtree_line
from .tree import is_bucketed

if TYPE_CHECKING:
    from .tree import TreeWriter


def _equal(left: Entry | None, right: Entry | None) -> bool:
    if left is None or right is None:
        return left is None and right is None
    return (
        left.kind == right.kind and left.hash == right.hash and left.size == right.size
    )


class TreeMerger:
    """Metadata-only three-way merge over content-addressed tree nodes."""

    def __init__(self, writer: TreeWriter) -> None:
        self.writer = writer

    def merge_trees(
        self, base_tree: str | None, ours_tree: str, theirs_tree: str
    ) -> str:
        conflicts: list[str] = []
        merged = self._merge_directory(
            dir_path="",
            base_hash=base_tree,
            ours_hash=ours_tree,
            theirs_hash=theirs_tree,
            conflicts=conflicts,
        )
        if conflicts:
            ordered = sorted(conflicts)
            joined = ", ".join(ordered[:5])
            suffix = "" if len(ordered) <= 5 else f", … ({len(ordered)} total)"
            raise ConflictError(f"Merge conflict at: {joined}{suffix}", paths=ordered)
        return merged if merged is not None else self.writer._write_tree_bytes(b"")

    def _merge_directory(
        self,
        *,
        dir_path: str,
        base_hash: str | None,
        ours_hash: str | None,
        theirs_hash: str | None,
        conflicts: list[str],
        depth: int = 0,
    ) -> str | None:
        if ours_hash == theirs_hash:
            return ours_hash
        if ours_hash == base_hash:
            return theirs_hash
        if theirs_hash == base_hash:
            return ours_hash
        if ours_hash is None or theirs_hash is None:
            conflicts.append(dir_path)
            return ours_hash if ours_hash is not None else theirs_hash

        ours_raw = self.writer._walker.load_entries(ours_hash)
        theirs_raw = self.writer._walker.load_entries(theirs_hash)
        base_raw = (
            self.writer._walker.load_entries(base_hash)
            if base_hash is not None
            else None
        )
        if (
            ours_raw is not None
            and theirs_raw is not None
            and is_bucketed(ours_raw)
            and is_bucketed(theirs_raw)
            and (base_raw is None or is_bucketed(base_raw))
        ):
            return self._merge_bucketed(
                dir_path=dir_path,
                base_buckets={e.path: e.hash for e in (base_raw or [])},
                ours_buckets={e.path: e.hash for e in ours_raw},
                theirs_buckets={e.path: e.hash for e in theirs_raw},
                ours_hash=ours_hash,
                theirs_hash=theirs_hash,
                conflicts=conflicts,
                depth=depth,
            )

        return self._merge_flat(
            dir_path=dir_path,
            base_children=(
                {e.path: e for e in self.writer._walker.load_children(base_hash)}
                if base_hash is not None
                else {}
            ),
            ours_children={
                e.path: e for e in self.writer._walker.load_children(ours_hash)
            },
            theirs_children={
                e.path: e for e in self.writer._walker.load_children(theirs_hash)
            },
            skip_hashes={ours_hash, theirs_hash},
            depth=depth,
            conflicts=conflicts,
        )

    def _merge_bucketed(
        self,
        *,
        dir_path: str,
        base_buckets: dict[str, str],
        ours_buckets: dict[str, str],
        theirs_buckets: dict[str, str],
        ours_hash: str,
        theirs_hash: str,
        conflicts: list[str],
        depth: int = 0,
    ) -> str | None:
        def load_map(h: str | None) -> dict[str, Entry]:
            return (
                {e.path: e for e in self.writer._walker.load_children(h)} if h else {}
            )

        merged_buckets: list[tuple[str, str]] = []
        bucket_hashes: list[str] = []
        shrank = False
        for key in sorted(set(base_buckets) | set(ours_buckets) | set(theirs_buckets)):
            b_h, o_h, t_h = (
                base_buckets.get(key),
                ours_buckets.get(key),
                theirs_buckets.get(key),
            )
            if o_h == t_h:
                result = o_h
                if result is None and b_h is not None:
                    shrank = True
            elif o_h == b_h:
                result = t_h
                if result is None and b_h is not None:
                    shrank = True
            elif t_h == b_h:
                result = o_h
                if result is None and b_h is not None:
                    shrank = True
            elif o_h is not None and t_h is not None:
                o_raw = self.writer._walker.load_entries(o_h) or []
                t_raw = self.writer._walker.load_entries(t_h) or []
                b_raw = self.writer._walker.load_entries(b_h) if b_h else None
                if (
                    is_bucketed(o_raw)
                    or is_bucketed(t_raw)
                    or (b_raw is not None and is_bucketed(b_raw))
                ):
                    result = self._merge_directory(
                        dir_path=dir_path,
                        base_hash=b_h,
                        ours_hash=o_h,
                        theirs_hash=t_h,
                        conflicts=conflicts,
                        depth=depth + 1,
                    )
                    if result is None:
                        shrank = True
                else:
                    b_map = {e.path: e for e in (b_raw or [])}
                    o_map = {e.path: e for e in o_raw}
                    t_map = {e.path: e for e in t_raw}
                    result, merged_count = self._merge_flat_counted(
                        dir_path=dir_path,
                        base_children=b_map,
                        ours_children=o_map,
                        theirs_children=t_map,
                        skip_hashes={o_h, t_h},
                        depth=depth + 1,
                        conflicts=conflicts,
                    )
                    if merged_count < max(len(o_map), len(t_map)):
                        shrank = True
            else:
                ours_m = load_map(o_h)
                theirs_m = load_map(t_h)
                result, merged_count = self._merge_flat_counted(
                    dir_path=dir_path,
                    base_children=load_map(b_h),
                    ours_children=ours_m,
                    theirs_children=theirs_m,
                    skip_hashes={h for h in (o_h, t_h) if h},
                    depth=depth + 1,
                    conflicts=conflicts,
                )
                if merged_count < max(len(ours_m), len(theirs_m), 1):
                    shrank = True
            if result is not None:
                merged_buckets.append((key, subtree_line(KIND_SHARD, key, result)))
                bucket_hashes.append(result)

        if not merged_buckets:
            return None
        if len(ours_buckets) < len(base_buckets) or len(theirs_buckets) < len(
            base_buckets
        ):
            shrank = True
        if shrank:
            collapsed = self.writer._collapse_buckets_if_small(
                bucket_hashes, {}, skip_hashes={ours_hash, theirs_hash}
            )
            if collapsed is not None:
                return collapsed
        return self.writer._write_plain_node(
            merged_buckets, skip_hashes={ours_hash, theirs_hash}
        )

    def _merge_flat(
        self,
        *,
        dir_path: str,
        base_children: dict[str, Entry],
        ours_children: dict[str, Entry],
        theirs_children: dict[str, Entry],
        skip_hashes: set[str],
        depth: int,
        conflicts: list[str],
    ) -> str | None:
        tree_hash, _ = self._merge_flat_counted(
            dir_path=dir_path,
            base_children=base_children,
            ours_children=ours_children,
            theirs_children=theirs_children,
            skip_hashes=skip_hashes,
            depth=depth,
            conflicts=conflicts,
        )
        return tree_hash

    def _merge_flat_counted(
        self,
        *,
        dir_path: str,
        base_children: dict[str, Entry],
        ours_children: dict[str, Entry],
        theirs_children: dict[str, Entry],
        skip_hashes: set[str],
        depth: int,
        conflicts: list[str],
    ) -> tuple[str | None, int]:
        merged_children: list[tuple[str, str]] = []
        for name in sorted(
            set(base_children) | set(ours_children) | set(theirs_children)
        ):
            path = f"{dir_path}/{name}" if dir_path else name
            merged = self._merge_child(
                path=path,
                base=base_children.get(name),
                ours=ours_children.get(name),
                theirs=theirs_children.get(name),
                conflicts=conflicts,
            )
            if merged is None:
                continue
            line = (
                subtree_line(merged.kind, merged.path, merged.hash)
                if merged.is_subtree
                else entry_to_leaf_line(merged)
            )
            merged_children.append((name, line))

        if not merged_children:
            return None, 0
        return (
            self.writer._build_children(
                merged_children,
                already_sorted=True,
                skip_hashes=skip_hashes,
                depth=depth,
            ),
            len(merged_children),
        )

    def _merge_child(
        self,
        *,
        path: str,
        base: Entry | None,
        ours: Entry | None,
        theirs: Entry | None,
        conflicts: list[str],
    ) -> Entry | None:
        if ours is None and theirs is None:
            return None
        if _equal(ours, theirs):
            return ours
        if ours is None or theirs is None:
            present = ours if ours is not None else theirs
            assert present is not None
            if base is None or _equal(present, base):
                return present if base is None else None
            conflicts.append(path)
            return present
        if base is not None and _equal(ours, base):
            return theirs
        if base is not None and _equal(theirs, base):
            return ours
        if ours.is_subtree and theirs.is_subtree:
            merged_hash = self._merge_directory(
                dir_path=path,
                base_hash=base.hash if base is not None and base.is_subtree else None,
                ours_hash=ours.hash,
                theirs_hash=theirs.hash,
                conflicts=conflicts,
            )
            if merged_hash is None:
                return None
            return Entry(path=ours.path, kind=ours.kind, hash=merged_hash)
        conflicts.append(path)
        return ours
