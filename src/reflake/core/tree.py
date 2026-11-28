"""Merkle tree format, LRU walker, 256-hash-bucket builder, splicer, and diff."""

from __future__ import annotations

import heapq
from bisect import bisect_left
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import msgspec
from blake3 import blake3

from .models import (
    KIND_SHARD,
    KIND_TREE,
    CommitObject,
    DiffEntry,
    Entry,
    entry_to_leaf_line,
    matches_logical_path,
    subtree_line,
)
from .utils import commit_content_id, map_bounded

if TYPE_CHECKING:
    from .merge import TreeMerger
    from .refs import RefManager
    from .storage import ObjectStore

MAX_TREE_ENTRIES = 2_048

_Child = tuple[str, str]
_Frame = tuple[str, list[_Child]]


# ── Fixed 256-hash-bucket format & validation ─────────────────────────────


def bucket_for_name(name: str, depth: int = 0) -> str:
    """Deterministic 2-hex-digit hash bucket (``00``..``ff``) at HAMT *depth*."""
    digest = blake3(name.encode("utf-8")).hexdigest()
    offset = (depth % 32) * 2
    return digest[offset : offset + 2]


def is_bucketed(entries: list[Entry]) -> bool:
    return bool(entries) and entries[0].kind == KIND_SHARD


def parse_tree_object(payload: bytes) -> list[Entry]:
    """Parse and validate a tree object (single-component, strictly sorted names)."""
    entries: list[Entry] = []
    previous_name: str | None = None
    kinds_seen: set[str] = set()
    for raw_line in payload.splitlines():
        if not raw_line:
            continue
        entry = Entry.parse(raw_line)
        if "/" in entry.path:
            raise ValueError(
                f"Tree entry name must be a single path component: {entry.path}"
            )
        if previous_name is not None and entry.path <= previous_name:
            raise ValueError(
                f"Tree entries must be strictly sorted by name: "
                f"'{entry.path}' after '{previous_name}'"
            )
        previous_name = entry.path
        kinds_seen.add(entry.kind)
        entries.append(entry)
    if KIND_SHARD in kinds_seen and len(kinds_seen) > 1:
        raise ValueError("Bucketed tree node cannot mix shard pointers with entries")
    return entries


def validate_tree_node(payload: bytes) -> None:
    if payload:
        parse_tree_object(payload)


# ── LRU cache & tree walker ───────────────────────────────────────────────


class TreeCache:
    """Entry-bounded LRU cache of parsed tree objects, keyed by content hash."""

    def __init__(self, max_entries: int = 250_000) -> None:
        self._entries: OrderedDict[str, list[Entry]] = OrderedDict()
        self._max_entries = max_entries
        self._count = 0

    def get(self, tree_hash: str) -> list[Entry] | None:
        entries = self._entries.get(tree_hash)
        if entries is not None:
            self._entries.move_to_end(tree_hash)
        return entries

    def put(self, tree_hash: str, entries: list[Entry]) -> None:
        if (previous := self._entries.get(tree_hash)) is not None:
            self._count -= len(previous)
        self._entries[tree_hash] = entries
        self._entries.move_to_end(tree_hash)
        self._count += len(entries)
        while self._count > self._max_entries and len(self._entries) > 1:
            _, evicted = self._entries.popitem(last=False)
            self._count -= len(evicted)


def _find_exact(entries: list[Entry], name: str) -> Entry | None:
    idx = bisect_left(entries, name, key=lambda entry: entry.path)
    if idx < len(entries) and entries[idx].path == name:
        return entries[idx]
    return None


class TreeWalker:
    """O(depth) lookups, prefix listings, and sorted full walks."""

    def __init__(
        self,
        read_tree: Callable[[str], bytes | None],
        cache: TreeCache | None = None,
    ) -> None:
        self._read_tree = read_tree
        self._cache = cache or TreeCache()

    def load_entries(self, tree_hash: str) -> list[Entry] | None:
        if (cached := self._cache.get(tree_hash)) is not None:
            return cached
        payload = self._read_tree(tree_hash)
        if payload is None:
            return None
        entries = parse_tree_object(payload)
        self._cache.put(tree_hash, entries)
        return entries

    def _load_or_raise(self, tree_hash: str) -> list[Entry]:
        entries = self.load_entries(tree_hash)
        if entries is None:
            raise ValueError(f"Unknown tree object: {tree_hash}")
        return entries

    def _load_many(self, tree_hashes: list[str]) -> list[list[Entry]]:
        if not tree_hashes:
            return []
        cached: dict[str, list[Entry]] = {}
        missing: list[str] = []
        seen_missing: set[str] = set()
        for th in tree_hashes:
            if (hit := self._cache.get(th)) is not None:
                cached[th] = hit
            elif th not in seen_missing:
                seen_missing.add(th)
                missing.append(th)
        if missing:
            payloads = (
                map_bounded(self._read_tree, missing)
                if len(missing) > 1
                else [self._read_tree(missing[0])]
            )
            for th, payload in zip(missing, payloads, strict=True):
                if payload is None:
                    raise ValueError(f"Unknown tree object: {th}")
                entries = parse_tree_object(payload)
                self._cache.put(th, entries)
                cached[th] = entries
        return [cached[th] for th in tree_hashes]

    def load_children(self, tree_hash: str) -> list[Entry]:
        entries = self._load_or_raise(tree_hash)
        if not is_bucketed(entries):
            return entries
        streams: list[list[Entry]] = []
        pending = [e.hash for e in entries if e.kind == KIND_SHARD]
        while pending:
            loaded_batch = self._load_many(pending)
            pending = []
            for node in loaded_batch:
                if is_bucketed(node):
                    pending.extend(e.hash for e in node if e.kind == KIND_SHARD)
                else:
                    streams.append(node)
        return list(heapq.merge(*streams, key=lambda entry: entry.path))

    def _find_child(self, tree_hash: str, name: str) -> Entry | None:
        entries = self._load_or_raise(tree_hash)
        depth = 0
        while is_bucketed(entries):
            bucket = _find_exact(entries, bucket_for_name(name, depth))
            if bucket is None:
                return None
            entries = self._load_or_raise(bucket.hash)
            depth += 1
        return _find_exact(entries, name)

    def _iter_subtree(self, tree_hash: str, prefix: str) -> Iterator[Entry]:
        entries = self._load_or_raise(tree_hash)
        ordered: Iterable[Entry] = (
            self.load_children(tree_hash) if is_bucketed(entries) else entries
        )
        for entry in ordered:
            full = f"{prefix}{entry.path}"
            if entry.kind == KIND_TREE:
                yield from self._iter_subtree(entry.hash, f"{full}/")
            else:
                yield replace(entry, path=full)

    def list_directory(
        self, tree_hash: str, logical_path: str = ""
    ) -> list[Entry] | None:
        """Return direct children of *logical_path* (or ``[leaf]`` for a file)."""
        normalized = logical_path.strip("/")
        if not normalized:
            return self.load_children(tree_hash)
        parts = normalized.split("/")
        current_hash = tree_hash
        for index, part in enumerate(parts):
            target = self._find_child(current_hash, part)
            if target is None:
                return None
            if index == len(parts) - 1:
                if target.kind == KIND_TREE:
                    return [
                        replace(child, path=f"{normalized}/{child.path}")
                        for child in self.load_children(target.hash)
                    ]
                return [replace(target, path=normalized)]
            if target.kind != KIND_TREE:
                return None
            current_hash = target.hash
        return None

    def iter_all_entries(self, tree_hash: str) -> Iterator[Entry]:
        yield from self._iter_subtree(tree_hash, "")

    def lookup_entry(self, tree_hash: str, logical_path: str) -> Entry | None:
        normalized = logical_path.strip("/")
        if not normalized:
            return None
        parts = normalized.split("/")
        current_hash = tree_hash
        for index, part in enumerate(parts):
            target = self._find_child(current_hash, part)
            if target is None:
                return None
            if index == len(parts) - 1:
                return replace(target, path=normalized) if target.is_leaf else None
            if target.kind != KIND_TREE:
                return None
            current_hash = target.hash
        return None

    def iter_entries_for_prefix(
        self, tree_hash: str, logical_prefix: str
    ) -> Iterator[Entry]:
        normalized = logical_prefix.strip("/")
        if not normalized:
            yield from self._iter_subtree(tree_hash, "")
            return
        parts = normalized.split("/")
        current_hash = tree_hash
        for index, part in enumerate(parts):
            target = self._find_child(current_hash, part)
            if target is None:
                return
            if index == len(parts) - 1:
                if target.kind == KIND_TREE:
                    yield from self._iter_subtree(target.hash, f"{normalized}/")
                else:
                    yield replace(target, path=normalized)
                return
            if target.kind != KIND_TREE:
                return
            current_hash = target.hash


# ── Splicing helpers ──────────────────────────────────────────────────────


def _path_is_removed(path: str, removed: set[str]) -> bool:
    if not removed:
        return False
    if path in removed:
        return True
    prefix = ""
    for part in path.split("/")[:-1]:
        prefix = f"{prefix}/{part}" if prefix else part
        if prefix in removed:
            return True
    return False


def _split_additions(
    dir_path: str, additions: list[Entry]
) -> tuple[dict[str, Entry], dict[str, list[Entry]]]:
    local_leaves: dict[str, Entry] = {}
    child_dirs: dict[str, list[Entry]] = {}
    prefix_len = len(dir_path) + 1 if dir_path else 0
    for entry in additions:
        rel = entry.path[prefix_len:] if prefix_len else entry.path
        if "/" not in rel:
            local_leaves[rel] = entry
        else:
            head, _ = rel.split("/", 1)
            child_dirs.setdefault(head, []).append(entry)
    return local_leaves, child_dirs


def _touched_direct_names(
    dir_path: str,
    *,
    local_leaves: dict[str, Entry],
    child_dirs: dict[str, list[Entry]],
    removed_prefixes: set[str],
) -> set[str]:
    names = set(local_leaves) | set(child_dirs)
    prefix_len = len(dir_path) + 1 if dir_path else 0
    dir_prefix = f"{dir_path}/" if dir_path else ""
    for prefix in removed_prefixes:
        if prefix_len:
            if not prefix.startswith(dir_prefix):
                continue
            rel = prefix[prefix_len:]
        else:
            rel = prefix
        if rel:
            names.add(rel.split("/", 1)[0])
    return names


# ── TreeWriter (builder, splicer, diff, reachability, commit writer) ──────


class TreeWriter:
    def __init__(self, *, store: ObjectStore, refs: RefManager) -> None:
        from .merge import TreeMerger

        self.store = store
        self.refs = refs
        self._walker = TreeWalker(
            read_tree=store.read_tree_bytes, cache=store.tree_cache
        )
        self.merger: TreeMerger = TreeMerger(self)

    @property
    def _max_tree_entries(self) -> int:
        return MAX_TREE_ENTRIES

    # ── Node writing & bottom-up build ─────────────────────────────────

    def _write_tree_bytes(
        self,
        payload: bytes,
        *,
        skip_hashes: frozenset[str] | set[str] = frozenset(),
    ) -> str:
        validate_tree_node(payload)
        tree_hash = blake3(payload).hexdigest()
        if tree_hash in skip_hashes:
            return tree_hash
        self.store.write_tree_bytes(tree_hash, payload, if_missing=True)
        return tree_hash

    def _write_plain_node(
        self,
        children: list[_Child],
        *,
        skip_hashes: frozenset[str] | set[str] = frozenset(),
    ) -> str:
        payload = b"\n".join(line.encode() for _, line in children) + b"\n"
        return self._write_tree_bytes(payload, skip_hashes=skip_hashes)

    def _build_children(
        self,
        children: list[_Child],
        *,
        already_sorted: bool = False,
        skip_hashes: frozenset[str] | set[str] = frozenset(),
        depth: int = 0,
    ) -> str:
        if len(children) <= self._max_tree_entries or depth >= 31:
            if not already_sorted and len(children) > 1:
                children = sorted(children, key=lambda item: item[0])
            return self._write_plain_node(children, skip_hashes=skip_hashes)

        buckets: dict[str, list[_Child]] = {}
        for name, line in children:
            buckets.setdefault(bucket_for_name(name, depth), []).append((name, line))
        bucket_children = [
            (
                key,
                subtree_line(
                    KIND_SHARD,
                    key,
                    self._build_children(
                        buckets[key],
                        skip_hashes=skip_hashes,
                        depth=depth + 1,
                    ),
                ),
            )
            for key in sorted(buckets)
        ]
        return self._write_plain_node(bucket_children, skip_hashes=skip_hashes)

    def build_from_entries(self, entries: Iterator[Entry]) -> str:
        """Build a Merkle tree in O(depth + max_dir_size) memory from sorted entries."""
        stack: list[_Frame] = [("", [])]
        for entry in entries:
            parts = entry.path.split("/")
            dir_parts, filename = parts[:-1], parts[-1]
            common = 0
            while common < len(dir_parts) and common + 1 < len(stack):
                if stack[common + 1][0] != dir_parts[common]:
                    break
                common += 1
            while len(stack) > common + 1:
                dir_name, children = stack.pop()
                sub_hash = self._build_children(children)
                stack[-1][1].append(
                    (dir_name, subtree_line(KIND_TREE, dir_name, sub_hash))
                )
            for dir_name in dir_parts[common:]:
                stack.append((dir_name, []))
            stack[-1][1].append((filename, entry_to_leaf_line(entry)))

        while len(stack) > 1:
            dir_name, children = stack.pop()
            sub_hash = self._build_children(children)
            stack[-1][1].append((dir_name, subtree_line(KIND_TREE, dir_name, sub_hash)))
        root_children = stack[0][1]
        return (
            self._build_children(root_children)
            if root_children
            else self._write_tree_bytes(b"")
        )

    # ── Recursive path splicing (flat + fixed hash buckets) ────────────

    def splice_tree(
        self,
        *,
        parent_tree: str | None,
        additions: list[Entry],
        removed_prefixes: set[str],
    ) -> str:
        if not parent_tree:
            if not additions:
                return self._write_tree_bytes(b"")
            deduped = {e.path: e for e in additions}
            return self.build_from_entries(
                iter(sorted(deduped.values(), key=lambda e: e.path))
            )
        result = self._splice_directory(
            dir_path="",
            tree_hash=parent_tree,
            additions=additions,
            removed_prefixes=set(removed_prefixes),
        )
        return result if result is not None else self._write_tree_bytes(b"")

    def _splice_directory(
        self,
        *,
        dir_path: str,
        tree_hash: str | None,
        additions: list[Entry],
        removed_prefixes: set[str],
    ) -> str | None:
        local_leaves, child_dirs = _split_additions(dir_path, additions)
        if conflicts := set(local_leaves) & set(child_dirs):
            raise ValueError(
                "Conflicting additions (a path and a path below it): "
                f"{', '.join(sorted(conflicts))}"
            )
        if tree_hash is None:
            entries: list[Entry] = []
        else:
            loaded = self._walker.load_entries(tree_hash)
            if loaded is None:
                raise ValueError(f"Unknown tree object: {tree_hash}")
            if is_bucketed(loaded):
                return self._splice_bucketed(
                    dir_path=dir_path,
                    tree_hash=tree_hash,
                    bucket_entries=loaded,
                    local_leaves=local_leaves,
                    child_dirs=child_dirs,
                    removed_prefixes=removed_prefixes,
                )
            entries = loaded

        kept, changed = self._splice_children(
            dir_path=dir_path,
            entries=entries,
            local_leaves=local_leaves,
            child_dirs=child_dirs,
            removed_prefixes=removed_prefixes,
        )
        if not kept:
            return None
        if not changed and tree_hash is not None:
            return tree_hash
        return self._build_children(kept)

    def _collapse_buckets_if_small(
        self,
        bucket_hashes: list[str],
        known_children: dict[str, list[_Child]],
        *,
        skip_hashes: frozenset[str] | set[str] = frozenset(),
    ) -> str | None:
        """Return a flat canonical node if total entries across buckets <= max."""
        limit = self._max_tree_entries
        if len(bucket_hashes) > limit:
            return None
        resolved: dict[str, list[_Child]] = dict(known_children)
        unresolved: list[str] = []
        min_total = 0
        for bh in bucket_hashes:
            if bh in resolved:
                min_total += len(resolved[bh])
            elif (
                cached := self._walker._cache.get(bh)
            ) is not None and not is_bucketed(cached):
                items = [(e.path, e.serialize()) for e in cached]
                resolved[bh] = items
                min_total += len(items)
            else:
                unresolved.append(bh)
                min_total += 1
        if min_total > limit:
            return None

        if unresolved:
            step = 32
            for start in range(0, len(unresolved), step):
                batch = unresolved[start : start + step]
                loaded_nodes = self._walker._load_many(batch)
                for bh, node in zip(batch, loaded_nodes, strict=True):
                    entries = (
                        self._walker.load_children(bh) if is_bucketed(node) else node
                    )
                    items = [(e.path, e.serialize()) for e in entries]
                    resolved[bh] = items
                    min_total += len(items) - 1
                if min_total > limit:
                    return None

        merged = sorted(
            (item for bh in bucket_hashes for item in resolved[bh]),
            key=lambda pair: pair[0],
        )
        if len(merged) > limit:
            return None
        return self._write_plain_node(merged, skip_hashes=skip_hashes)

    def _splice_bucketed(
        self,
        *,
        dir_path: str,
        tree_hash: str,
        bucket_entries: list[Entry],
        local_leaves: dict[str, Entry],
        child_dirs: dict[str, list[Entry]],
        removed_prefixes: set[str],
        depth: int = 0,
    ) -> str | None:
        existing = {e.path: e.hash for e in bucket_entries}
        leaves_by_b: dict[str, dict[str, Entry]] = {}
        dirs_by_b: dict[str, dict[str, list[Entry]]] = {}
        for name, entry in local_leaves.items():
            leaves_by_b.setdefault(bucket_for_name(name, depth), {})[name] = entry
        for name, sub_adds in child_dirs.items():
            dirs_by_b.setdefault(bucket_for_name(name, depth), {})[name] = sub_adds

        touched_names = _touched_direct_names(
            dir_path,
            local_leaves=local_leaves,
            child_dirs=child_dirs,
            removed_prefixes=removed_prefixes,
        )
        touched_buckets = {bucket_for_name(name, depth) for name in touched_names}

        kept_buckets: list[_Child] = []
        bucket_hashes: list[str] = []
        known_children: dict[str, list[_Child]] = {}
        changed = False
        shrank = False

        for key in sorted(set(existing) | touched_buckets):
            old_hash = existing.get(key)
            if key not in touched_buckets:
                assert old_hash is not None
                kept_buckets.append((key, subtree_line(KIND_SHARD, key, old_hash)))
                bucket_hashes.append(old_hash)
                continue

            bucket_content = self._walker.load_entries(old_hash) if old_hash else []
            if bucket_content is None:
                raise ValueError(f"Unknown tree object: {old_hash}")

            if old_hash is not None and is_bucketed(bucket_content):
                new_sub_hash = self._splice_bucketed(
                    dir_path=dir_path,
                    tree_hash=old_hash,
                    bucket_entries=bucket_content,
                    local_leaves=leaves_by_b.get(key, {}),
                    child_dirs=dirs_by_b.get(key, {}),
                    removed_prefixes=removed_prefixes,
                    depth=depth + 1,
                )
                if new_sub_hash is None:
                    changed = True
                    shrank = True
                    continue
                if new_sub_hash != old_hash:
                    changed = True
                    if removed_prefixes:
                        shrank = True
                kept_buckets.append((key, subtree_line(KIND_SHARD, key, new_sub_hash)))
                bucket_hashes.append(new_sub_hash)
                continue

            sub_kept, sub_changed = self._splice_children(
                dir_path=dir_path,
                entries=bucket_content,
                local_leaves=leaves_by_b.get(key, {}),
                child_dirs=dirs_by_b.get(key, {}),
                removed_prefixes=removed_prefixes,
            )
            if not sub_kept:
                if old_hash is not None:
                    changed = True
                    shrank = True
                continue
            if len(sub_kept) < len(bucket_content):
                shrank = True
            if not sub_changed and old_hash is not None:
                kept_buckets.append((key, subtree_line(KIND_SHARD, key, old_hash)))
                bucket_hashes.append(old_hash)
                known_children[old_hash] = sub_kept
                continue
            changed = True
            sub_kept.sort(key=lambda item: item[0])
            new_hash = self._build_children(
                sub_kept,
                already_sorted=True,
                skip_hashes={old_hash} if old_hash else frozenset(),
                depth=depth + 1,
            )
            kept_buckets.append((key, subtree_line(KIND_SHARD, key, new_hash)))
            bucket_hashes.append(new_hash)
            if len(sub_kept) <= self._max_tree_entries:
                known_children[new_hash] = sub_kept

        if not kept_buckets:
            return None
        if not changed:
            return tree_hash
        if shrank:
            collapsed = self._collapse_buckets_if_small(
                bucket_hashes, known_children, skip_hashes={tree_hash}
            )
            if collapsed is not None:
                return collapsed
        return self._write_plain_node(kept_buckets, skip_hashes={tree_hash})

    def _splice_children(
        self,
        *,
        dir_path: str,
        entries: list[Entry],
        local_leaves: dict[str, Entry],
        child_dirs: dict[str, list[Entry]],
        removed_prefixes: set[str],
    ) -> tuple[list[_Child], bool]:
        kept: list[_Child] = []
        changed = False
        handled_leaves: set[str] = set()
        handled_dirs: set[str] = set()

        for entry in entries:
            name = entry.path
            full = f"{dir_path}/{name}" if dir_path else name

            if name in local_leaves:
                new_line = entry_to_leaf_line(local_leaves[name])
                kept.append((name, new_line))
                handled_leaves.add(name)
                handled_dirs.add(name)
                if not entry.is_leaf or new_line != entry.serialize():
                    changed = True
                continue

            if entry.is_leaf:
                if name in child_dirs:
                    handled_dirs.add(name)
                    new_sub = self._splice_directory(
                        dir_path=full,
                        tree_hash=None,
                        additions=child_dirs[name],
                        removed_prefixes=removed_prefixes,
                    )
                    if new_sub is not None:
                        kept.append((name, subtree_line(KIND_TREE, name, new_sub)))
                    changed = True
                elif _path_is_removed(full, removed_prefixes):
                    changed = True
                else:
                    kept.append((name, entry.serialize()))
                continue

            is_removed = _path_is_removed(full, removed_prefixes)
            has_adds = name in child_dirs
            if is_removed and not has_adds:
                changed = True
                continue
            has_inner_rm = any(
                matches_logical_path(prefix, full) for prefix in removed_prefixes
            )
            if not is_removed and not has_inner_rm and not has_adds:
                kept.append((name, subtree_line(entry.kind, name, entry.hash)))
                continue

            handled_dirs.add(name)
            new_sub = self._splice_directory(
                dir_path=full,
                tree_hash=None if is_removed else entry.hash,
                additions=child_dirs.get(name, []),
                removed_prefixes=removed_prefixes,
            )
            if new_sub is None:
                changed = True
            else:
                if new_sub != entry.hash:
                    changed = True
                kept.append((name, subtree_line(KIND_TREE, name, new_sub)))

        for name, new_leaf in local_leaves.items():
            if name not in handled_leaves:
                kept.append((name, entry_to_leaf_line(new_leaf)))
                changed = True

        for child_name, sub_adds in child_dirs.items():
            if child_name not in handled_dirs:
                child_dir = f"{dir_path}/{child_name}" if dir_path else child_name
                new_sub = self._splice_directory(
                    dir_path=child_dir,
                    tree_hash=None,
                    additions=sub_adds,
                    removed_prefixes=removed_prefixes,
                )
                if new_sub is not None:
                    kept.append(
                        (child_name, subtree_line(KIND_TREE, child_name, new_sub))
                    )
                    changed = True

        return kept, changed

    # ── Inspection: reachability, diff, merge, and commit writing ──────

    def iter_tree_hashes(
        self, root_tree: str, _seen: set[str] | None = None
    ) -> Iterator[str]:
        seen = _seen if _seen is not None else set()
        stack = [root_tree]
        while stack:
            tree_hash = stack.pop()
            if tree_hash in seen:
                continue
            seen.add(tree_hash)
            yield tree_hash
            entries = self._walker.load_entries(tree_hash)
            if entries is None:
                continue
            for entry in reversed(entries):
                if entry.is_subtree:
                    stack.append(entry.hash)

    def collect_reachable_objects(
        self,
        root_trees: Iterable[str],
        *,
        exclude_trees: set[str] | None = None,
    ) -> tuple[set[str], set[str]]:
        trees: set[str] = set()
        seen: set[str] = set(exclude_trees) if exclude_trees else set()
        for root_tree in root_trees:
            for th in self.iter_tree_hashes(root_tree, _seen=seen):
                trees.add(th)
        blobs: set[str] = set()
        for tree_hash in trees:
            for entry in self._walker.load_entries(tree_hash) or ():
                if entry.blob_hash:
                    blobs.add(entry.blob_hash)
        return trees, blobs

    def diff_trees(self, from_tree: str, to_tree: str) -> list[DiffEntry]:
        changes: list[DiffEntry] = []
        self._diff(from_tree, to_tree, "", changes)
        return changes

    def _diff(
        self, from_tree: str, to_tree: str, prefix: str, changes: list[DiffEntry]
    ) -> None:
        if from_tree == to_tree:
            return
        from_raw = self._walker.load_entries(from_tree) or []
        to_raw = self._walker.load_entries(to_tree) or []
        if is_bucketed(from_raw) and is_bucketed(to_raw):
            # Hash buckets align deterministically: skip unchanged buckets in O(1).
            left_b = {e.path: e.hash for e in from_raw}
            right_b = {e.path: e.hash for e in to_raw}
            sub_changes: list[DiffEntry] = []
            for key in sorted(set(left_b) | set(right_b)):
                lh, rh = left_b.get(key), right_b.get(key)
                if lh == rh:
                    continue
                if lh and rh:
                    self._diff(lh, rh, prefix, sub_changes)
                else:
                    left_m = (
                        {e.path: e for e in self._walker.load_children(lh)}
                        if lh
                        else {}
                    )
                    right_m = (
                        {e.path: e for e in self._walker.load_children(rh)}
                        if rh
                        else {}
                    )
                    self._diff_maps(left_m, right_m, prefix, sub_changes)
            sub_changes.sort(key=lambda item: item.path)
            changes.extend(sub_changes)
            return

        left = {e.path: e for e in self._walker.load_children(from_tree)}
        right = {e.path: e for e in self._walker.load_children(to_tree)}
        self._diff_maps(left, right, prefix, changes)

    def _diff_maps(
        self,
        left: dict[str, Entry],
        right: dict[str, Entry],
        prefix: str,
        changes: list[DiffEntry],
    ) -> None:
        for name in sorted(set(left) | set(right)):
            path = f"{prefix}/{name}" if prefix else name
            b, a = left.get(name), right.get(name)
            if b is None:
                self._emit_change(changes, path, "added", before=None, after=a)
            elif a is None:
                self._emit_change(changes, path, "removed", before=b, after=None)
            elif b.is_subtree and a.is_subtree:
                if b.hash != a.hash:
                    self._diff(b.hash, a.hash, path, changes)
            elif b.is_subtree or a.is_subtree:
                self._emit_change(changes, path, "removed", before=b, after=None)
                self._emit_change(changes, path, "added", before=None, after=a)
            elif b.hash != a.hash or b.size != a.size:
                changes.append(
                    DiffEntry(path, "modified", b.hash, a.hash, b.size, a.size)
                )

    def _emit_change(
        self,
        changes: list[DiffEntry],
        path: str,
        change: str,
        *,
        before: Entry | None,
        after: Entry | None,
    ) -> None:
        if (before and before.is_subtree) or (after and after.is_subtree):
            pending: list[tuple[str, Entry | None, Entry | None]] = []
            if before and before.is_subtree:
                pending.extend(
                    (f"{path}/{leaf.path}", leaf, None)
                    for leaf in self._walker.iter_all_entries(before.hash)
                )
            if after and after.is_subtree:
                pending.extend(
                    (f"{path}/{leaf.path}", None, leaf)
                    for leaf in self._walker.iter_all_entries(after.hash)
                )
            for lp, bl, al in sorted(pending, key=lambda item: item[0]):
                self._emit_change(changes, lp, change, before=bl, after=al)
            return
        changes.append(
            DiffEntry(
                path=path,
                change=change,
                before_hash=before.hash if before else None,
                after_hash=after.hash if after else None,
                before_size=before.size if before else None,
                after_size=after.size if after else None,
            )
        )

    def merge_trees(
        self, base_tree: str | None, ours_tree: str, theirs_tree: str
    ) -> str:
        return self.merger.merge_trees(base_tree, ours_tree, theirs_tree)

    def write_commit_object(
        self,
        *,
        branch: str,
        message: str,
        parent_commit: str | None = None,
        parents: list[str] | None = None,
        tree_hash: str,
        expected_commit_id: str | None,
        operation: str,
        author: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> str:
        parent_list = (
            [str(parent_commit)]
            if parent_commit
            else []
            if parents is None
            else [str(p) for p in parents]
        )
        tree_hash = str(tree_hash)
        generation = (
            max(self.refs.generation_of(pid) for pid in parent_list) + 1
            if parent_list
            else 0
        )
        created_at = datetime.now(UTC).isoformat()
        clean_author = author.strip() if author and author.strip() else None
        clean_meta = (
            {str(k): str(v) for k, v in sorted(metadata.items())} if metadata else {}
        )
        commit_id = commit_content_id(
            message=message,
            tree=tree_hash,
            parents=parent_list,
            author=clean_author,
            metadata=clean_meta or None,
        )
        commit_obj = CommitObject(
            id=commit_id,
            message=message,
            tree=tree_hash,
            parents=tuple(parent_list),
            created_at=created_at,
            generation=generation,
            author=clean_author,
            metadata=clean_meta,
        )
        payload_dict: dict[str, Any] = {
            "id": commit_id,
            "message": message,
            "tree": tree_hash,
            "parents": parent_list,
            "created_at": created_at,
            "generation": generation,
        }
        if clean_author:
            payload_dict["author"] = clean_author
        if clean_meta:
            payload_dict["metadata"] = clean_meta
        stored = msgspec.json.encode(payload_dict, order="deterministic") + b"\n"
        self.store.write_commit_bytes(commit_id, stored, if_missing=True)
        self.refs.cache_commit(commit_obj)
        self.refs.update_branch_ref(
            branch=branch,
            commit_id=commit_id,
            expected_commit_id=expected_commit_id,
            operation=operation,
        )
        return commit_id
