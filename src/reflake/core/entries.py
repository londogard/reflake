"""Entry materialization: single-pass remote downloads & simplified pointer mode."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile

from blake3 import blake3

from .config import StatCache
from .models import KIND_BLOB, KIND_META, Entry, NotFoundError
from .storage import (
    ObjectStore,
    SourceObjectMetadata,
    describe_source_uri,
    is_file_uri,
    is_remote_uri,
    iter_source_objects,
    local_path_from_uri,
    open_source_uri,
    split_remote_uri,
)
from .utils import (
    DEFAULT_CHUNK_SIZE,
    FileEntry,
    IgnoreRules,
    blake3_digest_file,
    blake3_digest_stream,
    map_bounded,
    normalize_remote_import_path,
    normalize_repository_path,
    pointer_identity,
    walk_files,
)


class EntryFactory:
    """Turn local files, directories, and remote URIs into ``Entry`` objects."""

    def __init__(
        self,
        *,
        root: Path,
        store: ObjectStore,
        endpoint_url: str | None = None,
    ) -> None:
        self.root = root
        self.store = store
        self.endpoint_url = endpoint_url

    def _endpoint(self) -> str | None:
        return self.endpoint_url or self.store.endpoint_url

    def source_marker(self, source_uri: str, *, etag: str | None = None) -> str:
        """Version marker for a pointer entry (ETag for remote, blake3 for local)."""
        if is_remote_uri(source_uri) and etag:
            return etag
        if is_file_uri(source_uri) or not is_remote_uri(source_uri):
            return f"blake3:{blake3_digest_file(local_path_from_uri(source_uri))}"
        with open_source_uri(source_uri, endpoint_url=self._endpoint()) as source:
            return f"blake3:{blake3_digest_stream(source)}"

    def store_blob_from_source_uri(self, source_uri: str) -> str:
        """Materialize a local or remote source as a blob in a single pass."""
        if is_file_uri(source_uri) or not is_remote_uri(source_uri):
            return self.store.materialize_blob_file(local_path_from_uri(source_uri))

        # Same-bucket fast path: hash-only pass + server-side obstore.copy.
        if self.store.shares_bucket(source_uri):
            with open_source_uri(source_uri, endpoint_url=self._endpoint()) as source:
                digest = blake3_digest_stream(source)
            if self.store.object_exists("blob", digest) or self.store.copy_blob_from(
                source_uri, digest
            ):
                return digest

        # Cross-bucket or remote->local: stream ONCE to a temp file while hashing.
        temp_path: Path | None = None
        try:
            hasher = blake3()
            with NamedTemporaryFile(mode="wb", delete=False) as temp:
                temp_path = Path(temp.name)
                with open_source_uri(
                    source_uri, endpoint_url=self._endpoint()
                ) as source:
                    while chunk := source.read(DEFAULT_CHUNK_SIZE):
                        hasher.update(chunk)
                        temp.write(chunk)
            digest = hasher.hexdigest()
            assert temp_path is not None
            self.store.write_blob_file(digest, temp_path, if_missing=True)
            return digest
        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)

    def materialize_worktree_delta(
        self,
        parent_tree: str,
        *,
        identity_mode: str = "content",
        sync_deletes: bool = False,
        progress: Callable[[int], None] | None = None,
        stat_cache: StatCache | None = None,
    ) -> tuple[list[Entry], list[str]]:
        """Stream-diff worktree vs *parent_tree*, materializing O(changed) files."""
        if identity_mode not in ("content", "pointer"):
            raise ValueError("identity_mode must be one of: content, pointer")
        expected_kind = KIND_BLOB if identity_mode == "content" else KIND_META
        rules = IgnoreRules.load(self.root)
        working = walk_files(self.root, ignore=rules)
        tree_entries = self.store.iter_all_entries(parent_tree)

        known_changed: list[tuple[FileEntry, str | None]] = []
        need_hash: list[tuple[FileEntry, Entry | None]] = []
        removed: list[str] = []
        scanned = 0

        wt = next(working, None)
        te = next(tree_entries, None)
        while wt is not None or te is not None:
            if te is None or (wt is not None and wt.relative_path < te.path):
                assert wt is not None
                scanned += 1
                cached = (
                    stat_cache.lookup(wt.relative_path, wt.size, wt.mtime_ns)
                    if stat_cache is not None
                    else None
                )
                if cached is not None:
                    known_changed.append((wt, cached))
                else:
                    need_hash.append((wt, None))
                wt = next(working, None)
                continue
            if wt is None or te.path < wt.relative_path:
                if sync_deletes and not rules.ignores_path(te.path):
                    removed.append(te.path)
                te = next(tree_entries, None)
                continue

            scanned += 1
            cached = (
                stat_cache.lookup(wt.relative_path, wt.size, wt.mtime_ns)
                if stat_cache is not None
                else None
            )
            if wt.size != te.size or te.kind != expected_kind:
                if cached is not None:
                    known_changed.append((wt, cached))
                else:
                    need_hash.append((wt, None))
            elif cached is not None:
                expected = (
                    cached
                    if identity_mode == "content"
                    else pointer_identity(size=wt.size, marker=f"blake3:{cached}")
                )
                if expected != te.hash:
                    known_changed.append((wt, cached))
            else:
                need_hash.append((wt, te))
            wt = next(working, None)
            te = next(tree_entries, None)

        if need_hash:
            digests = map_bounded(
                lambda pair: blake3_digest_file(pair[0].path), need_hash
            )
            for (fe, tree_entry), digest in zip(need_hash, digests, strict=True):
                if stat_cache is not None:
                    stat_cache.record(fe.relative_path, fe.size, fe.mtime_ns, digest)
                if tree_entry is None:
                    known_changed.append((fe, digest))
                    continue
                expected = (
                    digest
                    if identity_mode == "content"
                    else pointer_identity(size=fe.size, marker=f"blake3:{digest}")
                )
                if expected != tree_entry.hash:
                    known_changed.append((fe, digest))

        entries: list[Entry] = []
        if known_changed:
            entries = map_bounded(
                lambda pair: self._entry_from_local_file(
                    pair[0].relative_path,
                    pair[0].path,
                    size=pair[0].size,
                    identity_mode=identity_mode,
                    known_digest=pair[1],
                ),
                known_changed,
            )

        if progress is not None and scanned:
            progress(scanned)
        return entries, removed

    def materialize_source(
        self,
        raw_source: str,
        *,
        identity_mode: str = "content",
        destination_path: str | None = None,
        progress: Callable[[int], None] | None = None,
        stat_cache: StatCache | None = None,
        parent_tree: str | None = None,
        is_partial: bool = False,
    ) -> list[Entry]:
        if identity_mode not in ("content", "pointer"):
            raise ValueError("identity_mode must be one of: content, pointer")
        if is_remote_uri(raw_source):
            return self._materialize_remote(
                raw_source,
                identity_mode=identity_mode,
                destination_path=destination_path,
                progress=progress,
            )
        return self._materialize_local(
            raw_source,
            identity_mode=identity_mode,
            destination_path=destination_path,
            progress=progress,
            stat_cache=stat_cache,
            parent_tree=parent_tree,
            is_partial=is_partial,
        )

    def _cache_key(self, file_path: Path) -> str | None:
        try:
            rel = file_path.relative_to(self.root).as_posix()
        except ValueError:
            return None
        return None if rel == "." else rel

    def _entry_from_local_file(
        self,
        logical_path: str,
        file_path: Path,
        *,
        size: int,
        identity_mode: str,
        known_digest: str | None = None,
    ) -> Entry:
        if identity_mode == "content":
            digest = self.store.materialize_blob_file(
                file_path, known_digest=known_digest
            )
            return Entry.with_identity(logical_path, digest, size, "content")
        digest = known_digest or blake3_digest_file(file_path)
        marker = f"blake3:{digest}"
        return Entry.with_identity(
            logical_path,
            pointer_identity(size=size, marker=marker),
            size,
            "pointer",
            source_uri=file_path.as_uri(),
            source_etag=marker,
        )

    def _materialize_local(
        self,
        raw_source: str,
        *,
        identity_mode: str,
        destination_path: str | None,
        progress: Callable[[int], None] | None,
        stat_cache: StatCache | None = None,
        parent_tree: str | None = None,
        is_partial: bool = False,
    ) -> list[Entry]:
        raw_path = (
            local_path_from_uri(raw_source)
            if is_file_uri(raw_source)
            else Path(raw_source).expanduser()
        )
        source_path = (
            raw_path.resolve()
            if raw_path.is_absolute()
            else (self.root / raw_path).resolve()
        )
        if not source_path.exists():
            raise NotFoundError(f"Cannot ingest missing path: {raw_source}")

        if source_path.is_file():
            logical_path = self._single_local_logical_path(
                source_path, destination_path=destination_path
            )
            stat = source_path.stat()
            cache_key = self._cache_key(source_path)
            digest = (
                stat_cache.lookup(cache_key, stat.st_size, stat.st_mtime_ns)
                if stat_cache is not None and cache_key is not None
                else None
            )
            if digest is None:
                digest = blake3_digest_file(source_path)
                if stat_cache is not None and cache_key is not None:
                    stat_cache.record(cache_key, stat.st_size, stat.st_mtime_ns, digest)

            if identity_mode == "content" and parent_tree and not is_partial:
                existing = self.store.lookup_entry(parent_tree, logical_path)
                if (
                    existing is not None
                    and existing.kind == KIND_BLOB
                    and existing.hash == digest
                    and existing.size == stat.st_size
                ):
                    if progress is not None:
                        progress(1)
                    return [existing]

            entry = self._entry_from_local_file(
                logical_path,
                source_path,
                size=stat.st_size,
                identity_mode=identity_mode,
                known_digest=digest,
            )
            if progress is not None:
                progress(1)
            return [entry]

        if not source_path.is_dir():
            raise NotFoundError(f"Cannot ingest unsupported path: {raw_source}")

        try:
            relative = source_path.relative_to(self.root)
            prefix = "" if relative == Path(".") else relative.as_posix()
            repo_rel_dir = normalize_repository_path(prefix) if prefix else None
            ignore_root = self.root
        except ValueError:
            prefix, repo_rel_dir, ignore_root = "", None, source_path

        dest_prefix = (
            normalize_repository_path(destination_path)
            if destination_path is not None
            else (
                ""
                if source_path == self.root
                else repo_rel_dir or normalize_repository_path(source_path.name)
            )
        )
        rules = IgnoreRules.load(ignore_root)
        items: list[tuple[str, Path, int, int, str | None]] = []
        in_worktree = ignore_root == self.root
        for fe in walk_files(source_path, ignore=rules, rel_prefix=prefix):
            rel_suffix = fe.path.relative_to(source_path).as_posix()
            lp = normalize_repository_path(
                PurePosixPath(dest_prefix, rel_suffix).as_posix()
                if dest_prefix
                else rel_suffix
            )
            cache_key = fe.relative_path if in_worktree else None
            items.append((lp, fe.path, fe.size, fe.mtime_ns, cache_key))

        if not items and source_path != self.root:
            raise NotFoundError(f"Cannot ingest empty directory: {raw_source}")
        if not items:
            return []

        digests: list[str | None] = [None] * len(items)
        miss_indices: list[int] = []
        for idx, (_, _, size, mtime_ns, cache_key) in enumerate(items):
            if stat_cache is not None and cache_key is not None:
                hit = stat_cache.lookup(cache_key, size, mtime_ns)
                if hit is not None:
                    digests[idx] = hit
                    continue
            miss_indices.append(idx)

        if miss_indices:
            hashed = map_bounded(
                lambda idx: blake3_digest_file(items[idx][1]), miss_indices
            )
            for idx, digest in zip(miss_indices, hashed, strict=True):
                digests[idx] = digest
                _, _, size, mtime_ns, cache_key = items[idx]
                if stat_cache is not None and cache_key is not None:
                    stat_cache.record(cache_key, size, mtime_ns, digest)

        entries: list[Entry]
        if identity_mode == "pointer":
            entries = []
            for (lp, path, size, _, _), digest in zip(items, digests, strict=True):
                assert digest is not None
                marker = f"blake3:{digest}"
                entries.append(
                    Entry.with_identity(
                        lp,
                        pointer_identity(size=size, marker=marker),
                        size,
                        "pointer",
                        source_uri=path.as_uri(),
                        source_etag=marker,
                    )
                )
        else:
            resolved: list[Entry | None] = [None] * len(items)
            to_materialize: list[int] = []
            for idx, ((lp, _, size, _, _), digest) in enumerate(
                zip(items, digests, strict=True)
            ):
                assert digest is not None
                if parent_tree and not is_partial:
                    existing = self.store.lookup_entry(parent_tree, lp)
                    if (
                        existing is not None
                        and existing.kind == KIND_BLOB
                        and existing.hash == digest
                        and existing.size == size
                    ):
                        resolved[idx] = existing
                        continue
                to_materialize.append(idx)

            if to_materialize:
                materialized = map_bounded(
                    lambda idx: self._entry_from_local_file(
                        items[idx][0],
                        items[idx][1],
                        size=items[idx][2],
                        identity_mode="content",
                        known_digest=digests[idx],
                    ),
                    to_materialize,
                )
                for idx, entry in zip(to_materialize, materialized, strict=True):
                    resolved[idx] = entry

            entries = [entry for entry in resolved if entry is not None]

        if progress is not None and entries:
            progress(len(entries))
        return entries

    def _single_local_logical_path(
        self, source_path: Path, *, destination_path: str | None
    ) -> str:
        if destination_path is not None:
            return normalize_repository_path(destination_path)
        try:
            return normalize_repository_path(
                source_path.relative_to(self.root).as_posix()
            )
        except ValueError:
            return normalize_repository_path(source_path.name)

    def _entry_from_remote_meta(
        self, logical_path: str, meta: SourceObjectMetadata, *, identity_mode: str
    ) -> Entry:
        if identity_mode == "content":
            digest = self.store_blob_from_source_uri(meta.source_uri)
            return Entry.with_identity(logical_path, digest, meta.size, "content")
        return Entry.with_identity(
            logical_path,
            pointer_identity(size=meta.size, marker=meta.etag),
            meta.size,
            "pointer",
            source_uri=meta.source_uri,
            source_etag=meta.etag,
        )

    def _materialize_remote(
        self,
        raw_source: str,
        *,
        identity_mode: str,
        destination_path: str | None,
        progress: Callable[[int], None] | None,
    ) -> list[Entry]:
        root_uri, raw_key = split_remote_uri(raw_source)
        normalized_key = raw_key.strip("/")
        if not normalized_key:
            raise ValueError(f"Remote source cannot be bucket root: {raw_source}")

        objects = list(iter_source_objects(raw_source, endpoint_url=self._endpoint()))
        if not objects:
            try:
                single = describe_source_uri(raw_source, endpoint_url=self._endpoint())
            except (NotFoundError, ValueError) as error:
                raise NotFoundError(
                    f"Cannot ingest missing remote path: {raw_source}"
                ) from error
            objects = [single]

        is_root_dest = destination_path in ("", ".")
        dest_prefix = (
            ""
            if is_root_dest
            else normalize_repository_path(
                destination_path
                if destination_path is not None
                else PurePosixPath(normalized_key).name
            )
        )
        exact_uri = f"{root_uri}/{normalized_key}"
        exact_matches = [obj for obj in objects if obj.source_uri == exact_uri]
        if len(exact_matches) == 1 and len(objects) == 1:
            single_dest = (
                normalize_repository_path(PurePosixPath(normalized_key).name)
                if is_root_dest
                else dest_prefix
            )
            entry = self._entry_from_remote_meta(
                single_dest, exact_matches[0], identity_mode=identity_mode
            )
            if progress is not None:
                progress(1)
            return [entry]

        planned: list[tuple[str, SourceObjectMetadata]] = []
        for obj in objects:
            rel = normalize_remote_import_path(
                key=obj.key, prefix=normalized_key, size=obj.size
            )
            if rel is None:
                continue
            lp = normalize_repository_path(
                PurePosixPath(dest_prefix, rel).as_posix() if dest_prefix else rel
            )
            planned.append((lp, obj))

        if not planned and exact_matches:
            fallback_dest = (
                normalize_repository_path(PurePosixPath(normalized_key).name)
                if is_root_dest
                else dest_prefix
            )
            planned = [(fallback_dest, exact_matches[0])]
        if not planned:
            raise NotFoundError(f"Cannot ingest empty remote prefix: {raw_source}")

        if identity_mode == "pointer":
            entries = [
                self._entry_from_remote_meta(lp, meta, identity_mode="pointer")
                for lp, meta in planned
            ]
        else:
            entries = map_bounded(
                lambda item: self._entry_from_remote_meta(
                    item[0], item[1], identity_mode="content"
                ),
                planned,
            )
        if progress is not None and entries:
            progress(len(entries))
        return entries
