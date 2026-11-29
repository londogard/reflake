"""Unified obstore storage layer: repository store, external sources, and URIs."""

from __future__ import annotations

import ctypes
import ctypes.util
import fcntl
import io
import os
import sys
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import time_ns
from typing import Any, BinaryIO, Protocol
from urllib.parse import unquote, urlparse
from uuid import uuid4

import obstore
import obstore.exceptions as obs_exc
from blake3 import blake3
from obstore.store import LocalStore, MemoryStore, from_url

from .config import REPO_FORMAT_KEY, object_relative_key, ref_relative_key
from .models import (
    BranchRefState,
    ConflictError,
    Entry,
    IntegrityError,
    NotFoundError,
    RepositoryObjectKind,
    StorageError,
)
from .tree import TreeCache, TreeWalker
from .utils import DEFAULT_CHUNK_SIZE, blake3_digest_file

_NOT_FOUND = (FileNotFoundError, obs_exc.NotFoundError)
REMOTE_SCHEMES = frozenset({"s3", "gs", "gcs", "az", "abfs", "http", "https"})
_STALE_OBJECT_REFRESH_NS = 3_600 * 1_000_000_000  # 1 hour
_LINUX_FICLONE = 0x40049409


@lru_cache(maxsize=1)
def _darwin_clonefile() -> Any | None:
    if sys.platform == "darwin":
        lib_name = ctypes.util.find_library("c")
        if not lib_name:
            return None
        libc = ctypes.CDLL(lib_name, use_errno=True)
        fn: Any = getattr(libc, "clonefile", None)
        if fn is None:
            return None
        fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
        fn.restype = ctypes.c_int
        return fn
    return None


def _try_reflink_file(source: Path, destination: Path) -> bool:
    """Attempt an atomic CoW clone (APFS ``clonefile`` / Linux ``FICLONE``)."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = destination.parent / f".tmp-{uuid4().hex}"
    try:
        if sys.platform == "darwin":
            clonefile = _darwin_clonefile()
            if clonefile is None:
                return False
            rc = clonefile(
                os.fsencode(source), os.fsencode(tmp_path), ctypes.c_uint32(0)
            )
            if rc != 0:
                return False
            os.replace(tmp_path, destination)
            return True
        if sys.platform == "linux":
            with source.open("rb") as src_f, tmp_path.open("wb") as dst_f:
                fcntl.ioctl(dst_f.fileno(), _LINUX_FICLONE, src_f.fileno())
            os.replace(tmp_path, destination)
            return True
    except OSError:
        tmp_path.unlink(missing_ok=True)
        return False
    return False


# ── URI helpers ───────────────────────────────────────────────────────────


def is_remote_uri(value: str) -> bool:
    if "://" not in value:
        return False
    return urlparse(value).scheme.lower() in REMOTE_SCHEMES


def is_file_uri(value: str) -> bool:
    return value.startswith("file://")


def local_path_from_uri(uri_or_path: str) -> Path:
    if is_file_uri(uri_or_path):
        parsed = urlparse(uri_or_path)
        return Path(unquote(parsed.path))
    return Path(uri_or_path)


def split_remote_uri(uri: str) -> tuple[str, str]:
    """Split ``scheme://bucket/prefix/key`` into ``(scheme://bucket, prefix/key)``."""
    parsed = urlparse(uri)
    scheme = parsed.scheme.lower()
    if scheme not in REMOTE_SCHEMES or not parsed.netloc:
        raise ValueError(f"Invalid remote object-store URI: {uri}")
    return f"{scheme}://{parsed.netloc}", parsed.path.lstrip("/")


def _mtime_ns(value: object) -> int:
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=UTC)
        return int(dt.timestamp() * 1_000_000_000)
    return 0


def _clean_etag(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    return value.strip().strip('"') or None


def _translate_error(error: BaseException, context: str) -> StorageError:
    if isinstance(error, (obs_exc.AlreadyExistsError, obs_exc.PreconditionError)):
        raise ConflictError(f"{context}: {error}") from error
    return StorageError(f"{context}: {error}")


# ── Single ObjectStore protocol ───────────────────────────────────────────


class ObjectStore(Protocol):
    tree_cache: TreeCache
    uri: str | None
    endpoint_url: str | None
    local_root: Path | None

    @property
    def is_remote(self) -> bool: ...
    def read_commit_bytes(self, commit_id: str) -> bytes | None: ...
    def write_commit_bytes(
        self, commit_id: str, payload: bytes, *, if_missing: bool = False
    ) -> None: ...
    def read_tree_bytes(self, tree_hash: str) -> bytes | None: ...
    def write_tree_bytes(
        self, tree_hash: str, payload: bytes, *, if_missing: bool = True
    ) -> None: ...
    def read_blob_bytes(self, blob_hash: str) -> bytes: ...
    def open_blob(self, blob_hash: str) -> BinaryIO: ...
    def open_blob_reader(self, blob_hash: str) -> BinaryIO: ...
    def read_blob_range(self, blob_hash: str, offset: int, length: int) -> bytes: ...
    def write_blob_file(
        self, blob_hash: str, source_path: str | Path, *, if_missing: bool = True
    ) -> None: ...
    def write_blob_stream(
        self, blob_hash: str, source: BinaryIO, *, if_missing: bool = True
    ) -> None: ...
    def materialize_blob_file(
        self, source_path: str | Path, *, known_digest: str | None = None
    ) -> str: ...
    def shares_bucket(self, source_uri: str) -> bool: ...
    def copy_blob_from(self, source_uri: str, blob_hash: str) -> bool: ...
    def blob_path(self, blob_hash: str) -> Path: ...
    def object_path(self, kind: RepositoryObjectKind, object_id: str) -> Path: ...
    def object_uri(
        self, kind: RepositoryObjectKind, object_id: str, *, file_uri: bool = False
    ) -> str | None: ...
    def read_branch_ref(self, branch: str) -> BranchRefState | None: ...
    def compare_and_set_branch_ref(
        self,
        branch: str,
        commit_id: str | None,
        *,
        expected_commit_id: str | None,
    ) -> bool: ...
    def read_tag_ref(self, tag: str) -> str | None: ...
    def create_tag_ref(self, tag: str, commit_id: str) -> bool: ...
    def delete_tag_ref(self, tag: str) -> None: ...
    def write_keep_ref(self, name: str, payload: bytes) -> None: ...
    def read_keep_ref(self, name: str) -> bytes | None: ...
    def delete_keep_ref(self, name: str) -> None: ...
    def iter_keep_refs(self) -> Iterator[str]: ...
    def resolve_commit_prefix(self, prefix: str) -> str | None: ...
    def iter_branches(self) -> Iterator[str]: ...
    def iter_tags(self) -> Iterator[str]: ...
    def iter_object_ids(self, kind: RepositoryObjectKind) -> Iterator[str]: ...
    def iter_object_ids_with_mtimes(
        self, kind: RepositoryObjectKind
    ) -> Iterator[tuple[str, int]]: ...
    def delete_objects(
        self, kind: RepositoryObjectKind, object_ids: Iterable[str]
    ) -> int: ...
    def object_exists(self, kind: RepositoryObjectKind, object_id: str) -> bool: ...
    def read_repo_format_bytes(self) -> bytes | None: ...
    def write_repo_format_bytes(
        self, payload: bytes, *, if_missing: bool = True
    ) -> None: ...
    def iter_all_entries(self, tree_hash: str) -> Iterator[Entry]: ...
    def lookup_entry(self, tree_hash: str, logical_path: str) -> Entry | None: ...
    def iter_entries_for_prefix(
        self, tree_hash: str, logical_prefix: str
    ) -> Iterator[Entry]: ...
    def list_dir(
        self, tree_hash: str, logical_path: str = ""
    ) -> list[Entry] | None: ...
    def probe_cas(self) -> bool: ...


# ── Seekable BinaryIO adapter over obstore.open_reader ────────────────────


class ObstoreReader(io.RawIOBase):
    """Full ``BinaryIO`` adapter around ``obstore.open_reader`` (for fsspec/DuckDB)."""

    def __init__(self, reader: Any) -> None:
        self._reader = reader

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def writable(self) -> bool:
        return False

    def tell(self) -> int:
        return int(self._reader.tell())

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        return int(self._reader.seek(offset, whence))

    def read(self, size: int = -1) -> bytes:
        data = (
            self._reader.read() if size is None or size < 0 else self._reader.read(size)
        )
        return bytes(data)

    def readinto(self, buffer: Any) -> int:
        data = self.read(len(buffer))
        n = len(data)
        buffer[:n] = data
        return n

    def readall(self) -> bytes:
        return self.read(-1)

    def close(self) -> None:
        if not self.closed:
            close_fn = getattr(self._reader, "close", None)
            if callable(close_fn):
                close_fn()
            super().close()


# ── Unified ObstoreObjectStore ────────────────────────────────────────────


class ObstoreObjectStore:
    """Single object store covering Local, S3, GCS, Azure, HTTP, and Memory."""

    def __init__(
        self,
        backend: Any,
        *,
        uri: str | None = None,
        prefix: str = "",
        endpoint_url: str | None = None,
        local_root: Path | None = None,
        promisor: ObjectStore | None = None,
    ) -> None:
        self.backend = backend
        self.uri = uri
        self.prefix = prefix.strip("/")
        self.endpoint_url = endpoint_url
        self.local_root = local_root
        self.promisor = promisor
        self.tree_cache = TreeCache()
        self._walker = TreeWalker(read_tree=self.read_tree_bytes, cache=self.tree_cache)

    @property
    def is_remote(self) -> bool:
        return self.local_root is None

    def _key(self, rel: str) -> str:
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def _strip(self, full: str) -> str:
        return full.removeprefix(f"{self.prefix}/") if self.prefix else full

    def _get(self, key: str) -> bytes | None:
        try:
            return bytes(obstore.get(self.backend, self._key(key)).bytes())
        except _NOT_FOUND:
            return None
        except obs_exc.BaseError as error:
            raise _translate_error(error, f"get({key})") from error

    def _put(
        self, key: str, payload: bytes | Path | BinaryIO, *, if_absent: bool = False
    ) -> bool:
        try:
            obstore.put(
                self.backend,
                self._key(key),
                payload,
                mode="create" if if_absent else "overwrite",
            )
            return True
        except obs_exc.AlreadyExistsError:
            return False
        except obs_exc.BaseError as error:
            raise _translate_error(error, f"put({key})") from error

    def _list(self, prefix: str) -> Iterator[tuple[str, int]]:
        try:
            for chunk in obstore.list(self.backend, prefix=self._key(prefix)):
                for meta in chunk:
                    yield (
                        self._strip(str(meta["path"])),
                        _mtime_ns(meta.get("last_modified")),
                    )
        except _NOT_FOUND:
            return
        except obs_exc.BaseError as error:
            raise _translate_error(error, f"list({prefix})") from error

    def _head_mtime_ns(self, key: str) -> int | None:
        try:
            meta = obstore.head(self.backend, self._key(key))
            return _mtime_ns(meta.get("last_modified")) or 1
        except _NOT_FOUND:
            return None
        except obs_exc.BaseError as error:
            raise _translate_error(error, f"head({key})") from error

    def _exists(self, key: str) -> bool:
        return self._head_mtime_ns(key) is not None

    def _touch_or_overwrite_if_stale(
        self, key: str, payload: bytes | Path | BinaryIO
    ) -> None:
        """Refresh ``last_modified`` when deduplicating an old object (GC safety)."""
        mtime_ns = self._head_mtime_ns(key)
        if mtime_ns is None or mtime_ns >= time_ns() - _STALE_OBJECT_REFRESH_NS:
            return
        if self.local_root is not None:
            with suppress(OSError):
                os.utime(self.local_root / key, None)
            return
        self._put(key, payload, if_absent=False)

    def _delete(self, keys: Iterable[str]) -> int:
        batch = [self._key(k) for k in keys]
        if not batch:
            return 0
        try:
            obstore.delete(self.backend, batch)
        except _NOT_FOUND:
            return 0
        except obs_exc.BaseError as error:
            raise _translate_error(error, "delete") from error
        return len(batch)

    @contextmanager
    def _local_refs_lock(self) -> Iterator[None]:
        assert self.local_root is not None
        lock_path = self.local_root / "refs" / ".lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with lock_path.open("a") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    # ── Commits & Trees ────────────────────────────────────────────────

    def read_commit_bytes(self, commit_id: str) -> bytes | None:
        return self._get(object_relative_key("commit", commit_id))

    def write_commit_bytes(
        self, commit_id: str, payload: bytes, *, if_missing: bool = False
    ) -> None:
        key = object_relative_key("commit", commit_id)
        created = self._put(key, payload, if_absent=if_missing)
        if if_missing and not created:
            self._touch_or_overwrite_if_stale(key, payload)

    def read_tree_bytes(self, tree_hash: str) -> bytes | None:
        payload = self._get(object_relative_key("tree", tree_hash))
        if payload is None:
            return None
        actual = blake3(payload).hexdigest()
        if actual != tree_hash:
            raise IntegrityError(
                f"read_tree_bytes: hash mismatch (expected {tree_hash}, got {actual})"
            )
        return payload

    def write_tree_bytes(
        self, tree_hash: str, payload: bytes, *, if_missing: bool = True
    ) -> None:
        key = object_relative_key("tree", tree_hash)
        created = self._put(key, payload, if_absent=if_missing)
        if if_missing and not created:
            self._touch_or_overwrite_if_stale(key, payload)

    # ── Blobs ──────────────────────────────────────────────────────────

    def _hydrate_from_promisor(self, blob_hash: str) -> bool:
        """Fetch, Blake3-verify, and cache a missing blob from ``self.promisor``."""
        if self.promisor is None:
            return False
        try:
            with self.promisor.open_blob(blob_hash) as remote_stream:
                self.write_blob_stream(blob_hash, remote_stream, if_missing=True)
            return True
        except FileNotFoundError:
            return False

    def read_blob_bytes(self, blob_hash: str) -> bytes:
        payload = self._get(object_relative_key("blob", blob_hash))
        if payload is None:
            if self._hydrate_from_promisor(blob_hash):
                hydrated = self._get(object_relative_key("blob", blob_hash))
                if hydrated is not None:
                    return hydrated
            raise FileNotFoundError(blob_hash)
        return payload

    def open_blob(self, blob_hash: str) -> BinaryIO:
        try:
            return self._open_local_or_backend_blob(blob_hash)
        except FileNotFoundError:
            if self._hydrate_from_promisor(blob_hash):
                return self._open_local_or_backend_blob(blob_hash)
            raise

    def _open_local_or_backend_blob(self, blob_hash: str) -> BinaryIO:
        key = self._key(object_relative_key("blob", blob_hash))
        try:
            reader = obstore.open_reader(self.backend, key)
        except _NOT_FOUND as error:
            raise FileNotFoundError(blob_hash) from error
        except obs_exc.BaseError as error:
            raise _translate_error(error, f"open_blob({blob_hash})") from error
        return ObstoreReader(reader)  # type: ignore[return-value]

    def open_blob_reader(self, blob_hash: str) -> BinaryIO:
        try:
            return self._open_local_or_backend_blob(blob_hash)
        except FileNotFoundError:
            if self.promisor is not None:
                return self.promisor.open_blob_reader(blob_hash)
            raise

    def read_blob_range(self, blob_hash: str, offset: int, length: int) -> bytes:
        if length <= 0:
            return b""
        key = self._key(object_relative_key("blob", blob_hash))
        try:
            return bytes(
                obstore.get_range(self.backend, key, start=offset, length=length)
            )
        except _NOT_FOUND as error:
            if self.promisor is not None:
                return self.promisor.read_blob_range(blob_hash, offset, length)
            raise FileNotFoundError(blob_hash) from error
        except obs_exc.BaseError as error:
            raise _translate_error(error, f"read_blob_range({blob_hash})") from error

    def write_blob_file(
        self, blob_hash: str, source_path: str | Path, *, if_missing: bool = True
    ) -> None:
        key = object_relative_key("blob", blob_hash)
        src = Path(source_path)
        if self.local_root is not None:
            dest = self.local_root / key
            if if_missing and dest.exists():
                with suppress(OSError):
                    if dest.stat().st_mtime_ns < time_ns() - _STALE_OBJECT_REFRESH_NS:
                        os.utime(dest, None)
                return
            if _try_reflink_file(src, dest):
                return
            self._put(key, src, if_absent=if_missing)
            return

        if if_missing:
            mtime_ns = self._head_mtime_ns(key)
            if mtime_ns is not None:
                if mtime_ns < time_ns() - _STALE_OBJECT_REFRESH_NS:
                    self._put(key, src, if_absent=False)
                return
        self._put(key, src, if_absent=if_missing)

    def write_blob_stream(
        self, blob_hash: str, source: BinaryIO, *, if_missing: bool = True
    ) -> None:
        key = object_relative_key("blob", blob_hash)
        stale_remote = False
        if if_missing:
            mtime_ns = self._head_mtime_ns(key)
            if mtime_ns is not None:
                if mtime_ns >= time_ns() - _STALE_OBJECT_REFRESH_NS:
                    return
                if self.local_root is not None:
                    with suppress(OSError):
                        os.utime(self.local_root / key, None)
                    return
                stale_remote = True
        temp_path: Path | None = None
        temp_dir: Path | None = None
        if self.local_root is not None:
            temp_dir = self.local_root / "blobs"
            temp_dir.mkdir(parents=True, exist_ok=True)
        try:
            hasher = blake3()
            with NamedTemporaryFile(mode="wb", dir=temp_dir, delete=False) as temp:
                temp_path = Path(temp.name)
                while chunk := source.read(DEFAULT_CHUNK_SIZE):
                    hasher.update(chunk)
                    temp.write(chunk)
            actual = hasher.hexdigest()
            if actual != blob_hash:
                raise IntegrityError(
                    f"write_blob_stream: hash mismatch "
                    f"(expected {blob_hash}, got {actual})"
                )
            assert temp_path is not None
            self._put(key, temp_path, if_absent=if_missing and not stale_remote)
        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)

    def materialize_blob_file(
        self, source_path: str | Path, *, known_digest: str | None = None
    ) -> str:
        path = Path(source_path)
        digest = known_digest or blake3_digest_file(path)
        self.write_blob_file(digest, path, if_missing=True)
        return digest

    def shares_bucket(self, source_uri: str) -> bool:
        if not self.uri:
            return False
        try:
            src_root, src_key = split_remote_uri(source_uri)
            dst_root, _ = split_remote_uri(self.uri)
        except ValueError:
            return False
        return src_root == dst_root and bool(src_key)

    def copy_blob_from(self, source_uri: str, blob_hash: str) -> bool:
        """Server-side copy when *source_uri* shares this store's bucket."""
        if not self.shares_bucket(source_uri):
            return False
        _, src_key = split_remote_uri(source_uri)
        try:
            obstore.copy(
                self.backend,
                src_key,
                self._key(object_relative_key("blob", blob_hash)),
            )
            return True
        except obs_exc.BaseError:
            return False

    # ── Refs (CAS) & Tags ──────────────────────────────────────────────

    def read_branch_ref(self, branch: str) -> BranchRefState | None:
        payload = self._get(ref_relative_key("heads", branch))
        if payload is None:
            return None
        return BranchRefState(
            branch=branch, commit_id=payload.decode("utf-8").strip() or None
        )

    def compare_and_set_branch_ref(
        self,
        branch: str,
        commit_id: str | None,
        *,
        expected_commit_id: str | None,
    ) -> bool:
        key = ref_relative_key("heads", branch)
        payload = f"{commit_id}\n".encode() if commit_id else b""

        if self.local_root is not None:
            with self._local_refs_lock():
                current = self.read_branch_ref(branch)
                if (current.commit_id if current else None) != expected_commit_id:
                    return False
                self._put(key, payload, if_absent=False)
                return True

        full_key = self._key(key)
        try:
            resp = obstore.get(self.backend, full_key)
            current_commit = bytes(resp.bytes()).decode("utf-8").strip() or None
            meta = resp.meta
        except _NOT_FOUND:
            current_commit = None
            meta = None
        except obs_exc.BaseError as error:
            raise _translate_error(error, "compare_and_set_branch_ref") from error

        if current_commit != expected_commit_id:
            return False

        try:
            if meta is None:
                obstore.put(self.backend, full_key, payload, mode="create")
            else:
                e_tag = meta.get("e_tag")
                if not e_tag:
                    return False
                update: dict[str, str] = {"e_tag": e_tag}
                if version := meta.get("version"):
                    update["version"] = version
                obstore.put(self.backend, full_key, payload, mode=update)  # type: ignore[arg-type]
        except (obs_exc.AlreadyExistsError, obs_exc.PreconditionError):
            return False
        except obs_exc.BaseError as error:
            raise _translate_error(error, "compare_and_set_branch_ref") from error
        return True

    def read_tag_ref(self, tag: str) -> str | None:
        payload = self._get(ref_relative_key("tags", tag))
        return payload.decode("utf-8").strip() or None if payload is not None else None

    def create_tag_ref(self, tag: str, commit_id: str) -> bool:
        return self._put(
            ref_relative_key("tags", tag), f"{commit_id}\n".encode(), if_absent=True
        )

    def delete_tag_ref(self, tag: str) -> None:
        self._delete([ref_relative_key("tags", tag)])

    def write_keep_ref(self, name: str, payload: bytes) -> None:
        self._put(ref_relative_key("keep", f"{name}.json"), payload, if_absent=False)

    def read_keep_ref(self, name: str) -> bytes | None:
        return self._get(ref_relative_key("keep", f"{name}.json"))

    def delete_keep_ref(self, name: str) -> None:
        self._delete([ref_relative_key("keep", f"{name}.json")])

    def iter_keep_refs(self) -> Iterator[str]:
        for raw in self._iter_ref_names("keep"):
            if raw.endswith(".json"):
                yield raw.removesuffix(".json")

    def resolve_commit_prefix(self, prefix: str) -> str | None:
        """Resolve a unique lowercase hex commit prefix (7..63 chars) to 64-hex ID."""
        if not (7 <= len(prefix) < 64) or not all(
            ch in "0123456789abcdef" for ch in prefix
        ):
            return None
        matches: list[str] = []
        for cid in self.iter_object_ids("commit"):
            if cid.startswith(prefix):
                matches.append(cid)
                if len(matches) > 1:
                    raise ValueError(
                        f"Ambiguous commit prefix '{prefix}'; use more chars"
                    )
        return matches[0] if len(matches) == 1 else None

    # ── Enumeration, Deletion, Repo Format, Tree Queries ───────────────

    def _iter_ref_names(self, namespace: str) -> Iterator[str]:
        prefix = ref_relative_key(namespace, None)
        for key, _ in self._list(prefix):
            name = key.removeprefix(prefix)
            if name and not name.startswith("."):
                yield name

    def iter_branches(self) -> Iterator[str]:
        yield from self._iter_ref_names("heads")

    def iter_tags(self) -> Iterator[str]:
        yield from self._iter_ref_names("tags")

    def iter_object_ids(self, kind: RepositoryObjectKind) -> Iterator[str]:
        for oid, _ in self.iter_object_ids_with_mtimes(kind):
            yield oid

    def iter_object_ids_with_mtimes(
        self, kind: RepositoryObjectKind
    ) -> Iterator[tuple[str, int]]:
        prefix = object_relative_key(kind, "")
        for key, mtime_ns in self._list(prefix):
            relative = key.removeprefix(prefix)
            if not relative or relative.startswith("."):
                continue
            match kind:
                case "blob":
                    yield relative.replace("/", ""), mtime_ns
                case "commit":
                    name = relative.rsplit("/", 1)[-1]
                    if name.endswith(".json"):
                        yield name.removesuffix(".json"), mtime_ns
                case _:
                    yield relative.rsplit("/", 1)[-1], mtime_ns

    def delete_objects(
        self, kind: RepositoryObjectKind, object_ids: Iterable[str]
    ) -> int:
        return self._delete(object_relative_key(kind, oid) for oid in object_ids)

    def object_exists(self, kind: RepositoryObjectKind, object_id: str) -> bool:
        return self._exists(object_relative_key(kind, object_id))

    def read_repo_format_bytes(self) -> bytes | None:
        return self._get(REPO_FORMAT_KEY)

    def write_repo_format_bytes(
        self, payload: bytes, *, if_missing: bool = True
    ) -> None:
        self._put(REPO_FORMAT_KEY, payload, if_absent=if_missing)

    def iter_all_entries(self, tree_hash: str) -> Iterator[Entry]:
        yield from self._walker.iter_all_entries(tree_hash)

    def lookup_entry(self, tree_hash: str, logical_path: str) -> Entry | None:
        return self._walker.lookup_entry(tree_hash, logical_path)

    def iter_entries_for_prefix(
        self, tree_hash: str, logical_prefix: str
    ) -> Iterator[Entry]:
        yield from self._walker.iter_entries_for_prefix(tree_hash, logical_prefix)

    def list_dir(self, tree_hash: str, logical_path: str = "") -> list[Entry] | None:
        return self._walker.list_directory(tree_hash, logical_path)

    def probe_cas(self) -> bool:
        """Verify the underlying store enforces conditional create & update (CAS)."""
        if self.local_root is not None:
            return True
        full_key = self._key(f".cas-probe-{uuid4().hex}")
        try:
            try:
                obstore.put(self.backend, full_key, b"v1", mode="create")
            except obs_exc.BaseError as error:
                raise StorageError(
                    f"CAS probe initial create failed: {error}"
                ) from error

            try:
                obstore.put(self.backend, full_key, b"v2", mode="create")
            except (obs_exc.AlreadyExistsError, obs_exc.PreconditionError):
                pass
            except obs_exc.BaseError as error:
                raise StorageError(
                    f"CAS probe duplicate create failed: {error}"
                ) from error
            else:
                raise StorageError(
                    "Object store ignored conditional create (If-None-Match); "
                    "CAS is unsafe"
                )

            try:
                resp = obstore.get(self.backend, full_key)
                meta = resp.meta
            except obs_exc.BaseError as error:
                raise StorageError(f"CAS probe read failed: {error}") from error

            e_tag = meta.get("e_tag") if meta else None
            if not e_tag:
                raise StorageError(
                    "Object store did not return an ETag; "
                    "conditional CAS is unsupported"
                )
            stale_mode: dict[str, str] = {"e_tag": e_tag}
            if version := meta.get("version"):
                stale_mode["version"] = version

            try:
                obstore.put(self.backend, full_key, b"v2", mode=stale_mode)  # type: ignore[arg-type]
            except obs_exc.BaseError as error:
                raise StorageError(
                    f"CAS probe conditional update with current ETag failed: {error}"
                ) from error

            try:
                obstore.put(self.backend, full_key, b"v3", mode=stale_mode)  # type: ignore[arg-type]
            except (obs_exc.PreconditionError, obs_exc.AlreadyExistsError):
                return True
            except obs_exc.BaseError as error:
                raise StorageError(f"CAS probe stale update failed: {error}") from error
            else:
                raise StorageError(
                    "Object store ignored conditional update (If-Match); CAS is unsafe"
                )
        finally:
            with suppress(obs_exc.BaseError, FileNotFoundError):
                obstore.delete(self.backend, full_key)

    def blob_path(self, blob_hash: str) -> Path:
        return self.object_path("blob", blob_hash)

    def object_path(self, kind: RepositoryObjectKind, object_id: str) -> Path:
        if self.local_root is None:
            raise ValueError("Remote store has no local filesystem path")
        return self.local_root / object_relative_key(kind, object_id)

    def object_uri(
        self, kind: RepositoryObjectKind, object_id: str, *, file_uri: bool = False
    ) -> str | None:
        rel = object_relative_key(kind, object_id)
        if self.local_root is not None:
            local_target = self.local_root / rel
            if not local_target.exists() and self.promisor is not None:
                return self.promisor.object_uri(kind, object_id, file_uri=file_uri)
            return local_target.as_uri() if file_uri else str(local_target)
        if self.uri:
            return f"{self.uri.rstrip('/')}/{rel}"
        return None


# ── Store factories ───────────────────────────────────────────────────────


def _endpoint_options(
    root_uri: str, endpoint_url: str | None, options: dict[str, Any]
) -> dict[str, Any]:
    cfg = dict(options)
    explicit_allow_http = cfg.pop("allow_http", None)
    scheme = urlparse(root_uri).scheme.lower()
    if endpoint_url and scheme not in {"http", "https"}:
        if scheme in {"gs", "gcs"}:
            cfg.setdefault("base_url", endpoint_url)
        else:
            cfg.setdefault("endpoint", endpoint_url)
    needs_http = (
        explicit_allow_http is True
        or root_uri.startswith("http://")
        or bool(endpoint_url and endpoint_url.startswith("http://"))
    )
    if needs_http or explicit_allow_http is not None:
        client_opts = dict(cfg.get("client_options") or {})
        client_opts.setdefault(
            "allow_http",
            bool(explicit_allow_http) if explicit_allow_http is not None else True,
        )
        cfg["client_options"] = client_opts
    return cfg


def local_store(
    root: str | Path, *, promisor: ObjectStore | None = None
) -> ObstoreObjectStore:
    reflake_dir = Path(root).resolve() / ".reflake"
    reflake_dir.mkdir(parents=True, exist_ok=True)
    return ObstoreObjectStore(
        LocalStore(reflake_dir, mkdir=True, automatic_cleanup=True),
        local_root=reflake_dir,
        promisor=promisor,
    )


def remote_store(
    uri: str, *, endpoint_url: str | None = None, **options: Any
) -> ObstoreObjectStore:
    root_uri, prefix = split_remote_uri(uri)
    backend = from_url(root_uri, **_endpoint_options(root_uri, endpoint_url, options))
    return ObstoreObjectStore(
        backend, uri=uri, prefix=prefix, endpoint_url=endpoint_url
    )


def memory_store(*, uri: str = "memory://repo") -> ObstoreObjectStore:
    return ObstoreObjectStore(MemoryStore(), uri=uri)


# ── External source access over obstore ───────────────────────────────────


@dataclass(frozen=True)
class SourceObjectMetadata:
    source_uri: str
    key: str
    size: int
    mtime_ns: int
    etag: str | None = None


@lru_cache(maxsize=64)
def _cached_source_store(factory: Any, root_uri: str, endpoint_url: str | None) -> Any:
    return factory(root_uri, **_endpoint_options(root_uri, endpoint_url, {}))


def _source_backend(
    uri: str, *, endpoint_url: str | None = None
) -> tuple[Any, str, str]:
    root_uri, key = split_remote_uri(uri)
    return _cached_source_store(from_url, root_uri, endpoint_url), root_uri, key


def iter_source_objects(
    source_uri: str, *, endpoint_url: str | None = None
) -> Iterator[SourceObjectMetadata]:
    store, root_uri, prefix = _source_backend(source_uri, endpoint_url=endpoint_url)
    try:
        for chunk in obstore.list(store, prefix=prefix):
            for meta in chunk:
                key = str(meta["path"])
                yield SourceObjectMetadata(
                    source_uri=f"{root_uri}/{key}",
                    key=key,
                    size=int(meta["size"]),
                    mtime_ns=_mtime_ns(meta.get("last_modified")),
                    etag=_clean_etag(meta.get("e_tag")),
                )
    except _NOT_FOUND:
        return
    except obs_exc.BaseError as error:
        raise StorageError(f"list({source_uri}): {error}") from error


def describe_source_uri(
    source_uri: str, *, endpoint_url: str | None = None
) -> SourceObjectMetadata:
    if is_remote_uri(source_uri):
        store, root_uri, key = _source_backend(source_uri, endpoint_url=endpoint_url)
        if not key or key.endswith("/"):
            raise ValueError(
                f"Remote source must be an object, not a prefix: {source_uri}"
            )
        try:
            meta = obstore.head(store, key)
        except _NOT_FOUND as error:
            raise NotFoundError(f"Missing source: {source_uri}") from error
        except obs_exc.BaseError as error:
            raise StorageError(f"head({source_uri}): {error}") from error
        return SourceObjectMetadata(
            source_uri=f"{root_uri}/{key}",
            key=key,
            size=int(meta["size"]),
            mtime_ns=_mtime_ns(meta.get("last_modified")),
            etag=_clean_etag(meta.get("e_tag")),
        )

    path = local_path_from_uri(source_uri).resolve()
    if not path.is_file():
        raise NotFoundError(f"Missing source file: {path}")
    stat = path.stat()
    return SourceObjectMetadata(
        source_uri=path.as_uri(),
        key=path.name,
        size=stat.st_size,
        mtime_ns=stat.st_mtime_ns,
        etag=None,
    )


def open_source_reader(source_uri: str, *, endpoint_url: str | None = None) -> BinaryIO:
    if is_remote_uri(source_uri):
        store, _, key = _source_backend(source_uri, endpoint_url=endpoint_url)
        if not key or key.endswith("/"):
            raise ValueError(
                f"Remote source must be an object, not a prefix: {source_uri}"
            )
        try:
            reader = obstore.open_reader(store, key)
        except _NOT_FOUND as error:
            raise NotFoundError(f"Missing source: {source_uri}") from error
        except obs_exc.BaseError as error:
            raise StorageError(f"open({source_uri}): {error}") from error
        return ObstoreReader(reader)  # type: ignore[return-value]

    path = local_path_from_uri(source_uri).resolve()
    if not path.is_file():
        raise NotFoundError(f"Missing source file: {path}")
    return path.open("rb")


@contextmanager
def open_source_uri(
    source_uri: str, *, endpoint_url: str | None = None
) -> Iterator[BinaryIO]:
    handle = open_source_reader(source_uri, endpoint_url=endpoint_url)
    try:
        yield handle
    finally:
        handle.close()
