"""Reflake core engine exports (flat, lean, lazy VFS loading)."""

from __future__ import annotations

from .config import (
    CURRENT_FORMAT_VERSION,
    DEFAULT_GC_GRACE_SECONDS,
    LocalClientState,
    ReflakeConfig,
    ReflakeLayout,
    RepoFormat,
)
from .models import (
    BranchRefState,
    CommitId,
    CommitObject,
    CommitStats,
    ConflictError,
    DiffEntry,
    Entry,
    FsckResult,
    GcResult,
    IntegrityError,
    MergeResult,
    MoveResult,
    NotFoundError,
    ReflakeError,
    RemoveResult,
    RepositoryObjectKind,
    ResetResult,
    SquashResult,
    StorageError,
    SyncResult,
    VerifyResult,
    WorktreeStatus,
)
from .report import DiffSummary, ParquetFileDiff, build_diff_summary
from .repository import (
    ReflakeRepository,
    Transaction,
    create_repository,
    init_repository,
    open_repository,
)
from .storage import (
    ObjectStore,
    ObstoreObjectStore,
    local_store,
    memory_store,
    remote_store,
)
from .sync import fetch, pull, push

_LAZY_VFS = frozenset({"ReflakeFileSystem", "ReflakeURI"})


def __getattr__(name: str) -> object:
    if name in _LAZY_VFS:
        from . import vfs

        value = getattr(vfs, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "CURRENT_FORMAT_VERSION",
    "DEFAULT_GC_GRACE_SECONDS",
    "BranchRefState",
    "CommitId",
    "CommitObject",
    "CommitStats",
    "ConflictError",
    "DiffEntry",
    "DiffSummary",
    "Entry",
    "FsckResult",
    "GcResult",
    "IntegrityError",
    "LocalClientState",
    "MergeResult",
    "MoveResult",
    "NotFoundError",
    "ObjectStore",
    "ObstoreObjectStore",
    "ParquetFileDiff",
    "ReflakeConfig",
    "ReflakeError",
    "ReflakeFileSystem",
    "ReflakeLayout",
    "ReflakeRepository",
    "ReflakeURI",
    "RemoveResult",
    "RepoFormat",
    "RepositoryObjectKind",
    "ResetResult",
    "SquashResult",
    "StorageError",
    "SyncResult",
    "Transaction",
    "VerifyResult",
    "WorktreeStatus",
    "build_diff_summary",
    "create_repository",
    "fetch",
    "init_repository",
    "local_store",
    "memory_store",
    "open_repository",
    "pull",
    "push",
    "remote_store",
]
