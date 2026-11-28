"""Reflake: serverless, object-storage-first data versioning."""

from .cli import main
from .core import (
    CommitId,
    CommitObject,
    CommitStats,
    ConflictError,
    DiffEntry,
    DiffSummary,
    FsckResult,
    GcResult,
    IntegrityError,
    MergeResult,
    MoveResult,
    NotFoundError,
    ParquetFileDiff,
    ReflakeError,
    ReflakeRepository,
    RemoveResult,
    ResetResult,
    SquashResult,
    StorageError,
    SyncResult,
    Transaction,
    VerifyResult,
    WorktreeStatus,
    create_repository,
    fetch,
    init_repository,
    open_repository,
    pull,
    push,
)

_LAZY_NAMES = frozenset({"ReflakeFileSystem", "ReflakeURI"})


def __getattr__(name: str) -> object:
    """Resolve optional-extra exports lazily (PEP 562)."""
    if name in _LAZY_NAMES:
        from . import core

        value = getattr(core, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "CommitId",
    "CommitObject",
    "CommitStats",
    "ConflictError",
    "DiffEntry",
    "DiffSummary",
    "FsckResult",
    "GcResult",
    "IntegrityError",
    "MergeResult",
    "MoveResult",
    "NotFoundError",
    "ParquetFileDiff",
    "ReflakeError",
    "ReflakeFileSystem",
    "ReflakeRepository",
    "ReflakeURI",
    "RemoveResult",
    "ResetResult",
    "SquashResult",
    "StorageError",
    "SyncResult",
    "Transaction",
    "VerifyResult",
    "WorktreeStatus",
    "create_repository",
    "fetch",
    "init_repository",
    "main",
    "open_repository",
    "pull",
    "push",
]
