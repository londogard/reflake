"""Shared pytest fixtures backed by real ``obstore.store.MemoryStore``."""

from __future__ import annotations

import os
from collections.abc import Generator
from pathlib import Path
from typing import Any
from uuid import uuid4

import obstore
import pytest
from obstore.store import MemoryStore, from_url


class MemoryBucketHub:
    """In-memory multi-bucket registry using real Rust ``obstore.store.MemoryStore``."""

    def __init__(self) -> None:
        self.buckets: dict[str, MemoryStore] = {}

    def bucket(self, root_uri: str) -> MemoryStore:
        key = root_uri.rstrip("/")
        if key not in self.buckets:
            self.buckets[key] = MemoryStore()
        return self.buckets[key]

    def put(self, uri: str, payload: bytes) -> None:
        from reflake.core.storage import split_remote_uri

        root_uri, key = split_remote_uri(uri)
        obstore.put(self.bucket(root_uri), key, payload)

    def get(self, uri: str) -> bytes:
        from reflake.core.storage import split_remote_uri

        root_uri, key = split_remote_uri(uri)
        return bytes(obstore.get(self.bucket(root_uri), key).bytes())

    def delete(self, uri: str) -> None:
        from reflake.core.storage import split_remote_uri

        root_uri, key = split_remote_uri(uri)
        obstore.delete(self.bucket(root_uri), key)

    def keys(self, root_uri: str = "s3://demo-bucket", prefix: str = "") -> list[str]:
        store = self.bucket(root_uri)
        return sorted(
            str(meta["path"])
            for chunk in obstore.list(store, prefix=prefix)
            for meta in chunk
        )


@pytest.fixture(autouse=True)
def _isolated_client_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep remote client state isolated per test without polluting CWD or ~/.cache."""
    monkeypatch.setenv("REFLAKE_CLIENT_DIR", str(tmp_path / ".reflake-client-cache"))


@pytest.fixture
def memory_remote(monkeypatch: pytest.MonkeyPatch):
    """Route ``s3://``, ``gs://``, ``az://`` URLs to real ``obstore.MemoryStore``."""
    hub = MemoryBucketHub()

    def _from_url(url: str, **_: Any) -> MemoryStore:
        return hub.bucket(url)

    monkeypatch.setattr("reflake.core.storage.from_url", _from_url)
    monkeypatch.setattr("reflake.core.storage.from_url", _from_url)

    def install(
        objects: dict[str, bytes] | None = None,
        *,
        bucket: str = "s3://demo-bucket",
    ) -> MemoryBucketHub:
        for key, payload in (objects or {}).items():
            full = key if "://" in key else f"{bucket.rstrip('/')}/{key.lstrip('/')}"
            hub.put(full, payload)
        return hub

    return install


@pytest.fixture
def s3_repo_root() -> Generator[str, None, None]:
    """Live object-store integration fixture (MiniStack, MinIO, AWS S3, R2, GCS)."""
    explicit_uri = os.getenv("REFLAKE_IT_URI")
    endpoint = os.getenv("REFLAKE_IT_ENDPOINT") or os.getenv(
        "REFLAKE_MINISTACK_ENDPOINT"
    )
    if not explicit_uri and not endpoint:
        pytest.skip(
            "Set REFLAKE_IT_URI or REFLAKE_MINISTACK_ENDPOINT to run integration tests"
        )

    from reflake.core.storage import split_remote_uri

    if explicit_uri:
        root_uri, base_prefix = split_remote_uri(explicit_uri)
        prefix = f"{base_prefix.rstrip('/')}/{uuid4().hex}".lstrip("/")
    else:
        bucket = os.getenv("REFLAKE_MINISTACK_BUCKET", "reflake-it")
        root_uri = f"s3://{bucket}"
        prefix = f"repos/{uuid4().hex}"
    uri = f"{root_uri}/{prefix}"

    opts: dict[str, Any] = {}
    if endpoint:
        opts["endpoint"] = endpoint
        opts["allow_http"] = endpoint.startswith("http://")
    try:
        store = from_url(root_uri, **opts)
        list(obstore.list(store, prefix=prefix))
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"Object-store integration endpoint unavailable: {exc}")
    try:
        yield uri
    finally:
        keys = [
            str(meta["path"])
            for chunk in obstore.list(store, prefix=prefix)
            for meta in chunk
        ]
        if keys:
            obstore.delete(store, keys)


def head_commit(
    capsys: pytest.CaptureFixture[str], repo_root: Path, *, uri: str | None = None
) -> str:
    """Drain CLI output and return the current branch head commit id."""
    from reflake import open_repository

    capsys.readouterr()
    repo = open_repository(uri or str(repo_root), worktree=repo_root)
    head = repo.head_commit()
    assert head is not None
    return head
