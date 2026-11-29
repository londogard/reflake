"""Shared pytest fixtures backed by real ``obstore.store.MemoryStore``."""

from __future__ import annotations

import hashlib
import hmac
import os
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Generator
from datetime import UTC, datetime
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


def _ensure_s3_bucket(root_uri: str, endpoint: str) -> None:
    """Create *root_uri*'s bucket via SigV4 ``PUT /{bucket}`` on HTTP emulators."""
    parsed_root = urllib.parse.urlparse(root_uri)
    if parsed_root.scheme.lower() != "s3" or not parsed_root.netloc:
        return
    bucket = parsed_root.netloc
    parsed_ep = urllib.parse.urlparse(endpoint.rstrip("/"))
    host = parsed_ep.netloc
    base_path = parsed_ep.path.rstrip("/")
    canonical_uri = f"{base_path}/{bucket}"
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "test")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
    region = os.getenv("AWS_DEFAULT_REGION") or os.getenv("AWS_REGION") or "us-east-1"

    now = datetime.now(UTC)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    datestamp = now.strftime("%Y%m%d")
    empty_sha = hashlib.sha256(b"").hexdigest()
    canonical_headers = (
        f"host:{host}\nx-amz-content-sha256:{empty_sha}\nx-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = (
        f"PUT\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{empty_sha}"
    )
    scope = f"{datestamp}/{region}/s3/aws4_request"
    string_to_sign = (
        "AWS4-HMAC-SHA256\n"
        f"{amz_date}\n"
        f"{scope}\n"
        f"{hashlib.sha256(canonical_request.encode()).hexdigest()}"
    )

    def _sign(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    signing_key = _sign(
        _sign(_sign(_sign(f"AWS4{secret_key}".encode(), datestamp), region), "s3"),
        "aws4_request",
    )
    signature = hmac.new(
        signing_key, string_to_sign.encode(), hashlib.sha256
    ).hexdigest()
    auth = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    req = urllib.request.Request(
        f"{endpoint.rstrip('/')}/{bucket}",
        data=b"",
        method="PUT",
        headers={
            "Authorization": auth,
            "x-amz-date": amz_date,
            "x-amz-content-sha256": empty_sha,
        },
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10):
            pass
    except urllib.error.HTTPError as err:
        if err.code != 409:
            raise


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

    from reflake.core.storage import _endpoint_options, split_remote_uri

    if explicit_uri:
        root_uri, base_prefix = split_remote_uri(explicit_uri)
        prefix = f"{base_prefix.rstrip('/')}/{uuid4().hex}".lstrip("/")
    else:
        bucket = os.getenv("REFLAKE_MINISTACK_BUCKET", "reflake-it")
        root_uri = f"s3://{bucket}"
        prefix = f"repos/{uuid4().hex}"
    uri = f"{root_uri}/{prefix}"

    strict = os.getenv("REFLAKE_IT_STRICT") == "1"
    opts = _endpoint_options(root_uri, endpoint, {})
    try:
        if endpoint and endpoint.startswith("http://"):
            _ensure_s3_bucket(root_uri, endpoint)
        store = from_url(root_uri, **opts)
        list(obstore.list(store, prefix=prefix))
    except Exception as exc:  # noqa: BLE001
        if strict:
            raise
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
