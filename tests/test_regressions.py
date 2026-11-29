"""Regression tests: sort order, merge-aware ancestry, quoted names, endpoint wiring."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from obstore.store import MemoryStore

from reflake.cli import run_cli
from reflake.core import create_repository, open_repository, push
from reflake.core.config import ReflakeConfig


def _make_commit(repo, name: str, message: str) -> str:
    path = repo.root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"content-{name}")
    return repo.commit(message, [name])


def test_commit_with_earlier_sorting_path(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _make_commit(repo, "z.txt", "base")
    _make_commit(repo, "a.txt", "add a.txt")
    assert sorted(repo.resolve_entries("main")) == ["a.txt", "z.txt"]


def test_commit_with_nested_earlier_sorting_paths(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _make_commit(repo, "t/top.txt", "base")

    (tmp_path / "a" / "deep.txt").parent.mkdir(parents=True)
    (tmp_path / "a" / "deep.txt").write_text("deep")
    (tmp_path / "b_first.txt").write_text("b")
    repo.commit("nested adds", ["a/deep.txt", "b_first.txt"])
    assert sorted(repo.resolve_entries("main")) == [
        "a/deep.txt",
        "b_first.txt",
        "t/top.txt",
    ]


def test_cli_commit_with_earlier_sorting_path(tmp_path: Path, capsys) -> None:
    (tmp_path / "zeta.txt").write_text("zeta")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "base"]) == 0
    capsys.readouterr()

    (tmp_path / "alpha.txt").write_text("alpha")
    assert run_cli(["--repo", str(tmp_path), "commit", "-m", "alpha", "alpha.txt"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "--json", "list"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert sorted(item["path"] for item in payload) == ["alpha.txt", "zeta.txt"]


def _build_diverged_and_merged(repo):
    base = _make_commit(repo, "base.txt", "base")
    repo.branch("feature")
    repo.checkout("feature")
    feature_head = _make_commit(repo, "feat/feature.txt", "feature work")

    repo.checkout("main")
    main_head = _make_commit(repo, "main/main.txt", "main work")
    assert main_head != feature_head

    result = repo.merge("feature", "main")
    return base, feature_head, main_head, result.commit_id


def test_is_ancestor_traverses_merge_second_parent(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _, feature_head, _, merge_commit = _build_diverged_and_merged(repo)

    assert repo.refs.is_ancestor(
        ancestor_commit=feature_head, descendant_commit=merge_commit
    )
    assert not repo.refs.is_ancestor(
        ancestor_commit=merge_commit, descendant_commit=feature_head
    )


def test_fast_forward_onto_merge_commit_after_merge(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _, _, _, merge_commit = _build_diverged_and_merged(repo)
    assert repo.fast_forward_branch("feature", merge_commit, operation="test")


def test_push_after_merge_transfers_merged_lineage(
    tmp_path: Path, memory_remote
) -> None:
    memory_remote()
    remote = "s3://demo-bucket/repos/merge-push"

    repo_root = tmp_path / "repo"
    repo_root.mkdir()
    repo = create_repository(repo_root)
    _, _, _, merge_commit = _build_diverged_and_merged(repo)

    result = push(repo, remote)
    assert result.updated

    remote_repo = open_repository(remote, worktree=repo.root)
    for commit in repo.log("main"):
        assert remote_repo.store.object_exists("commit", commit.id), commit.id
    remote_state = remote_repo.store.read_branch_ref("main")
    assert remote_state is not None and remote_state.commit_id == merge_commit


def test_quoted_filename_round_trip(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    weird = 'weird"name.txt'
    _make_commit(repo, "z.txt", "base")
    _make_commit(repo, weird, "add quoted")

    entry = repo.resolve_entry("main", weird)
    assert entry is not None and entry.path == weird
    assert repo.cat("main", weird) == f"content-{weird}".encode()


def test_three_way_merge_output_stays_sorted_at_both_ends(tmp_path: Path) -> None:
    repo = create_repository(tmp_path)
    _make_commit(repo, "m/mid.txt", "base")
    repo.branch("theirs")
    repo.checkout("theirs")
    _make_commit(repo, "a/a_first.txt", "theirs adds low path")

    repo.checkout("main")
    _make_commit(repo, "z/z_last.txt", "ours adds high path")

    result = repo.merge("theirs", "main")
    assert sorted(repo.resolve_entries("main")) == [
        "a/a_first.txt",
        "m/mid.txt",
        "z/z_last.txt",
    ]
    assert result.commit_id


def test_endpoint_url_from_config_reaches_obstore(tmp_path: Path, monkeypatch) -> None:
    captured: list[tuple[str, dict[str, Any]]] = []
    mem = MemoryStore()

    def recording_from_url(url: str, **kwargs: Any) -> MemoryStore:
        captured.append((url, kwargs))
        return mem

    monkeypatch.setattr("reflake.core.storage.from_url", recording_from_url)

    (tmp_path / ".reflake").mkdir(parents=True)
    ReflakeConfig(
        remote_url="s3://demo-bucket/prefix",
        endpoint_url="http://127.0.0.1:4566",
    ).save(tmp_path)

    open_repository(tmp_path)
    assert captured
    url, kwargs = captured[-1]
    assert url == "s3://demo-bucket"
    assert kwargs.get("endpoint") == "http://127.0.0.1:4566"
    assert kwargs.get("client_options") == {"allow_http": True}
    assert "allow_http" not in kwargs


def test_real_obstore_s3_http_endpoint_cas_and_clone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise unmocked ``obstore.store.from_url('s3://...')`` over loopback HTTP."""
    import hashlib
    import socket
    import threading
    import urllib.parse
    import xml.etree.ElementTree as ET
    from email.utils import formatdate
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from conftest import _ensure_s3_bucket

    # Verify raw loopback TCP is reachable (some sandboxes block loopback connect).
    probe_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe_srv.bind(("127.0.0.1", 0))
        probe_srv.listen(1)
        probe_cli = socket.create_connection(probe_srv.getsockname(), timeout=1)
        probe_cli.close()
    except OSError as exc:
        pytest.skip(f"Loopback TCP blocked in sandbox: {exc}")
    finally:
        probe_srv.close()

    buckets: dict[str, dict[str, tuple[bytes, str]]] = {}
    lock = threading.Lock()

    class _MiniS3Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def _split_bucket_key(self) -> tuple[str, str, dict[str, list[str]]]:
            parsed = urllib.parse.urlsplit(self.path)
            parts = urllib.parse.unquote(parsed.path).lstrip("/").split("/", 1)
            bucket = parts[0]
            key = parts[1] if len(parts) > 1 else ""
            return bucket, key, urllib.parse.parse_qs(parsed.query)

        def do_PUT(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length else b""
            bucket, key, _ = self._split_bucket_key()
            with lock:
                if not key:
                    if bucket in buckets:
                        self.send_response(409)
                        self.end_headers()
                        return
                    buckets[bucket] = {}
                    self.send_response(200)
                    self.end_headers()
                    return
                store = buckets.setdefault(bucket, {})
                if self.headers.get("If-None-Match") == "*" and key in store:
                    self.send_response(412)
                    self.end_headers()
                    return
                if_match = self.headers.get("If-Match")
                if if_match is not None:
                    cur = store.get(key)
                    if cur is None or cur[1].strip('"') != if_match.strip('"'):
                        self.send_response(412)
                        self.end_headers()
                        return
                copy_src = self.headers.get("x-amz-copy-source")
                if copy_src:
                    src_b, src_k = urllib.parse.unquote(copy_src).lstrip("/").split(
                        "/", 1
                    )
                    body = buckets[src_b][src_k][0]
                etag = f'"{hashlib.md5(body).hexdigest()}"'
                store[key] = (body, etag)
            self.send_response(200)
            self.send_header("ETag", etag)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_HEAD(self) -> None:
            bucket, key, _ = self._split_bucket_key()
            with lock:
                item = buckets.get(bucket, {}).get(key)
            if item is None:
                self.send_response(404)
                self.end_headers()
                return
            body, etag = item
            self.send_response(200)
            self.send_header("ETag", etag)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Last-Modified", formatdate(usegmt=True))
            self.end_headers()

        def do_GET(self) -> None:
            bucket, key, query = self._split_bucket_key()
            if not key and "list-type" in query:
                prefix = query.get("prefix", [""])[0]
                with lock:
                    items = sorted(
                        (k, v)
                        for k, v in buckets.get(bucket, {}).items()
                        if k.startswith(prefix)
                    )
                ns = "http://s3.amazonaws.com/doc/2006-03-01/"
                root = ET.Element("ListBucketResult", xmlns=ns)
                ET.SubElement(root, "IsTruncated").text = "false"
                for k, (b, etag) in items:
                    c = ET.SubElement(root, "Contents")
                    ET.SubElement(c, "Key").text = k
                    ET.SubElement(c, "Size").text = str(len(b))
                    ET.SubElement(c, "ETag").text = etag
                    ET.SubElement(c, "LastModified").text = "2026-01-01T00:00:00.000Z"
                payload = ET.tostring(root, encoding="utf-8", xml_declaration=True)
                self.send_response(200)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            with lock:
                item = buckets.get(bucket, {}).get(key)
            if item is None:
                self.send_response(404)
                self.end_headers()
                return
            body, etag = item
            total_len = len(body)
            rng = self.headers.get("Range")
            status = 200
            content_range: str | None = None
            if rng and rng.startswith("bytes="):
                start_s, end_s = rng.removeprefix("bytes=").split("-", 1)
                start = int(start_s)
                end = min(int(end_s) if end_s else total_len - 1, total_len - 1)
                body = body[start : end + 1]
                status = 206
                content_range = f"bytes {start}-{end}/{total_len}"
            self.send_response(status)
            self.send_header("ETag", etag)
            if content_range is not None:
                self.send_header("Content-Range", content_range)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Last-Modified", formatdate(usegmt=True))
            self.end_headers()
            self.wfile.write(body)

        def do_DELETE(self) -> None:
            bucket, key, _ = self._split_bucket_key()
            with lock:
                buckets.get(bucket, {}).pop(key, None)
            self.send_response(204)
            self.end_headers()

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            bucket, _, _ = self._split_bucket_key()
            tree = ET.fromstring(raw)
            deleted: list[str] = []
            with lock:
                store = buckets.get(bucket, {})
                for elem in tree.iter():
                    if elem.tag.endswith("Key") and elem.text:
                        store.pop(elem.text, None)
                        deleted.append(elem.text)
            ns = "http://s3.amazonaws.com/doc/2006-03-01/"
            res_el = ET.Element("DeleteResult", xmlns=ns)
            for k in deleted:
                d = ET.SubElement(res_el, "Deleted")
                ET.SubElement(d, "Key").text = k
            resp = ET.tostring(res_el, encoding="utf-8", xml_declaration=True)
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")

    server = ThreadingHTTPServer(("127.0.0.1", 0), _MiniS3Handler)
    endpoint = f"http://127.0.0.1:{server.server_address[1]}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        _ensure_s3_bucket("s3://loopback-it", endpoint)
        _ensure_s3_bucket("s3://loopback-it", endpoint)  # 409 idempotent

        wt = tmp_path / "wt"
        wt.mkdir()
        (wt / "hello.txt").write_text("wire-verified")
        uri = "s3://loopback-it/repo"
        repo = open_repository(
            uri, worktree=wt, client_root=tmp_path / "cs", endpoint_url=endpoint
        )
        assert repo.check_cas() is True
        c1 = repo.commit("initial")
        (wt / "hello.txt").write_text("wire-verified-v2")
        c2 = repo.commit("second")
        assert c2 != c1

        clone_dir = tmp_path / "cloned"
        assert run_cli(["clone", uri, str(clone_dir), "--endpoint", endpoint]) == 0
        cloned = open_repository(clone_dir)
        assert cloned.cat("main", "hello.txt") == b"wire-verified-v2"
    finally:
        server.shutdown()
        server.server_close()
