"""Read-only fsspec virtual filesystem (``reflake://<dataset>@<ref>/<path>``)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import msgspec

from .models import KIND_TREE, Entry, ReflakeError
from .utils import (
    normalize_repository_path,
    parse_ref_spec,
    require_extra,
    validate_no_binary,
)

try:
    fsspec = require_extra("fsspec", extra="vfs", feature="reflake:// VFS")
    from fsspec.spec import AbstractFileSystem
except ModuleNotFoundError as exc:  # pragma: no cover
    raise ReflakeError(str(exc)) from exc

from .repository import ReflakeRepository, open_repository
from .storage import (
    is_remote_uri,
    open_source_reader,
    open_source_uri,
    split_remote_uri,
)


@dataclass(frozen=True)
class ReflakeURI:
    dataset: str
    ref: str
    logical_path: str


@dataclass(frozen=True)
class _Resolved:
    uri: ReflakeURI
    repo: ReflakeRepository
    commit_id: str
    entry: Entry | None


def _validate_uri_component(component: str, name: str) -> None:
    validate_no_binary(component, context=f"Reflake URI {name}")


def _load_catalog(
    catalog: str | Path | None, *, endpoint_url: str | None = None
) -> dict[str, tuple[str | Path, dict[str, Any]]]:
    source = str(catalog) if catalog is not None else os.environ.get("REFLAKE_CATALOG")
    if not source:
        return {}
    with open_source_uri(source, endpoint_url=endpoint_url) as handle:
        raw = msgspec.json.decode(handle.read())
    if not isinstance(raw, dict):
        raise ValueError("Reflake catalog must be a JSON object")
    mapping = raw.get("datasets", raw) if "datasets" in raw else raw
    if not isinstance(mapping, dict):
        raise ValueError("Reflake catalog 'datasets' must be a JSON object")
    entries: dict[str, tuple[str | Path, dict[str, Any]]] = {}
    for name, value in mapping.items():
        if isinstance(value, str):
            entries[str(name)] = (value, {})
        elif isinstance(value, dict) and isinstance(value.get("uri"), str):
            opts = {k: v for k, v in value.items() if k != "uri"}
            entries[str(name)] = (value["uri"], opts)
        else:
            raise ValueError(f"Invalid catalog entry for dataset '{name}'")
    return entries


class ReflakeFileSystem(AbstractFileSystem):
    protocol = "reflake"
    cachable = False

    def __init__(
        self,
        *,
        dataset_roots: dict[str, str | Path | ReflakeRepository] | None = None,
        endpoint_url: str | None = None,
        storage_options: dict[str, Any] | None = None,
        catalog: str | Path | None = None,
        **kwargs: object,
    ) -> None:
        super().__init__(**kwargs)
        self.endpoint_url = endpoint_url
        self.storage_options = dict(storage_options or {})
        self.dataset_roots: dict[str, str | Path | ReflakeRepository] = {}
        self._dataset_options: dict[str, dict[str, Any]] = {}
        self._repositories: dict[str, ReflakeRepository] = {}

        for name, (root, opts) in _load_catalog(
            catalog, endpoint_url=endpoint_url
        ).items():
            self.dataset_roots[name] = (
                root
                if isinstance(root, str) and is_remote_uri(root)
                else Path(root).resolve()
            )
            self._dataset_options[name] = opts

        for name, root in (dataset_roots or {}).items():
            if isinstance(root, ReflakeRepository):
                self.dataset_roots[name] = root
                self._repositories[name] = root
            elif isinstance(root, str) and is_remote_uri(root):
                self.dataset_roots[name] = root
            else:
                self.dataset_roots[name] = Path(root).resolve()

    def resolve_uri(self, path: str) -> str:
        """Pin a mutable ``reflake://dataset@ref/path`` URI to its commit id."""
        uri = self._parse_uri(path, allow_empty_path=True)
        repo = self._repository(uri.dataset)
        commit_id = repo.resolve_ref(uri.ref)
        if uri.logical_path:
            return f"reflake://{uri.dataset}@{commit_id}/{uri.logical_path}"
        return f"reflake://{uri.dataset}@{commit_id}"

    @classmethod
    def _strip_protocol(cls, path: str) -> str:
        return path

    def _open(  # type: ignore[bad-override]
        self,
        path: str,
        mode: str = "rb",
        block_size: int | None = None,
        **kwargs: object,
    ) -> Any:
        if mode != "rb":
            raise NotImplementedError(
                "ReflakeFileSystem supports read-only binary mode only"
            )
        resolved = self._resolve(path, require_file=True)
        entry = resolved.entry
        assert entry is not None
        if entry.blob_hash is not None:
            return resolved.repo.store.open_blob_reader(entry.blob_hash)
        if entry.source_uri is not None:
            return open_source_reader(
                entry.source_uri, endpoint_url=resolved.repo.entries._endpoint()
            )
        raise FileNotFoundError(
            "Entry has no canonical blob hash and no readable source URI"
        )

    def modified(self, path: str, **kwargs: object) -> datetime:
        resolved = self._resolve(path)
        try:
            return datetime.fromisoformat(
                resolved.repo.read_commit(resolved.commit_id).created_at
            )
        except ValueError:
            return datetime.fromtimestamp(0)

    def exists(self, path: str, **kwargs: object) -> bool:
        try:
            self.info(path)
            return True
        except (FileNotFoundError, ValueError):
            return False

    def isdir(self, path: str, **kwargs: object) -> bool:
        try:
            return self.info(path)["type"] == "directory"
        except (FileNotFoundError, ValueError):
            return False

    def info(self, path: str, **kwargs: object) -> dict[str, object]:
        resolved = self._resolve(path)
        base: dict[str, object] = {
            "name": path,
            "commit": resolved.commit_id,
            "dataset": resolved.uri.dataset,
        }
        if resolved.entry is not None:
            return {
                **base,
                "type": "file",
                "size": resolved.entry.size,
                "hash": resolved.entry.hash,
                "identity_mode": resolved.entry.identity_mode,
            }
        return {**base, "type": "directory", "size": 0}

    def ls(
        self, path: str, detail: bool = True, **kwargs: object
    ) -> list[dict[str, object] | str]:
        uri = self._parse_uri(path, allow_empty_path=True)
        if any(char in uri.logical_path for char in "*?["):
            return self.glob(
                f"reflake://{uri.dataset}@{uri.ref}/{uri.logical_path}", detail=detail
            )
        repo = self._repository(uri.dataset)
        commit_id = repo.resolve_ref(uri.ref)
        tree_hash = repo.read_commit(commit_id).tree
        entries = repo.store.list_dir(tree_hash, uri.logical_path)
        if entries is None:
            raise FileNotFoundError(path)

        children: list[dict[str, object]] = []
        for entry in entries:
            as_uri = f"reflake://{uri.dataset}@{uri.ref}/{entry.path}"
            if entry.kind == KIND_TREE:
                item: dict[str, object] = {
                    "type": "directory",
                    "size": 0,
                    "hash": None,
                    "identity_mode": None,
                }
            else:
                item = {
                    "type": "file",
                    "size": entry.size,
                    "hash": entry.hash,
                    "identity_mode": entry.identity_mode,
                }
            children.append({"name": as_uri, "commit": commit_id, **item})

        if detail:
            return children  # type: ignore[return-value]
        return [str(item["name"]) for item in children]

    def _resolve(self, path: str, *, require_file: bool = False) -> _Resolved:
        uri = self._parse_uri(path, allow_empty_path=not require_file)
        repo = self._repository(uri.dataset)
        commit_id = repo.resolve_ref(uri.ref)
        entry = (
            repo.resolve_entry(uri.ref, uri.logical_path, commit_id=commit_id)
            if uri.logical_path
            else None
        )
        if entry is not None:
            return _Resolved(uri=uri, repo=repo, commit_id=commit_id, entry=entry)
        if require_file:
            raise FileNotFoundError(path)
        if not uri.logical_path:
            return _Resolved(uri=uri, repo=repo, commit_id=commit_id, entry=None)
        tree = repo.read_commit(commit_id).tree
        if repo.store.list_dir(tree, uri.logical_path) is not None:
            return _Resolved(uri=uri, repo=repo, commit_id=commit_id, entry=None)
        raise FileNotFoundError(path)

    def _repository(self, dataset: str) -> ReflakeRepository:
        if dataset in self._repositories:
            return self._repositories[dataset]
        if dataset not in self.dataset_roots:
            _validate_uri_component(dataset, "dataset")
            if is_remote_uri(dataset):
                root_uri, raw_prefix = split_remote_uri(dataset)
                clean_prefix = (
                    normalize_repository_path(raw_prefix) if raw_prefix else ""
                )
                canonical = f"{root_uri}/{clean_prefix}" if clean_prefix else root_uri
                if canonical in self._repositories:
                    return self._repositories[canonical]
                opts = dict(self.storage_options)
                endpoint = opts.pop("endpoint_url", self.endpoint_url)
                repo = open_repository(
                    canonical, endpoint_url=endpoint, must_exist=True, **opts
                )
                self._repositories[canonical] = repo
                self._repositories[dataset] = repo
                return repo
            if "/" in dataset or dataset in (".", ".."):
                raise ValueError("Reflake URI dataset cannot contain path separators")
            raise FileNotFoundError(f"Unknown Reflake dataset: {dataset}")
        root = self.dataset_roots[dataset]
        assert not isinstance(root, ReflakeRepository)
        opts = {**self.storage_options, **self._dataset_options.get(dataset, {})}
        endpoint = opts.pop("endpoint_url", self.endpoint_url)
        repo = open_repository(root, endpoint_url=endpoint, **opts)
        self._repositories[dataset] = repo
        return repo

    def _parse_uri(self, path: str, *, allow_empty_path: bool = False) -> ReflakeURI:
        stripped = path.removeprefix("reflake://")
        if not stripped:
            raise ValueError("Reflake URI cannot be empty")
        if "@" not in stripped:
            raise ValueError(
                "Reflake URI must include a ref: reflake://<dataset>@<ref>/<path>"
            )
        if is_remote_uri(stripped):
            dataset_raw, remainder = stripped.rsplit("@", maxsplit=1)
            _validate_uri_component(dataset_raw, "dataset")
            root_uri, raw_prefix = split_remote_uri(dataset_raw)
            clean_prefix = normalize_repository_path(raw_prefix) if raw_prefix else ""
            dataset = f"{root_uri}/{clean_prefix}" if clean_prefix else root_uri
        else:
            dataset, remainder = stripped.split("@", maxsplit=1)
            _validate_uri_component(dataset, "dataset")
            if not dataset or "/" in dataset or dataset in (".", ".."):
                raise ValueError(f"Invalid Reflake URI dataset: {dataset!r}")

        ref_raw, _, logical_path = remainder.partition("/")
        ref = unquote(ref_raw)
        _validate_uri_component(ref, "ref")
        parse_ref_spec(ref)

        logical_path = unquote(logical_path).strip("/")
        if logical_path:
            logical_path = normalize_repository_path(logical_path)
        elif not allow_empty_path:
            raise ValueError("Reflake URI must include a logical file path")
        return ReflakeURI(dataset=dataset, ref=ref, logical_path=logical_path)


fsspec.register_implementation("reflake", ReflakeFileSystem)
