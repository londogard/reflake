"""Configuration (``config.json``) & shared repository policy (``repo.json``)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from reflake.cli import run_cli
from reflake.core import open_repository
from reflake.core.config import (
    CURRENT_FORMAT_VERSION,
    DEFAULT_GC_GRACE_SECONDS,
    ReflakeConfig,
    RepoFormat,
)
from reflake.core.repository import ReflakeRepository, init_repository


def test_init_creates_config_and_repo_format(tmp_path: Path, capsys) -> None:
    (tmp_path / "test.txt").write_text("data")
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()

    config = ReflakeConfig.load(tmp_path)
    assert config is not None
    assert config.backend == "local"
    assert config.gc_grace_seconds == DEFAULT_GC_GRACE_SECONDS

    fmt = RepoFormat.parse((tmp_path / ".reflake" / "repo.json").read_bytes())
    assert fmt.default_branch == "main"
    assert fmt.identity == "content"
    assert fmt.format_version == CURRENT_FORMAT_VERSION


def test_init_with_remote_url_saves_config(
    tmp_path: Path, memory_remote, capsys
) -> None:
    memory_remote()
    repo_dir = tmp_path / "repo"
    assert (
        run_cli(
            [
                "--repo",
                str(repo_dir),
                "init",
                "--remote",
                "s3://demo-bucket/datasets/my-repo",
                "--endpoint",
                "http://localhost:9000",
            ]
        )
        == 0
    )
    capsys.readouterr()

    config = ReflakeConfig.load(repo_dir)
    assert config is not None
    assert config.backend == "remote"
    assert config.remote_url == "s3://demo-bucket/datasets/my-repo"
    assert config.endpoint_url == "http://localhost:9000"


def test_config_list_and_set_via_cli(tmp_path: Path, capsys) -> None:
    assert run_cli(["--repo", str(tmp_path), "init"]) == 0
    capsys.readouterr()

    assert run_cli(["--repo", str(tmp_path), "--json", "config", "list"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["default_branch"] == "main"
    assert payload["identity"] == "content"
    assert payload["remote_url"] is None

    assert (
        run_cli(["--repo", str(tmp_path), "config", "set", "default_branch", "develop"])
        == 0
    )
    assert "default_branch = develop" in capsys.readouterr().out

    assert (
        run_cli(["--repo", str(tmp_path), "config", "set", "identity", "pointer"]) == 0
    )
    capsys.readouterr()

    assert (
        run_cli(["--repo", str(tmp_path), "config", "set", "gc_grace_seconds", "3600"])
        == 0
    )
    capsys.readouterr()

    loaded_cfg = ReflakeConfig.load(tmp_path)
    assert loaded_cfg is not None
    assert loaded_cfg.gc_grace_seconds == 3600

    reopened = open_repository(tmp_path)
    assert reopened.repo_format is not None
    assert reopened.repo_format.default_branch == "develop"
    assert reopened.identity_mode == "pointer"


def test_config_and_format_reject_invalid_values() -> None:
    with pytest.raises(ValueError, match="identity"):
        RepoFormat(identity="invalid")
    with pytest.raises(ValueError, match="newer"):
        RepoFormat(format_version=CURRENT_FORMAT_VERSION + 1)
    with pytest.raises(ValueError, match="no longer supported"):
        RepoFormat(format_version=1)
    with pytest.raises(ValueError, match="gc_grace_seconds"):
        ReflakeConfig(gc_grace_seconds=-1)
    with pytest.raises(ValueError, match="remote_url"):
        ReflakeConfig(remote_url="/not/a/uri")


def test_repo_rejects_unsupported_format_version(tmp_path: Path) -> None:
    init_repository(tmp_path)
    fmt_path = tmp_path / ".reflake" / "repo.json"
    data = json.loads(fmt_path.read_text("utf-8"))
    data["format_version"] = CURRENT_FORMAT_VERSION + 1
    fmt_path.write_text(json.dumps(data), "utf-8")

    with pytest.raises(ValueError, match="newer"):
        ReflakeRepository(tmp_path)


def test_config_save_and_load_roundtrip(tmp_path: Path) -> None:
    original = ReflakeConfig(
        remote_url="gs://bucket/prefix",
        endpoint_url="https://storage.example.com",
        gc_grace_seconds=3600,
    )
    original.save(tmp_path)
    assert ReflakeConfig.load(tmp_path) == original
