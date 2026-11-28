"""Path normalization and ReflakeURI security hardening."""

from __future__ import annotations

from pathlib import Path

import pytest

from reflake.core.utils import normalize_repository_path
from reflake.core.vfs import ReflakeFileSystem, ReflakeURI, _validate_uri_component


class TestNormalizeRepositoryPath:
    def test_normal_path(self) -> None:
        assert normalize_repository_path("foo/bar") == "foo/bar"

    def test_rejects_leading_slash(self) -> None:
        with pytest.raises(ValueError, match="cannot be absolute"):
            normalize_repository_path("/foo/bar/")

    def test_strips_trailing_slashes(self) -> None:
        assert normalize_repository_path("foo/bar/") == "foo/bar"

    def test_strips_whitespace(self) -> None:
        assert normalize_repository_path("  foo/bar  ") == "foo/bar"

    def test_rejects_empty(self) -> None:
        with pytest.raises(ValueError, match="cannot be empty"):
            normalize_repository_path("")

    def test_rejects_only_whitespace(self) -> None:
        with pytest.raises(ValueError, match="cannot be empty"):
            normalize_repository_path("  ")

    def test_rejects_dot_and_traversal(self) -> None:
        for bad in (".", "..", "../foo", "foo/../bar", "foo/.."):
            with pytest.raises(ValueError, match="cannot traverse"):
                normalize_repository_path(bad)

    def test_rejects_absolute_path(self) -> None:
        with pytest.raises(ValueError, match="cannot be absolute"):
            normalize_repository_path("/etc/passwd")

    def test_rejects_null_byte(self) -> None:
        with pytest.raises(ValueError, match="null bytes"):
            normalize_repository_path("foo\x00bar")

    def test_rejects_control_characters(self) -> None:
        for bad in ("foo\nbar", "foo\tbar"):
            with pytest.raises(ValueError, match="control characters"):
                normalize_repository_path(bad)

    def test_rejects_empty_components(self) -> None:
        with pytest.raises(ValueError, match="empty components"):
            normalize_repository_path("foo//bar")

    def test_single_and_nested(self) -> None:
        assert normalize_repository_path("file.txt") == "file.txt"
        assert normalize_repository_path("a/b/c/d.txt") == "a/b/c/d.txt"


class TestReflakeURIValidation:
    def test_valid_uri(self) -> None:
        fs = ReflakeFileSystem()
        uri = fs._parse_uri("reflake://ds@main/path/to/file.txt")
        assert uri == ReflakeURI(
            dataset="ds", ref="main", logical_path="path/to/file.txt"
        )

    def test_empty_path_allowed(self) -> None:
        fs = ReflakeFileSystem()
        assert fs._parse_uri("reflake://ds@main", allow_empty_path=True) == ReflakeURI(
            dataset="ds", ref="main", logical_path=""
        )
        assert fs._parse_uri("reflake://ds@main/", allow_empty_path=True) == ReflakeURI(
            dataset="ds", ref="main", logical_path=""
        )

    def test_rejects_malformed_uris(self) -> None:
        fs = ReflakeFileSystem()
        with pytest.raises(ValueError, match="cannot be empty"):
            fs._parse_uri("")
        with pytest.raises(ValueError, match="must include a ref"):
            fs._parse_uri("reflake://ds")
        with pytest.raises(ValueError, match="dataset"):
            fs._parse_uri("reflake://@main/path")
        with pytest.raises(ValueError, match="cannot be empty"):
            fs._parse_uri("reflake://ds@/path")
        with pytest.raises(ValueError, match="logical file path"):
            fs._parse_uri("reflake://ds@main")
        with pytest.raises(ValueError, match="dataset"):
            fs._parse_uri("reflake://ds/sub@main/path")
        with pytest.raises(ValueError, match="dataset"):
            fs._parse_uri("reflake://..@main/path")
        with pytest.raises(ValueError, match="dataset"):
            fs._parse_uri("reflake://.@main/path")
        with pytest.raises(ValueError, match="invalid"):
            fs._parse_uri("reflake://ds@../path")
        with pytest.raises(ValueError, match="cannot traverse"):
            fs._parse_uri("reflake://ds@main/../etc/passwd")
        with pytest.raises(ValueError, match="null bytes"):
            fs._parse_uri("reflake://ds\x00@main/path")
        with pytest.raises(ValueError, match="null bytes"):
            fs._parse_uri("reflake://ds@ma\x00in/path")
        with pytest.raises(ValueError, match="control characters"):
            fs._parse_uri("reflake://ds\n@main/path")
        with pytest.raises(ValueError, match="empty components"):
            fs._parse_uri("reflake://ds@main/foo//bar")

    def test_strips_logical_path_prefix_slash(self) -> None:
        fs = ReflakeFileSystem()
        assert fs._parse_uri("reflake://ds@main//foo/bar").logical_path == "foo/bar"


class TestValidateURIComponent:
    def test_valid_and_invalid(self) -> None:
        _validate_uri_component("hello", "test")
        with pytest.raises(ValueError, match="null bytes"):
            _validate_uri_component("bad\x00", "test")
        with pytest.raises(ValueError, match="control characters"):
            _validate_uri_component("bad\n", "test")
        with pytest.raises(ValueError, match="control characters"):
            _validate_uri_component("bad\r", "test")


class TestReflakeFileSystemSecurity:
    def test_exists_info_ls_on_bad_uri(self) -> None:
        fs = ReflakeFileSystem()
        assert fs.exists("reflake://ds@main/../etc") is False
        with pytest.raises(ValueError, match="cannot traverse"):
            fs.info("reflake://ds@main/../etc")
        with pytest.raises(ValueError, match="cannot traverse"):
            fs.ls("reflake://ds@main/../etc")

    def test_dataset_root_isolation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fs = ReflakeFileSystem(dataset_roots={"safe": "/tmp"})
        assert Path(fs.dataset_roots["safe"]).resolve() == Path("/tmp").resolve()

        unregistered = ReflakeFileSystem()
        with pytest.raises(FileNotFoundError, match="Unknown Reflake dataset"):
            unregistered._repository("nonexistent_dataset")

        (tmp_path / "my_local_folder").mkdir()
        monkeypatch.chdir(tmp_path)
        with pytest.raises(FileNotFoundError, match="Unknown Reflake dataset"):
            unregistered._repository("my_local_folder")

        for bad in ("a/b", "..", "."):
            with pytest.raises(ValueError, match="dataset"):
                unregistered._repository(bad)
        with pytest.raises(ValueError, match="null bytes"):
            unregistered._repository("bad\x00")
