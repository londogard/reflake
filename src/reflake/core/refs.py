"""Flat branch/tag ref management, commit DAG reads, and CAS updates."""

from __future__ import annotations

from collections import OrderedDict
from datetime import UTC, datetime, timedelta
from typing import Any

import msgspec

from .config import LocalClientState
from .models import (
    BranchRefState,
    CommitObject,
    ConflictError,
    IntegrityError,
    NotFoundError,
)
from .storage import ObjectStore
from .utils import (
    GenerationProvider,
    commit_content_id,
    is_ancestor_commit,
    parse_ref_spec,
    validate_branch_name,
    validate_tag_name,
)


class _BoundedCache(OrderedDict[str, CommitObject]):
    def __init__(self, maxsize: int = 512) -> None:
        super().__init__()
        self._maxsize = maxsize

    def __getitem__(self, key: str) -> CommitObject:
        value = super().__getitem__(key)
        super().move_to_end(key)
        return value

    def __setitem__(self, key: str, value: CommitObject) -> None:
        if key in self:
            del self[key]
        super().__setitem__(key, value)
        if len(self) > self._maxsize:
            self.popitem(last=False)


class RefManager:
    """Owns flat branch/tag refs, commit reads, and their bounded LRU cache."""

    def __init__(
        self,
        *,
        store: ObjectStore,
        client_state: LocalClientState,
        default_branch: str = "main",
    ) -> None:
        self.store = store
        self.client_state = client_state
        self._commit_cache = _BoundedCache()
        self.client_state.ensure_current_branch(default_branch)

    def current_branch(self) -> str:
        return self.client_state.current_branch()

    def set_current_branch(self, branch: str) -> None:
        branch = validate_branch_name(branch)
        if self.store.read_branch_ref(branch) is None:
            raise NotFoundError(f"Unknown branch: {branch}")
        self.client_state.set_current_branch(branch)

    def ensure_branch_exists(self, branch: str) -> None:
        branch = validate_branch_name(branch)
        if self.store.read_branch_ref(branch) is None:
            self.store.compare_and_set_branch_ref(branch, None, expected_commit_id=None)

    def head_commit(self) -> str | None:
        state = self.store.read_branch_ref(self.current_branch())
        return state.commit_id if state else None

    def require_branch_state(
        self, branch: str, *, allow_unborn: bool = False
    ) -> BranchRefState:
        state = self.store.read_branch_ref(branch)
        if state is None:
            if allow_unborn:
                return BranchRefState(branch=branch, commit_id=None)
            raise NotFoundError(f"Unknown branch: {branch}")
        if not allow_unborn and state.commit_id is None:
            raise NotFoundError(f"Branch has no commits: {branch}")
        return state

    def branch(self, name: str, start_ref: str | None = None) -> str:
        name = validate_branch_name(name)
        if start_ref is None:
            head = self.head_commit()
            if head is None:
                raise NotFoundError(f"Branch has no commits: {self.current_branch()}")
            target = head
        else:
            target = self.resolve_ref(start_ref)
        existing = self.store.read_branch_ref(name)
        if existing is not None and existing.commit_id is not None:
            raise ValueError(f"Branch already exists: {name}")
        self.update_branch_ref(
            branch=name, commit_id=target, expected_commit_id=None, operation="branch"
        )
        return name

    def delete_branch(self, name: str) -> str:
        name = validate_branch_name(name)
        if name == self.current_branch():
            raise ValueError(
                f"Cannot delete the current branch '{name}'; switch away first"
            )
        state = self.store.read_branch_ref(name)
        if state is None or state.commit_id is None:
            raise NotFoundError(f"Unknown branch: {name}")
        self.update_branch_ref(
            branch=name,
            commit_id=None,
            expected_commit_id=state.commit_id,
            operation="branch delete",
        )
        return name

    def create_tag(self, name: str, target: str | None = None) -> str:
        name = validate_tag_name(name)
        if target is None:
            commit_id = self.head_commit()
            if commit_id is None:
                raise NotFoundError(f"Branch has no commits: {self.current_branch()}")
        else:
            commit_id = self.resolve_ref(target)
        if not self.store.create_tag_ref(name, commit_id):
            raise ValueError(f"Tag already exists: {name}")
        return commit_id

    def delete_tag(self, name: str) -> str:
        name = validate_tag_name(name)
        if self.store.read_tag_ref(name) is None:
            raise NotFoundError(f"Unknown tag: {name}")
        self.store.delete_tag_ref(name)
        return name

    def tags(self) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        for tag_name in sorted(self.store.iter_tags()):
            commit_id = self.store.read_tag_ref(tag_name)
            message = self.read_commit(commit_id).message if commit_id else None
            entries.append(
                {"tag": tag_name, "commit_id": commit_id, "message": message}
            )
        return entries

    def read_commit(self, commit_id: str) -> CommitObject:
        try:
            return self._commit_cache[commit_id]
        except KeyError:
            pass
        payload = self.store.read_commit_bytes(commit_id)
        if payload is None:
            raise NotFoundError(f"Unknown commit: {commit_id}")
        try:
            raw = msgspec.json.decode(payload)
        except (msgspec.DecodeError, ValueError) as exc:
            raise IntegrityError(f"Corrupt commit {commit_id}: invalid JSON") from exc
        if not isinstance(raw, dict):
            raise IntegrityError(f"Corrupt commit {commit_id}: expected JSON object")
        for required in ("message", "tree"):
            if required not in raw or not isinstance(raw[required], str):
                raise IntegrityError(
                    f"Corrupt commit {commit_id}: missing '{required}'"
                )
        raw_parents = raw.get("parents")
        if raw_parents is None:
            parent = raw.get("parent")
            parents = (str(parent),) if parent else ()
        elif isinstance(raw_parents, list):
            parents = tuple(str(p) for p in raw_parents)
        else:
            raise IntegrityError(f"Corrupt commit {commit_id}: invalid 'parents'")

        gen_raw = raw.get("generation")
        generation = int(gen_raw) if isinstance(gen_raw, int) else None
        raw_author = raw.get("author")
        if raw_author is not None and not isinstance(raw_author, str):
            raise IntegrityError(f"Corrupt commit {commit_id}: invalid 'author'")
        author = raw_author or None
        raw_meta = raw.get("metadata")
        metadata: dict[str, str] = {}
        if raw_meta is not None:
            if not isinstance(raw_meta, dict) or not all(
                isinstance(k, str) and isinstance(v, str) for k, v in raw_meta.items()
            ):
                raise IntegrityError(f"Corrupt commit {commit_id}: invalid 'metadata'")
            metadata = {k: v for k, v in sorted(raw_meta.items())}
        expected_id = commit_content_id(
            message=raw["message"],
            tree=raw["tree"],
            parents=parents,
            author=author,
            metadata=metadata or None,
        )
        if expected_id != commit_id:
            raise IntegrityError(
                f"Corrupt commit {commit_id}: content hash mismatch (got {expected_id})"
            )
        commit = CommitObject(
            id=commit_id,
            message=raw["message"],
            tree=raw["tree"],
            parents=parents,
            created_at=str(raw.get("created_at", "")),
            generation=generation,
            author=author,
            metadata=metadata,
        )
        self._commit_cache[commit_id] = commit
        return commit

    def cache_commit(self, commit: CommitObject) -> None:
        self._commit_cache[commit.id] = commit

    def clear_commit_cache(self) -> None:
        self._commit_cache.clear()

    def _read_commit_or_none(self, commit_id: str) -> CommitObject | None:
        try:
            return self.read_commit(commit_id)
        except NotFoundError:
            return None

    def generation_of(self, commit_id: str) -> int:
        return GenerationProvider(self._read_commit_or_none).of(commit_id)

    def create_retention(
        self,
        name: str,
        target: str | None = None,
        *,
        ttl_seconds: int | None = None,
    ) -> dict[str, Any]:
        name = validate_tag_name(name)
        if ttl_seconds is not None and ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        commit_id = self.head_commit() if target is None else self.resolve_ref(target)
        if commit_id is None:
            raise NotFoundError(f"Branch has no commits: {self.current_branch()}")
        now = datetime.now(UTC)
        expires_at = (
            (now + timedelta(seconds=ttl_seconds)).isoformat()
            if ttl_seconds is not None
            else None
        )
        record: dict[str, Any] = {
            "name": name,
            "commit_id": commit_id,
            "created_at": now.isoformat(),
            "expires_at": expires_at,
        }
        self.store.write_keep_ref(
            name, msgspec.json.encode(record, order="deterministic") + b"\n"
        )
        return record

    def delete_retention(self, name: str) -> str:
        name = validate_tag_name(name)
        if self.store.read_keep_ref(name) is None:
            raise NotFoundError(f"Unknown retention pin: {name}")
        self.store.delete_keep_ref(name)
        return name

    def retentions(self, *, include_expired: bool = False) -> list[dict[str, Any]]:
        now = datetime.now(UTC)
        items: list[dict[str, Any]] = []
        for name in sorted(self.store.iter_keep_refs()):
            raw = self.store.read_keep_ref(name)
            if raw is None:
                continue
            try:
                data = msgspec.json.decode(raw)
            except (msgspec.DecodeError, ValueError):
                continue
            if not isinstance(data, dict) or not isinstance(data.get("commit_id"), str):
                continue
            exp_raw = data.get("expires_at")
            expired = False
            if isinstance(exp_raw, str) and exp_raw:
                try:
                    expired = datetime.fromisoformat(exp_raw) <= now
                except ValueError:
                    expired = False
            if expired and not include_expired:
                continue
            items.append(
                {
                    "name": name,
                    "commit_id": data["commit_id"],
                    "created_at": data.get("created_at"),
                    "expires_at": exp_raw,
                    "expired": expired,
                }
            )
        return items

    def _resolve_base_ref(self, value: str) -> str:
        if value == "HEAD":
            head = self.head_commit()
            if head is None:
                raise NotFoundError(f"Branch has no commits: {self.current_branch()}")
            return head
        try:
            flat = validate_branch_name(value)
        except ValueError:
            flat = None
        if flat is not None:
            branch_state = self.store.read_branch_ref(flat)
            if branch_state is not None and branch_state.commit_id is not None:
                return branch_state.commit_id
            tag_commit = self.store.read_tag_ref(flat)
            if tag_commit is not None:
                return tag_commit
            if branch_state is not None:
                raise NotFoundError(f"Branch has no commits: {flat}")
        if self.store.object_exists("commit", value):
            return value
        expanded = self.store.resolve_commit_prefix(value)
        if expanded is not None:
            return expanded
        raise NotFoundError(f"Unknown branch, tag, or commit: {value}")

    def resolve_ref(self, ref: str) -> str:
        """Resolve ``HEAD``, branch, tag, full/short commit SHA, and ``~N``/``^N``."""
        value = ref.strip()
        if not value:
            raise NotFoundError("Unknown branch, tag, or commit: ''")
        try:
            base, steps = parse_ref_spec(value)
        except ValueError:
            # Preserve NotFoundError for non-matching lookup strings unless ambiguous.
            raise NotFoundError(f"Unknown branch, tag, or commit: {value}") from None

        current = self._resolve_base_ref(base)
        for op, count in steps:
            if op == "~":
                for _ in range(count):
                    parent = self.read_commit(current).first_parent
                    if parent is None:
                        raise NotFoundError(
                            f"Ref '{value}' traverses past root commit {current[:12]}"
                        )
                    current = parent
            else:
                parents = self.read_commit(current).parents
                if count < 1 or count > len(parents):
                    raise NotFoundError(
                        f"Commit {current[:12]} has no parent #{count} for '{value}'"
                    )
                current = parents[count - 1]
        return current

    def is_ancestor(self, *, ancestor_commit: str, descendant_commit: str) -> bool:
        return is_ancestor_commit(
            ancestor_commit,
            descendant_commit,
            read_commit=self._read_commit_or_none,
        )

    def update_branch_ref(
        self,
        *,
        branch: str,
        commit_id: str | None,
        expected_commit_id: str | None,
        operation: str,
    ) -> None:
        updated = self.store.compare_and_set_branch_ref(
            branch, commit_id, expected_commit_id=expected_commit_id
        )
        if not updated:
            current = self.store.read_branch_ref(branch)
            current_id = current.commit_id if current else None
            raise ConflictError(
                f"Branch update conflict for '{branch}' during {operation}: "
                f"expected {expected_commit_id or '<empty>'}, "
                f"found {current_id or '<empty>'}",
                branch=branch,
                operation=operation,
                expected=expected_commit_id,
                current=current_id,
            )
        self.client_state.append_reflog(
            branch, expected_commit_id, commit_id, operation
        )

    def fast_forward_branch(
        self, branch: str, target_commit: str, *, operation: str
    ) -> bool:
        branch = validate_branch_name(branch)
        state = self.store.read_branch_ref(branch)
        current = state.commit_id if state else None
        if current == target_commit:
            return False
        if current is not None and not self.is_ancestor(
            ancestor_commit=current, descendant_commit=target_commit
        ):
            raise ConflictError(
                f"Cannot fast-forward '{branch}' from {current} to {target_commit}: "
                "current head is not an ancestor of target",
                branch=branch,
                operation=operation,
                expected=current,
                current=target_commit,
            )
        self.update_branch_ref(
            branch=branch,
            commit_id=target_commit,
            expected_commit_id=current,
            operation=operation,
        )
        return True
