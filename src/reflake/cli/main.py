"""Reflake CLI (stdlib ``argparse``, zero extra dependencies)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable
from dataclasses import asdict
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as package_version
from pathlib import Path
from typing import Any, TextIO

import msgspec

from ..core import (
    ConflictError,
    NotFoundError,
    ReflakeConfig,
    ReflakeError,
    ReflakeRepository,
    RepoFormat,
    fetch,
    init_repository,
    open_repository,
    pull,
    push,
)
from ..core.storage import is_remote_uri
from ..core.utils import format_bytes


def _emit_json(payload: object, *, stream: TextIO | None = None) -> None:
    print(json.dumps(payload, indent=2), file=stream or sys.stdout)


def _progress(label: str, *, enabled: bool) -> Callable[[int, int], None]:
    def report(done: int, total: int) -> None:
        if enabled and (done == total or done % 64 == 0):
            end = "\n" if done >= total else ""
            print(f"\r{label} {done}/{total}", end=end, file=sys.stderr, flush=True)

    return report


class _Counter:
    def __init__(self, label: str, *, enabled: bool) -> None:
        self.label, self.enabled, self._shown = label, enabled, False

    def __call__(self, count: int) -> None:
        if self.enabled and (count % 250 == 0 or count == 1):
            print(f"\r{self.label} {count}", end="", file=sys.stderr, flush=True)
            self._shown = True

    def finish(self) -> None:
        if self._shown:
            print(file=sys.stderr, flush=True)


def _version_string() -> str:
    try:
        return package_version("reflake")
    except PackageNotFoundError:
        return "0.8.1"


def _global_parent_parser() -> argparse.ArgumentParser:
    """Shared global options accepted either before or after any subcommand."""
    parent = argparse.ArgumentParser(add_help=False)
    parent.add_argument(
        "--repo", default=argparse.SUPPRESS, help="Repo path or remote URI."
    )
    parent.add_argument(
        "--endpoint",
        default=argparse.SUPPRESS,
        help="Custom S3-compatible endpoint URL.",
    )
    parent.add_argument(
        "--json",
        action="store_true",
        default=argparse.SUPPRESS,
        dest="json_output",
        help="JSON output.",
    )
    return parent


def _parse_bool(value: str) -> bool:
    lowered = value.strip().lower()
    if lowered in ("true", "1", "yes", "on"):
        return True
    if lowered in ("false", "0", "no", "off"):
        return False
    raise ValueError(f"Expected boolean value (true/false), got: {value}")


def _parse_metadata(items: list[str]) -> dict[str, str]:
    metadata: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise ValueError(f"Invalid --meta value '{item}'; expected KEY=VALUE")
        key, value = item.split("=", 1)
        key = key.strip()
        if not key:
            raise ValueError(f"Metadata key cannot be empty in '{item}'")
        metadata[key] = value
    return metadata


def _resolve_author(raw: str | None) -> str | None:
    if raw is not None:
        return raw.strip() or None
    env_author = os.getenv("REFLAKE_AUTHOR", "").strip()
    return env_author or None


def build_parser() -> argparse.ArgumentParser:
    global_parent = _global_parent_parser()
    parser = argparse.ArgumentParser(
        prog="reflake",
        description="Serverless, object-storage-first data versioning.",
    )
    parser.add_argument(
        "--version", action="version", version=f"reflake {_version_string()}"
    )
    parser.add_argument("--repo", default=".", help="Repo path or remote URI.")
    parser.add_argument(
        "--endpoint", default=None, help="Custom S3-compatible endpoint URL."
    )
    parser.add_argument(
        "--json", action="store_true", dest="json_output", help="JSON output."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_sub(group: Any, name: str, **kwargs: Any) -> argparse.ArgumentParser:
        return group.add_parser(name, parents=[global_parent], **kwargs)

    def add_ref(p: argparse.ArgumentParser, help_text: str = "Target ref.") -> None:
        p.add_argument("--ref", default=None, help=help_text)

    def add_provenance(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--author",
            default=None,
            help="Commit author (defaults to REFLAKE_AUTHOR).",
        )
        p.add_argument(
            "--meta",
            action="append",
            default=[],
            metavar="KEY=VALUE",
            help="Attach provenance metadata key=value.",
        )

    p = add_sub(sub, "init", help="Initialize a repository.")
    p.add_argument("--remote", default=None, help="Bind to a remote URI.")
    p.add_argument("--default-branch", default="main", help="Default branch name.")
    p.add_argument(
        "--verify-cas",
        action="store_true",
        help="Probe object store conditional writes (If-Match / If-None-Match).",
    )

    p = add_sub(sub, "commit", help="Commit paths (or full worktree) atomically.")
    p.add_argument("-m", "--message", required=True, help="Commit message.")
    p.add_argument("paths", nargs="*", help="Local paths or remote URIs.")
    p.add_argument("--identity", choices=("content", "pointer"), default=None)
    p.add_argument("--as", dest="destination", default=None, help="Logical mount path.")
    p.add_argument(
        "--sync-deletes",
        action="store_true",
        help="Also remove paths missing from the local worktree.",
    )
    p.add_argument(
        "--no-allow-empty",
        dest="allow_empty",
        action="store_false",
        default=True,
        help="Fail when nothing changed relative to the branch head.",
    )
    p.add_argument(
        "--retries",
        type=int,
        default=0,
        help="Auto-retry CAS races when concurrent commits touch disjoint paths.",
    )
    add_ref(p)
    add_provenance(p)

    p = add_sub(sub, "rm", help="Remove paths in an immediate commit.")
    p.add_argument("paths", nargs="+")
    p.add_argument("-m", "--message", default=None)
    add_ref(p)
    p.add_argument("--worktree", action="store_true", help="Also delete from worktree.")
    p.add_argument("--retries", type=int, default=0)
    add_provenance(p)

    p = add_sub(sub, "mv", help="Rename/move a path in an immediate commit.")
    p.add_argument("source")
    p.add_argument("destination")
    p.add_argument("-m", "--message", default=None)
    add_ref(p)
    p.add_argument("--worktree", action="store_true", help="Also move in worktree.")
    p.add_argument("--retries", type=int, default=0)
    add_provenance(p)

    p = add_sub(sub, "squash", help="Collapse commits since base_ref in O(1).")
    p.add_argument("base_ref")
    p.add_argument("-m", "--message", required=True)
    p.add_argument("--branch", default=None)
    add_provenance(p)

    p = add_sub(sub, "status", help="Compare worktree against a ref.")
    add_ref(p)

    p = add_sub(sub, "branch", help="Create or delete a flat branch.")
    p.add_argument("name")
    p.add_argument("start_ref", nargs="?", default=None, help="Starting ref or SHA.")
    p.add_argument("-d", "--delete", action="store_true")

    add_sub(sub, "branches", help="List branches.")

    p = add_sub(sub, "tag", help="Create, list, or delete immutable tags.")
    p.add_argument("name", nargs="?", default=None)
    add_ref(p)
    p.add_argument("-d", "--delete", action="store_true")
    p.add_argument("-l", "--list", dest="list_tags", action="store_true")

    p = add_sub(sub, "retain", help="Manage shared GC retention pins (refs/keep/*).")
    p.add_argument("name", nargs="?", default=None)
    add_ref(p)
    p.add_argument("--ttl", type=int, default=None, help="Expiry in seconds.")
    p.add_argument("-d", "--delete", action="store_true")
    p.add_argument("-l", "--list", dest="list_retentions", action="store_true")

    p = add_sub(sub, "checkout", help="Switch (or create via -b) local branch.")
    p.add_argument(
        "-b",
        "--create",
        action="store_true",
        help="Create the branch before switching to it.",
    )
    p.add_argument("branch")
    p.add_argument(
        "start_ref",
        nargs="?",
        default=None,
        help="Starting ref when creating a branch with -b.",
    )
    p.add_argument(
        "--restore",
        action="store_true",
        help="Also materialize the target branch's files into the worktree.",
    )
    p.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing worktree files when used with --restore.",
    )

    p = add_sub(sub, "merge", help="3-way merge source_ref into target_ref.")
    p.add_argument("source_ref")
    p.add_argument("target_ref", nargs="?", default=None)
    add_provenance(p)

    p = add_sub(sub, "reset", help="Move a branch pointer to an existing ref.")
    p.add_argument("ref")
    p.add_argument("--branch", default=None)

    p = add_sub(sub, "diff", help="Diff two refs (``<a> <b>`` or ``<a>..<b>``).")
    p.add_argument("from_ref")
    p.add_argument("to_ref", nargs="?", default=None)
    p.add_argument(
        "--stat",
        action="store_true",
        help="Show summary counts, byte deltas, and Parquet row/schema changes.",
    )
    p.add_argument(
        "--markdown",
        action="store_true",
        help="Render a GitHub-Flavored Markdown Data PR report.",
    )
    p.add_argument(
        "--drift",
        action="store_true",
        help="Check pointer drift on target ref (with --stat/--markdown).",
    )

    p = add_sub(sub, "log", help="Show commit history.")
    p.add_argument("ref", nargs="?", default=None)
    p.add_argument("-n", "--limit", type=int, default=None, help="Max commits.")

    p = add_sub(sub, "list", aliases=["ls"], help="List tracked files.")
    p.add_argument("path", nargs="?", default="")
    p.add_argument(
        "-H",
        "--human-readable",
        action="store_true",
        help="Format file sizes in human-readable binary units.",
    )
    add_ref(p)

    p = add_sub(
        sub,
        "uris",
        help="Resolve tracked files to native storage URIs or local blob paths.",
    )
    p.add_argument("path", nargs="?", default="")
    add_ref(p)
    p.add_argument(
        "--values-only",
        action="store_true",
        help="Print one resolved URI/path per line (for Polars/Spark/shell pipelines).",
    )

    p = add_sub(sub, "cat", help="Write a tracked file's bytes to stdout.")
    p.add_argument("path")
    add_ref(p)

    p = add_sub(sub, "restore", help="Materialize tracked files into worktree.")
    p.add_argument("paths", nargs="*")
    add_ref(p)
    p.add_argument("--force", action="store_true")

    p = add_sub(sub, "export", help="Export a snapshot to an external directory.")
    p.add_argument("destination")
    p.add_argument("paths", nargs="*")
    add_ref(p)
    p.add_argument("--force", action="store_true")

    p = add_sub(sub, "reflog", help="Show local branch reflog.")
    p.add_argument("branch", nargs="?", default=None)

    p_id = add_sub(sub, "identity", help="Audit or promote pointer entries.")
    sub_id = p_id.add_subparsers(dest="identity_command", required=True)
    for name in ("verify", "promote"):
        p = add_sub(sub_id, name)
        add_ref(p)
        p.add_argument("--path", action="append", default=[])
        if name == "verify":
            p.add_argument("--drift", action="store_true")

    for name in ("push", "pull", "fetch"):
        p = add_sub(sub, name, help=f"{name.title()} branch/tag with a remote.")
        p.add_argument("remote", nargs="?", default=None)
        add_ref(p)
        if name != "push":
            p.add_argument("--metadata-only", action="store_true")

    p = add_sub(sub, "clone", help="Clone a remote or local repository.")
    p.add_argument("remote")
    p.add_argument("directory", nargs="?", default=None)
    add_ref(p)
    p.add_argument("--with-data", action="store_true")

    p = add_sub(sub, "gc", help="Inspect or prune unreachable objects.")
    p.add_argument("--prune", action="store_true")
    p.add_argument("--grace-seconds", type=int, default=None)

    p = add_sub(sub, "fsck", help="Verify repository object graph integrity.")
    add_ref(p)
    p.add_argument("--verify-blobs", action="store_true")
    p.add_argument(
        "--check-cas",
        action="store_true",
        help="Also verify object store conditional write (CAS) support.",
    )

    p_cfg = add_sub(sub, "config", help="View or update configuration.")
    sub_cfg = p_cfg.add_subparsers(dest="config_command", required=True)
    add_sub(sub_cfg, "list")
    p = add_sub(sub_cfg, "set")
    p.add_argument("key")
    p.add_argument("value")

    return parser


def _output(args: argparse.Namespace, payload: Any, text: str) -> None:
    if args.json_output:
        _emit_json(payload)
    elif text:
        print(text)


def _derive_clone_dir(remote: str) -> Path:
    name = remote.rstrip("/").rsplit("/", 1)[-1]
    if not name or name in (".", ".."):
        raise ValueError(f"Cannot derive target directory from '{remote}'.")
    return Path(name)


def _handle_init(args: argparse.Namespace) -> int:
    if is_remote_uri(args.repo):
        repo = open_repository(
            args.repo,
            endpoint_url=args.endpoint,
            must_exist=False,
            validate_format=False,
        )
        if args.verify_cas:
            repo.check_cas()
        repo.set_repository_policy(default_branch=args.default_branch)
        if repo.store.read_branch_ref(args.default_branch) is None:
            repo.store.compare_and_set_branch_ref(
                args.default_branch, None, expected_commit_id=None
            )
        _output(
            args,
            {
                "repo": args.repo,
                "default_branch": args.default_branch,
                "cas_verified": bool(args.verify_cas),
            },
            f"Initialized remote repo {args.repo} (branch '{args.default_branch}')",
        )
        return 0

    root = init_repository(
        args.repo,
        default_branch=args.default_branch,
        remote_url=args.remote,
        endpoint_url=args.endpoint,
    )
    if args.verify_cas:
        with open_repository(root, endpoint_url=args.endpoint) as repo:
            repo.check_cas()
    _output(
        args,
        {
            "root": str(root),
            "default_branch": args.default_branch,
            "remote_url": args.remote,
            "cas_verified": bool(args.verify_cas),
        },
        f"Initialized repository in {root}",
    )
    return 0


def _handle_clone(args: argparse.Namespace) -> int:
    target = (
        Path(args.directory) if args.directory else _derive_clone_dir(args.remote)
    ).resolve()
    if target.exists() and any(target.iterdir()):
        raise ValueError(f"Destination exists and is not empty: {target}")

    remote_repo = open_repository(
        args.remote, endpoint_url=args.endpoint, must_exist=True
    )
    branch = args.ref or (
        remote_repo.repo_format.default_branch if remote_repo.repo_format else "main"
    )
    identity = (
        remote_repo.repo_format.identity if remote_repo.repo_format else "content"
    )
    init_repository(
        target,
        default_branch=branch,
        identity=identity,
        endpoint_url=args.endpoint,
    )
    source_label = (
        args.remote
        if is_remote_uri(args.remote)
        else str(Path(args.remote).expanduser().resolve())
    )
    cfg = ReflakeConfig.load(target) or ReflakeConfig()
    msgspec.structs.replace(
        cfg,
        promisor_url=source_label,
        endpoint_url=args.endpoint or cfg.endpoint_url,
    ).save(target)
    local_repo = open_repository(target, endpoint_url=args.endpoint)
    res = pull(
        local_repo,
        remote_repo,
        branch,
        metadata_only=not args.with_data,
        progress=_progress("cloning", enabled=not args.json_output),
    )
    local_repo.checkout(branch)
    _output(
        args,
        asdict(res) | {"directory": str(target), "metadata_only": not args.with_data},
        f"Cloned {args.remote} ({branch} @ {res.commit_id[:12]}) into {target}",
    )
    return 0


def _handle_config(repo: ReflakeRepository, args: argparse.Namespace) -> int:
    cfg = ReflakeConfig.load(repo.client_state.root) or ReflakeConfig()
    policy = repo.repo_format or RepoFormat(
        default_branch=repo.current_branch(), identity=repo.identity_mode
    )
    if args.config_command == "list":
        data = {
            "format_version": policy.format_version,
            "default_branch": policy.default_branch,
            "identity": policy.identity,
            "remote_url": cfg.remote_url,
            "promisor_url": cfg.promisor_url,
            "endpoint_url": cfg.endpoint_url,
            "gc_grace_seconds": cfg.gc_grace_seconds,
            "stat_cache": cfg.stat_cache,
        }
        _output(args, data, "\n".join(f"{k} = {v}" for k, v in data.items()))
        return 0

    key: str = args.key
    raw: str = args.value
    optional = None if raw.lower() in ("none", "null", "") else raw
    match key:
        case "identity" | "default_branch":
            updated_policy = repo.set_repository_policy(**{key: raw})
            value: Any = getattr(updated_policy, key)
        case "remote_url" | "promisor_url" | "endpoint_url":
            updated_cfg = msgspec.structs.replace(cfg, **{key: optional})
            updated_cfg.save(repo.client_state.root)
            value = getattr(updated_cfg, key)
        case "gc_grace_seconds":
            updated_cfg = msgspec.structs.replace(cfg, gc_grace_seconds=int(raw))
            updated_cfg.save(repo.client_state.root)
            value = updated_cfg.gc_grace_seconds
        case "stat_cache":
            updated_cfg = msgspec.structs.replace(cfg, stat_cache=_parse_bool(raw))
            updated_cfg.save(repo.client_state.root)
            value = updated_cfg.stat_cache
        case _:
            raise ValueError(f"Unknown config key: {key}")
    _output(args, {"key": key, "value": value}, f"{key} = {value}")
    return 0


def _dispatch(args: argparse.Namespace) -> int:
    match args.command:
        case "init":
            return _handle_init(args)
        case "clone":
            return _handle_clone(args)

    with open_repository(
        args.repo, must_exist=True, endpoint_url=args.endpoint
    ) as repo:
        match args.command:
            case "commit":
                counter = _Counter("scanning", enabled=not args.json_output)
                try:
                    cid = repo.commit(
                        args.message,
                        args.paths or None,
                        ref=args.ref,
                        identity_mode=args.identity,
                        destination_path=args.destination,
                        progress=counter,
                        sync_deletes=args.sync_deletes,
                        allow_empty=args.allow_empty,
                        retries=args.retries,
                        author=_resolve_author(args.author),
                        metadata=_parse_metadata(args.meta) or None,
                    )
                finally:
                    counter.finish()
                st = cid.stats
                _output(
                    args,
                    {"commit_id": str(cid), **asdict(st)},
                    f"{cid} (+{st.added} ~{st.modified} -{st.removed})",
                )
            case "rm":
                res = repo.rm(
                    args.paths,
                    args.message,
                    ref=args.ref,
                    worktree=args.worktree,
                    retries=args.retries,
                    author=_resolve_author(args.author),
                    metadata=_parse_metadata(args.meta) or None,
                )
                _output(
                    args,
                    asdict(res),
                    f"{res.commit_id} (removed {len(res.removed_paths)} path(s))",
                )
            case "mv":
                res = repo.mv(
                    args.source,
                    args.destination,
                    args.message,
                    ref=args.ref,
                    worktree=args.worktree,
                    retries=args.retries,
                    author=_resolve_author(args.author),
                    metadata=_parse_metadata(args.meta) or None,
                )
                _output(
                    args,
                    asdict(res),
                    f"{res.commit_id} (moved {len(res.moved_paths)} path(s))",
                )
            case "squash":
                res = repo.squash(
                    args.base_ref,
                    args.message,
                    branch=args.branch,
                    author=_resolve_author(args.author),
                    metadata=_parse_metadata(args.meta) or None,
                )
                _output(
                    args,
                    asdict(res),
                    f"Squashed '{res.ref}' onto "
                    f"{res.base_commit_id[:12]} -> {res.commit_id}",
                )
            case "status":
                st_wt = repo.status(ref=args.ref)
                if args.json_output:
                    _emit_json(asdict(st_wt) | {"clean": st_wt.clean})
                elif st_wt.clean:
                    print(f"On branch {st_wt.ref}: clean")
                else:
                    lines = [f"On branch {st_wt.ref}:"]
                    lines.extend(f"  + {p}" for p in st_wt.added)
                    lines.extend(f"  ~ {p}" for p in st_wt.modified)
                    lines.extend(f"  - {p}" for p in st_wt.removed)
                    if st_wt.removed:
                        lines.append(
                            "  (hint: worktree deletions are not committed "
                            "automatically; use 'reflake rm <path>' or "
                            "'reflake commit --sync-deletes -m ...')"
                        )
                    print("\n".join(lines))
            case "branch":
                if args.delete:
                    repo.delete_branch(args.name)
                    _output(args, {"deleted": args.name}, f"Deleted branch {args.name}")
                else:
                    repo.branch(args.name, start_ref=args.start_ref)
                    cid_b = repo.resolve_ref(args.name)
                    _output(
                        args,
                        {"branch": args.name, "commit_id": cid_b},
                        f"Created branch {args.name} at {cid_b[:12]}",
                    )
            case "branches":
                items = repo.branches()
                cur = repo.current_branch()
                lines = "\n".join(
                    f"{'*' if b['branch'] == cur else ' '} "
                    f"{b['branch']} {b['commit_id'][:12]} {b['message']}"
                    for b in items
                )
                _output(args, {"current": cur, "branches": items}, lines)
            case "tag":
                if args.list_tags or (args.name is None and not args.delete):
                    items = repo.tags()
                    lines = "\n".join(
                        f"{t['tag']} {t['commit_id'][:12]} {t['message']}"
                        for t in items
                    )
                    _output(args, {"tags": items}, lines)
                elif args.delete:
                    if not args.name:
                        raise ValueError("Specify a tag name to delete.")
                    repo.delete_tag(args.name)
                    _output(args, {"deleted": args.name}, f"Deleted tag {args.name}")
                else:
                    assert args.name is not None
                    cid_t = repo.tag(args.name, args.ref)
                    _output(
                        args,
                        {"tag": args.name, "commit_id": cid_t},
                        f"Created tag {args.name} at {cid_t[:12]}",
                    )
            case "retain":
                if args.list_retentions or (args.name is None and not args.delete):
                    pins = repo.retentions()
                    lines = "\n".join(
                        f"{p['name']} {p['commit_id'][:12]} "
                        f"expires={p['expires_at'] or 'never'}"
                        for p in pins
                    )
                    _output(args, {"retentions": pins}, lines)
                elif args.delete:
                    if not args.name:
                        raise ValueError("Specify a retention name to delete.")
                    repo.release_retention(args.name)
                    _output(
                        args, {"deleted": args.name}, f"Released retention {args.name}"
                    )
                else:
                    assert args.name is not None
                    pin = repo.retain(args.name, args.ref, ttl_seconds=args.ttl)
                    _output(
                        args,
                        pin,
                        f"Retained {args.name} at {pin['commit_id'][:12]}",
                    )
            case "checkout":
                restored = repo.checkout(
                    args.branch,
                    create=args.create,
                    start_ref=args.start_ref,
                    restore=args.restore,
                    force=args.force,
                )
                if args.restore:
                    _output(
                        args,
                        {"branch": args.branch, "restored": restored},
                        f"Switched to branch '{args.branch}' "
                        f"(restored {len(restored)} file(s))",
                    )
                else:
                    _output(
                        args,
                        {"branch": args.branch},
                        f"Switched to branch '{args.branch}'",
                    )
                    if (
                        not args.json_output
                        and not repo.store.is_remote
                        and not repo.status(ref=args.branch).clean
                    ):
                        print(
                            "note: worktree files were not modified; run "
                            f"'reflake checkout {args.branch} --restore --force' "
                            "to sync worktree",
                            file=sys.stderr,
                        )
            case "merge":
                target = args.target_ref or repo.current_branch()
                res = repo.merge(
                    args.source_ref,
                    target,
                    author=_resolve_author(args.author),
                    metadata=_parse_metadata(args.meta) or None,
                )
                text = (
                    f"Merged {res.source_ref} into {res.target_ref} -> {res.commit_id}"
                    if res.updated
                    else f"Already up to date ({res.commit_id})"
                )
                _output(args, asdict(res), text)
            case "reset":
                res = repo.reset(args.ref, branch=args.branch)
                _output(args, asdict(res), f"Reset '{res.ref}' to {res.commit_id}")
            case "diff":
                if args.to_ref is None:
                    if ".." in args.from_ref:
                        from_ref, to_ref = args.from_ref.split("..", 1)
                        if not from_ref or not to_ref:
                            raise ValueError(
                                "Specify valid refs: diff <from>..<to> or diff <ref>"
                            )
                    else:
                        from_ref = args.from_ref
                        to_ref = repo.current_branch()
                else:
                    from_ref, to_ref = args.from_ref, args.to_ref
                if args.markdown or args.stat:
                    summary = repo.diff_summary(
                        from_ref, to_ref, drift_check=args.drift
                    )
                    if args.markdown and not args.json_output:
                        print(summary.to_markdown(), end="")
                    else:
                        _output(args, asdict(summary), summary.format_stat())
                else:
                    changes = repo.diff(from_ref, to_ref)
                    lines = "\n".join(
                        f"{c.change[0].upper()} {c.path}" for c in changes
                    )
                    _output(args, [asdict(c) for c in changes], lines)
            case "log":
                commits = list(
                    repo.log(args.ref or repo.current_branch(), limit=args.limit)
                )
                lines = "\n".join(
                    f"{c.id[:12]} {c.message}" + (f" ({c.author})" if c.author else "")
                    for c in commits
                )
                _output(args, [asdict(c) for c in commits], lines)
            case "list" | "ls":
                entries = repo.resolve_entries(
                    args.ref or repo.current_branch(), logical_prefix=args.path
                )
                payload = [
                    {
                        "path": e.path,
                        "size": e.size,
                        "identity": e.identity_mode,
                        "hash": e.hash,
                        "source_uri": e.source_uri,
                    }
                    for e in entries.values()
                ]
                if args.human_readable:
                    lines = "\n".join(
                        f"{e.identity_mode:7s} {format_bytes(e.size):>10s}  {e.path}"
                        for e in entries.values()
                    )
                else:
                    lines = "\n".join(
                        f"{e.identity_mode:7s} {e.size:>12d}  {e.path}"
                        for e in entries.values()
                    )
                _output(args, payload, lines)
            case "uris":
                uri_map = repo.resolve_storage_uris(
                    args.ref or repo.current_branch(), args.path
                )
                if args.values_only:
                    _output(
                        args,
                        list(uri_map.values()),
                        "\n".join(uri_map.values()),
                    )
                else:
                    _output(
                        args,
                        uri_map,
                        "\n".join(f"{lp}\t{u}" for lp, u in uri_map.items()),
                    )
            case "cat":
                target_ref = args.ref or repo.current_branch()
                if args.json_output:
                    data = repo.cat(target_ref, args.path)
                    _emit_json(
                        {
                            "path": args.path,
                            "size": len(data),
                            "content": data.decode("utf-8", errors="replace"),
                        }
                    )
                else:
                    for chunk in repo.iter_cat(target_ref, args.path):
                        sys.stdout.buffer.write(chunk)
            case "restore":
                ref = args.ref or repo.current_branch()
                restored = repo.restore_files(ref, args.paths or None, force=args.force)
                _output(
                    args,
                    {"ref": ref, "restored": restored},
                    f"Restored {len(restored)} file(s) from {ref}",
                )
            case "export":
                ref = args.ref or repo.current_branch()
                exported = repo.export(
                    ref, args.destination, args.paths or None, force=args.force
                )
                _output(
                    args,
                    {
                        "ref": ref,
                        "destination": str(Path(args.destination).resolve()),
                        "exported": exported,
                    },
                    f"Exported {len(exported)} file(s) from {ref} "
                    f"to {args.destination}",
                )
            case "reflog":
                branch = args.branch or repo.current_branch()
                entries_log = list(repo.reflog(branch))
                _output(
                    args,
                    {"branch": branch, "entries": entries_log},
                    "\n".join(entries_log),
                )
            case "identity":
                if args.identity_command == "verify":
                    res = repo.verify(
                        args.ref, args.path or None, drift_check=args.drift
                    )
                    note = f", {len(res.drifted_paths)} drifted" if args.drift else ""
                    _output(
                        args,
                        asdict(res),
                        f"{res.candidate_entries}/{res.total_entries} "
                        f"pointer entries{note}",
                    )
                    if res.drifted_paths and not args.json_output:
                        print(
                            "Drifted pointer paths: " + ", ".join(res.drifted_paths),
                            file=sys.stderr,
                        )
                    return 1 if (res.drifted_paths or res.candidate_entries > 0) else 0
                res = repo.promote(args.ref, args.path or None)
                _output(
                    args,
                    asdict(res),
                    f"Promoted {res.verified_entries} pointer entries -> "
                    f"{res.commit_id}",
                )
            case "push" | "pull" | "fetch":
                target_remote = args.remote
                if not target_remote:
                    cfg_sync = ReflakeConfig.load(repo.client_state.root)
                    if cfg_sync is not None:
                        target_remote = cfg_sync.promisor_url or cfg_sync.remote_url
                if not target_remote:
                    raise ValueError(
                        "Specify a remote URI or configure 'promisor_url'/'remote_url'."
                    )
                prog = _progress(f"{args.command}ing", enabled=not args.json_output)
                if args.command == "push":
                    res = push(
                        repo,
                        target_remote,
                        args.ref,
                        endpoint_url=args.endpoint,
                        progress=prog,
                    )
                    verb, arrow = "Pushed", "->"
                else:
                    fn = pull if args.command == "pull" else fetch
                    res = fn(
                        repo,
                        target_remote,
                        args.ref,
                        endpoint_url=args.endpoint,
                        metadata_only=args.metadata_only,
                        progress=prog,
                    )
                    verb = "Pulled" if args.command == "pull" else "Fetched"
                    arrow = "<-"
                _output(
                    args,
                    asdict(res),
                    f"{verb} {res.ref} {arrow} {res.remote_uri} "
                    f"({res.commits} commits, {res.blobs} blobs)",
                )
            case "gc":
                res = repo.gc(dry_run=not args.prune, grace_seconds=args.grace_seconds)
                action = "Pruned" if res.pruned else "Would prune"
                young = (
                    f" ({res.skipped_young} skipped by grace window)"
                    if res.skipped_young
                    else ""
                )
                _output(
                    args,
                    asdict(res),
                    f"{action} {res.orphan_commits} commits, "
                    f"{res.orphan_trees} trees, {res.orphan_blobs} blobs{young}",
                )
            case "fsck":
                res = repo.fsck(ref=args.ref, verify_blobs=args.verify_blobs)
                cas_ok: bool | None = repo.check_cas() if args.check_cas else None
                payload = asdict(res) | {"ok": res.ok}
                if cas_ok is not None:
                    payload["cas_ok"] = cas_ok
                _output(
                    args,
                    payload,
                    f"fsck {'OK' if res.ok else 'FAILED'}: "
                    f"{res.commits} commits, {res.trees} trees, {res.blobs} blobs",
                )
                if not res.ok and not args.json_output:
                    for label, items in (
                        ("Missing objects", res.missing_objects),
                        ("Corrupt objects", res.corrupt_objects),
                        ("Corrupt blobs", res.corrupt_blobs),
                    ):
                        if items:
                            print(f"{label}: {', '.join(items)}", file=sys.stderr)
                return 0 if res.ok else 1
            case "config":
                return _handle_config(repo, args)
        return 0


def run_cli(argv: list[str] | None = None) -> int:
    parser = build_parser()
    raw = list(sys.argv[1:] if argv is None else argv)
    try:
        args = parser.parse_args(raw)
    except SystemExit as exc:
        # Exit 2 is reserved for retryable conflicts; argparse usage errors exit 1.
        return 0 if exc.code == 0 else 1

    try:
        return _dispatch(args)
    except (ReflakeError, ValueError, FileNotFoundError) as exc:
        if args.json_output:
            _emit_json(
                {"error": type(exc).__name__, "message": str(exc)}, stream=sys.stderr
            )
        else:
            print(f"error: {exc}", file=sys.stderr)
        if isinstance(exc, ConflictError):
            return 2
        if isinstance(exc, (NotFoundError, FileNotFoundError)):
            return 3
        return 1


def main(argv: list[str] | None = None) -> int:
    return run_cli(argv)
