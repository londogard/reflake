# Reflake Roadmap

**Status (v0.8.0).** Reflake v0.8 builds on the v0.7 `obstore` consolidation (17 core/CLI modules and 3 runtime dependencies: `blake3`, `msgspec`, `obstore`) with canonical recursive HAMT Merkle trees, O(changes) streaming worktree commits, CoW reflinks, SQLite-spilling bounded GC, lazy promisor clones, lock-free optimistic CAS retries, zero-GIL `resolve_storage_uris()`, zero-catalog `reflake://s3://...` VFS URIs, ranged Parquet Data PR diffs (`action.yml`), shared retention pins, `SECURITY.md`, and the Format v3 stability specification.

See [`docs/architecture.md`](docs/architecture.md) for the v0.8 design and [`CHANGELOG.md`](CHANGELOG.md) for release history.

## Direction

Reflake stays serverless, client-first, and object-storage-native:

- One `ObstoreObjectStore` covering Local, S3, GCS, Azure, HTTP, and Memory.
- Metadata-first operations (`branch`, `diff`, `merge`, `rm`, `mv`, `squash`, `identity verify --drift`) that never read blob payloads.
- Content reads only when explicitly requested (`cat`, `restore`, `export`, `promote`, `fsck --verify-blobs`, `reflake://` VFS).
- Native CAS concurrency via object-store conditional writes (`If-Match` / `If-None-Match`), zero servers or coordination databases.

## Completed (v0.7 → v0.8)

- [x] **Unified `obstore` backend & 3-dep core** (`blake3`, `msgspec`, `obstore`).
- [x] **Direct commits, `Transaction`, O(1) `squash`, and `export`.**
- [x] **Commit provenance (`--author`, `--meta KEY=VALUE`, `REFLAKE_AUTHOR`).**
- [x] **Object-store CAS capability probe (`init --verify-cas`, `fsck --check-cas`).**
- [x] **Catalog discovery (`REFLAKE_CATALOG`), self-describing `reflake://s3://...` URIs, and `resolve_storage_uris()`.**
- [x] **Apache-2.0 licensing** for frictionless adoption in data/ML pipelines.
- [x] **Bounded-memory GC mark phase:** SQLite `WITHOUT ROWID` spill above 100k objects + deduplicated-blob `mtime` refresh for concurrent GC safety.
- [x] **Ranged Parquet row/schema diffs & GitHub Action (`action.yml`)** for automated Data PRs.
- [x] **Crash-injection test suite (`tests/test_crash_injection.py`):** fault-inject every publish path (`commit`, `Transaction`, `promote`, `merge`, `push`, `pull`) and assert `fsck` invariants.
- [x] **Lazy local promisor reads (`promisor_url`):** metadata-only clones & pulls lazily fetch and Blake3-verify blobs on `cat`/`restore`, run ranged VFS queries directly, and default `push`/`pull`/`fetch` to their origin.
- [x] **Multi-provider S3/MinIO/R2/GCS CAS integration matrix** in CI (`.github/workflows/ci.yml` + `scripts/run_s3_integration.sh`).
- [x] **Shared retention pins (`refs/keep/*`, `reflake retain`)** with optional TTL expiry for multi-writer GC safety.
- [x] **Lock-free optimistic CAS retries (`retries=N` / `--retries`)**, short commit prefixes, `<ref>~N`/`^N` ancestry, and `checkout -b`.
- [x] **Format v3 stability spec (`docs/architecture.md`) & `SECURITY.md` threat model** + Sigstore build provenance attestations.

## Later (Ecosystem)

- **PyIceberg / Delta Lake `FileIO` bridge:** commit Iceberg/Delta table directories as Reflake datasets so engines can branch/tag/time-travel whole multi-table lakehouses.
- **Hierarchical branch names (`feature/x`)** if team workflows outgrow flat branch names.

## Explicit Non-Goals

- No server, daemon, coordination backend, or central catalog database.
- No table engine (schemas, compaction, row-level deletes); DuckDB/Polars/PyArrow handle analytics over `reflake://`.
- No history rewriting (`rebase`/`amend`); `reset` and `squash` are the history primitives.
- No write-capable VFS; `reflake://` is read-only by design.
- No Windows support (POSIX-only).
