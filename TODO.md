# TODO — path to 1.0

Ordered by risk and adoption impact.

## P0 — Shared-repository safety & scale

- [x] **Bounded-memory GC mark phase.** Reachability sets in `repo_gc` spill automatically to a temp `WITHOUT ROWID` SQLite index above 100k objects, and deduplicated stale objects refresh `last_modified` on re-ingest.
- [x] **Crash-injection suite for publish paths.** `tests/test_crash_injection.py` fault-injects failures at every write index across `commit`, `Transaction`, `promote`, `merge`, `push`, and `pull` and asserts `fsck(verify_blobs=True)` never observes a ref pointing at missing or corrupt objects.
- [x] **Cooperative retention / cross-client GC protection.** `repo.retain()` / `reflake retain` writes shared `refs/keep/<name>.json` pins (with optional `--ttl` expiry) honored by `gc` across all clients.

## P1 — 1.0 release readiness

- [x] **Tested S3-compatible provider CI matrix.** `.github/workflows/ci.yml` runs `test_s3_integration.py` + `probe_cas()` against both MiniStack and MinIO on every PR, plus a scheduled/dispatch `cloud-cas-matrix` job for AWS S3, Cloudflare R2, and GCS.
- [x] **Security review & `SECURITY.md`.** Documented threat model (`SECURITY.md`), OIDC Trusted Publishing, and GitHub Sigstore build provenance attestations (`actions/attest-build-provenance`).
- [x] **Freeze on-disk format v3.** Documented `format_version = 3` stability & compatibility guarantees in `docs/architecture.md`.

## P2 — Ecosystem & ergonomics

- [x] **Lazy local clones (promisor reads) & default remote sync.** `clone` and `pull/fetch --metadata-only` record `promisor_url`, lazily hydrate and Blake3-verify blobs on `cat`/`restore`, pass promisor-aware `fsck`, serve seekable ranged VFS reads directly from the promisor, and let `reflake push`/`pull`/`fetch` omit the remote argument.
- [x] **Git muscle-memory refs & lock-free concurrent commits.** Short commit prefixes (`>= 7` hex chars), `HEAD`, `<ref>~N`/`^N` ancestry, `checkout -b`, single-arg `diff <ref>`, and `commit(..., retries=N)` metadata-only CAS re-splice.
- [x] **Multimodal AI & multi-table lineage example (`examples/multimodal_ai_lineage.py`).**
- [ ] **Optional `feature/x` branch names** if requested by users.

## Explicit non-goals (keep them out)

- No server, daemon, lock service, or central database.
- No custom SQL/Parquet query engine (delegated to DuckDB, Polars, PyArrow via `reflake://`).
- No ML-throughput blob tar/sharding layer.
- No Windows support (POSIX-only).
