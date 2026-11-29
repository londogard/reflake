# Changelog

All notable changes to this project will be documented in this file.

The format is based on Keep a Changelog, and Reflake currently tracks changes before its first public alpha release.

## [0.8.1] - 2026-11-29

### Fixed

- **HTTP object-store endpoint wiring (`obstore` `client_options`):** `remote_store` and external source readers now pass `allow_http=True` via `client_options={"allow_http": True}` (and map `base_url` on `gs://` vs `endpoint` on `s3://`/`az://`) instead of top-level store kwargs, fixing `pyo3-object_store` config panics against `http://` S3/GCS/Azure endpoints.
- **Root-level remote prefix imports (`destination_path="."` / `""`):** `_materialize_remote` now supports importing remote prefix contents directly into the repository root when `destination_path` is `"."` or `""`.
- **Cross-platform `pyrefly` typechecking on Linux:** annotated `ctypes` `clonefile` lookup in `storage.py` and updated CI to validate `pyrefly check` against both `--python-platform linux` and `--python-platform darwin`.
- **S3 integration container matrix & SigV4 bucket bootstrap:** migrated CI container images from retired `nahuelnucera/ministack` and `quay.io/minio/minio:latest` to `ministackorg/ministack:latest` and `cgr.dev/chainguard/minio:latest` (`/tmp/data`), added stdlib SigV4 `CreateBucket` provisioning in `tests/conftest.py`, and enforced `REFLAKE_IT_STRICT=1` in CI.

## [0.8.0] - 2026-11-28

### Added

- **Git-style ref resolution (`HEAD`, short SHAs, `~N` / `^N`) & `checkout -b`:** `resolve_ref` and `reflake://` VFS URIs now resolve `HEAD`, unique commit prefixes (`>= 7` hex chars), and relative parent traversal (`main~2`, `HEAD^`, `merge^2`); `branch <name> [start_ref]`, `checkout -b <branch> [start_ref]`, and single-argument `diff <ref>` work out of the box.
- **Lock-free optimistic CAS retries (`retries=N` / `--retries`):** concurrent writers touching disjoint paths automatically rebase their metadata tree onto the winning commit and retry CAS without re-uploading blobs, while overlapping edits still fail closed with `ConflictError`.
- **Promisor-aware `fsck` & shared GC retention pins (`refs/keep/*`, `reflake retain`):** metadata-only clones pass `fsck` (and `fsck --verify-blobs`) against their promisor store, and `repo.retain()` / `reflake retain [--ttl SEC]` protects commits across all clients during aggressive GC.
- **`SECURITY.md`, Format v3 stability spec (`docs/architecture.md`), Sigstore build provenance attestations, and `examples/multimodal_ai_lineage.py`.**
- **Lazy promisor reads & default remote sync (`promisor_url`):** metadata-only `clone` and `pull`/`fetch --metadata-only` now lazily fetch, Blake3-verify, and cache blobs on `cat`/`restore`/`export`, stream VFS ranged reads directly from the promisor store, and allow `reflake push`/`pull`/`fetch` without repeating the remote URL.
- **Exhaustive crash-injection suite (`tests/test_crash_injection.py`) & multi-provider CAS CI matrix:** step-by-step fault injection across `commit`, `Transaction`, `promote`, `merge`, `push`, and `pull`, plus MiniStack + MinIO PR matrix and AWS S3 / Cloudflare R2 / GCS cloud CAS jobs in CI.
- **Native zero-GIL storage URI resolution:** `repo.resolve_storage_uris()` and `reflake uris [--values-only]` resolve tracked paths/globs to direct `s3://`/`gs://`/`az://`/local blob paths for Polars, Ray Data, Spark, and PyTorch.
- **Zero-catalog self-describing `reflake://` URIs & `repo.vfs()`:** `ReflakeFileSystem` now opens `reflake://s3://bucket/prefix@ref/path` directly without requiring `REFLAKE_CATALOG`, and `fsspec` compatibility was widened to `>=2023.6.0`.
- **Ranged Parquet & dataset diff reports (`core/report.py`) & GitHub Action (`action.yml`):** `repo.diff_summary()`, `reflake diff --stat` / `--markdown` / `--drift`, and composite GitHub Action for automated Pull Request dataset + Arrow schema/row-count diffs.
- **CLI ergonomics:** `checkout --restore [--force]` (plus dirty-worktree notes), `commit --no-allow-empty` (`allow_empty=False`), `ls -H` / `--human-readable`, and `argparse` parent global options replacing raw token hoisting.

### Changed

- **Canonical recursive 256-HAMT Merkle trees:** bucketed directories collapse back to plain nodes when shrinking `<= 2,048` entries (restoring history-independent Merkle hashes) and split recursively at deeper hex prefixes above ~524k flat files.
- **O(changes) streaming worktree commits & CoW reflinks:** full-worktree `commit()` stream-diffs against `parent_tree` via `StatCache`, hashes files ≥64 KiB via `blake3().update_mmap()`, and clones local blobs copy-on-write via APFS `clonefile` / Linux `FICLONE`.
- **Subtree-pruned sync & pooled external sources:** incremental `push`/`pull` skips subtrees already reachable at `dst_head`, uploads local blobs without `/tmp` spooling, uses server-side `obstore.copy` within the same bucket, and pools `_source_backend` clients.
- **Bounded-RAM GC & deduplicated-blob GC safety:** `repo_gc` spills reachability sets above 100k objects to a temp `WITHOUT ROWID` SQLite index, and re-referencing stale (>1h) blobs/trees refreshes `last_modified`.

### Fixed

- `repo.status(ref=...)` now resolves tags and commit IDs via `resolve_ref` instead of treating non-branch refs as unborn branches.
- `reflake commit -m "--json"` no longer misparses `--json` as the global JSON flag.

## [0.7.0] - 2026-11-27

**Architecture consolidation onto `obstore`, Apache-2.0 licensing, and hardening.**
Reflake v0.7 simplifies the engine to 3 runtime dependencies (`blake3`,
`msgspec`, `obstore`) and 16 modules, replacing the bespoke `boto3`/`s5cmd`/
Parquet-footer/on-disk-staging stack with unified object storage, direct
atomic commits, in-memory `Transaction`s, O(1) `squash`, and fixed
256-hash-bucket Merkle trees.

### Added

- **Apache-2.0 License** (replacing AGPL-3.0-or-later) for frictionless embedding
  in data and ML pipelines.
- **Client-local `StatCache`** (`cache/stat-cache.json`, configurable via
  `config set stat_cache true|false`) with a racy-mtime barrier so clean
  `status` and no-op `commit` skip re-hashing and skip redundant remote `HEAD`
  probes.
- **Commit provenance & custom metadata:** `author` (`--author` /
  `REFLAKE_AUTHOR`) and `metadata` (`--meta KEY=VALUE`) included in commit
  identity hashing (omitted when unset so legacy/anonymous commit IDs remain
  unchanged).
- **Object-store CAS capability probe:** `ObstoreObjectStore.probe_cas()`
  (`init --verify-cas`, `fsck --check-cas`) verifies `If-None-Match` and
  `If-Match` enforcement and fails closed on broken S3-compatible gateways.
- **Snapshot export:** `repo.export()` and `reflake export <dest> [paths...]`
  to materialize a snapshot outside the repository without `.reflake/`.
- **VFS discovery & tear-free pinning:** `ReflakeFileSystem` accepts
  `endpoint_url`, `storage_options`, `catalog` / `REFLAKE_CATALOG`, and
  provides `resolve_uri()` to pin mutable branch URIs to immutable commit IDs.
- **CLI ergonomics:** global `--endpoint`, `diff <a>..<b>` syntax, `log -n`,
  `commit --sync-deletes`, and a `status` hint for worktree deletions.

### Changed

- **Unified `ObstoreObjectStore`** over Local, S3, GCS, Azure, HTTP, and Memory.
- **O(directory) `ReflakeFileSystem.ls`:** uses `TreeWalker.list_directory()`
  instead of walking the entire repository tree.
- **Parallel latency-bound reads:** `TreeWalker` fetches 256-bucket nodes in
  parallel, `missing_object_ids` probes concurrently, and `identity verify --drift`
  checks remote ETags in parallel.
- **Remote client state isolation:** pure remote CLI/API calls store client
  state under `$REFLAKE_CLIENT_DIR` or `$XDG_CACHE_HOME/reflake/clients/`
  instead of creating `.reflake/` in the current working directory.
- **Streaming `cat` & lazy heap `log`:** `repo.iter_cat()` streams chunks with
  incremental Blake3 verification; `repo.log(limit=...)` yields commits lazily.
- **Strict 3-wave sync (`blobs` → `trees` → `commits`)** with bounded commit-DAG
  walks stopping at `dst_head` and `--metadata-only` support for tags.

### Fixed

- Idempotent `write_commit_bytes(..., if_missing=True)` so concurrent pushes of
  identical commits no longer raise `ConflictError`.
- `Transaction` pins its base commit on first ref read (catching mid-transaction
  races via CAS) and supports composing `add` → `mv` → `rm` within one
  transaction.
- `repo.status()` is strictly read-only and no longer creates branch refs on
  unborn/remote stores.
- `fsck --verify-blobs` flags `OSError`/`StorageError` reads as corrupt instead
  of counting them as verified.
- Local `write_blob_stream` writes temp files inside `.reflake/blobs/` rather
  than `/tmp`.
- Fixed stale `scripts/profile_commit.py`, `scripts/profile_gc.py`, and
  removed stale `dist/reflake-0.6.0*` build artifacts.

## [0.6.0] - 2026-11-10

**Production-hardening pass from the 0.5.1 review.** No on-disk format change:
tree/commit/staging encodings are unchanged, but pointer identities now use a
source version (ETag or content digest) rather than mtime.

### Fixed (data safety)

- **Stat cache persistence.** `StatCache.save()` was never called, so every
  CLI invocation re-hashed every file. It is now persisted on commit/status,
  on `ReflakeRepository.close()`, and at process exit.
- **GC keeps staged and reflog-only objects (same client).** Reachability now
  includes staged content blobs/footers and the client reflog. A staged blob is
  never pruned out from under `commit --staged`. In a shared repository these
  roots are still client-local; the shared staging/undo lease design is in
  `docs/staging-lease.md` and remains the P0 follow-up.
- **Commit completeness.** `commit` re-materializes a missing staged blob from
  its source or fails, instead of publishing a tree with dangling content.
- **Sync repairs partial transfers.** Push/pull/fetch plan from the target
  tip, so a crash after commits/trees but before blobs cannot advance a ref
  over missing content. `--metadata-only` leaves a partial marker and the next
  ordinary pull/fetch hydrates the blobs.
- **Fresh-ref fast-forward.** `fast_forward_branch` reads the real ref, not a
  cached client snapshot; a stale snapshot can no longer report up-to-date
  while the shared ref is unborn.
- **Verified reads.** Tree/footer reads re-hash bytes against their keys and
  commit reads re-derive the commit id from `{message, tree, parents}`.
  `fsck` reports tampered trees/commits.
- **Durability/portability.** Local writes `fsync` file and directory, publish
  trees/footers through a destination-directory temp (no `EXDEV` on tmpfs),
  and honour `reflink_blobs`. POSIX is the supported platform.
- **Worktree safety.** A full commit applies the staged overlay on top of the
  worktree; a stale worktree after `checkout`/`merge`/`reset`/`pull` cannot
  silently revert a committed path (`WorktreeStaleError`).
- **Pointer identity purity.** Local pointer identity is a content digest, not
  mtime; moves preserve identity and `identity verify --drift` no longer
  reports a freshly committed local pointer as drifted.
- Deleted branches are hidden from listings and no longer block hierarchical
  names (`feature` tombstone → `feature/x`).
- Local repositories are relocatable (`dataset_root` is informational).
- Ref names from config/`repo.json`/HEAD are validated (no traversal).
- `query scan "col = null"` is rejected (use `IS NULL`).
- `status` no longer reports ignored, committed files as removed.
- VFS is directory-aware (`ls`/`info`/`isdir`/`glob`/`find`) and supports
  hierarchical refs.
- Remote `must_exist=True` is honoured; opening is lazy by default.
- S3 `DeleteObjects` checks per-key `Errors`.
- `parquet_footer=true` fails early with an actionable error when pyarrow is
  missing.
- `cat` streams with a hash check; `query scan --json` streams its envelope;
  sync transfer plans and the bounded executor stream items instead of
  materializing every `TransferItem` (the s5cmd manifest path still batches).

### Removed

- The broken `transfer` CLI command (it emitted bare `cp` commands for S3 and
  could not work). Use `push`/`pull` or a transfer backend directly.
- Dead `iter_leaf_refs` memo machinery.
- Windows-specific ref-locking code (POSIX-only support).

### Changed

- **One object-store core over a six-method KV surface.** Local and S3 now
  share `objects/kv.py::KeyValueObjectStore` for commits, trees, footers,
  refs, tags, listings, deletion, and tree queries. Adding a backend means
  implementing `_kv_get/_put/_put_file/_delete/_list/_exists` (plus ranged
  reads), not re-implementing refs/tags/GC key mapping.
- CLI dispatch is a single command registry (`runner._COMMANDS`).
- Tree-level three-way merge lives in `services/tree_merge.py`.
- `ObjectStore` no longer claims both local-path and remote-URI capabilities;
  no adapter has both.

## [0.5.1] - 2026-10-21

### Added

- **`reflake fsck`** — integrity audit over refs → commits → trees → leaves:
  every node is re-parsed (sorted, duplicate-free, valid names), every
  referenced commit/tree/blob/footer is checked for existence (adaptive:
  probes for small sets, one inventory listing per kind above 64), and
  `--verify-blobs` re-hashes the stored bytes. Exits 1 and lists
  `missing:`/`corrupt:`/byte-mismatch objects; never mutates. Pointer entries
  are counted, not flagged.
- **`scripts/bench_scale.py`** — committed, reproducible scale harness
  (generate/commit/no-op/status/lookup/prefix-listing plus structural object
  counts). `tests/test_scale_budgets.py` (`-m benchmark`) turns it into a
  nightly gate: a no-op commit must write **0** tree objects and a cold
  lookup/prefix listing must read ≤ root + path depth + one shard. The nightly
  workflow also publishes the numbers.
- **Format version 2** in `repo.json`/`config.json`: a repository written by
  0.4.x now fails with "this repository was written by Reflake 0.4.x … tree
  entries changed" instead of a JSON decode error inside a tree walk.

### Changed

- **Optional backends are extras.** Core installs only `blake3`, `msgspec`,
  and `simple-parsing`; `boto3` is `reflake[s3]`, `duckdb`+`pyarrow` are
  `reflake[query]`, `fsspec` is `reflake[vfs]`, and `reflake[all]` is
  everything. `import reflake` imports none of them (asserted by a test), so a
  local-only install drops from ~250 MB of wheels to a few megabytes. A
  command that needs a missing extra reports one actionable line, e.g.
  `S3 object storage needs the optional dependency 'boto3'. Install it with:
  pip install 'reflake[s3]'`.
- `repo.json` is also written by `push` into an empty destination, so a
  repository created by pushing carries its format marker from the first
  commit. `config set identity|parquet_footer|default_branch` now mirrors the
  change into the shared marker (it decides what commits write, so a
  client-local edit would have been silently ineffective).

## [0.5.0] - 2026-10-21

**Format break.** Entry lines, tree fanout, and pointer identity changed.
Repositories written by 0.4.x are not readable by this version; recreate them
(or keep a 0.4.x checkout for migration).

### Changed

- **Trees are canonical.** Leaf lines no longer carry `mtime_ns`
  (`["b", name, hash, size]`, `["m", name, hash, size, source_uri]`, …).
  Identical bytes now produce identical tree hashes on every machine, which is
  what makes commit ids comparable and cross-machine dedupe real. Worktree
  facts live in a client-local **stat cache**
  (`.reflake/cache/stat-cache.json`, `path -> size, mtime, digest`), replacing
  the old `trust_mtime` switch. `config set stat_cache false` disables it.
- **Tree fanout is 2 048 entries per node** (was 10 000). A cold lookup now
  fetches ≈230 KB per level instead of ≈1.1 MB, and the parsed-node cache is
  bounded by *entries* (250 k) instead of node count — a node-count bound let
  wide directories push the cache into the gigabytes.
- **Pointer identity is the source version, not the path**:
  `BLAKE3("<marker>\n<size>")` where the marker is the S3 ETag or a local
  file's mtime. Moving a pointer keeps its identity; re-importing a modified
  source produces a new one, so *drift is visible in the revision graph* and
  `identity verify --drift` is a pure metadata comparison.
- **`add` snapshots content.** Content-mode `add` hashes and stores the blob
  immediately, so `commit` never re-reads the worktree and always commits
  exactly what was staged. Staging payloads are compact JSON. A changed source
  is reported (and the snapshot is still committed).

### Performance

- **Local commits read every file once.** `write_blob_file` is now a pure
  publish; the new `materialize_blob_file` hashes *while* copying. The old
  shape hashed in parallel and then re-read every file single-threaded to copy
  it into the store (76 % of commit wall time on a 10 k-file commit, 1.7× CPU
  per byte). Blobs are also published as copy-on-write clones where the
  filesystem supports it (APFS `clonefile`, btrfs/XFS `FICLONE`).
- **Bounded concurrency everywhere I/O is latency-bound**: blob uploads during
  a commit, sync transfers, restores, and multipart parts
  (`core/concurrency.py`, 16 in flight). Simulated 20 ms RTT: a 1 000-file S3
  commit drops from ~21 s of serial PUTs to 6.1 s.
- **`status` is O(changes)**, not O(dataset): it merge-joins the sorted
  worktree walk against the sorted tree walk, so it holds no flattened tree in
  memory and never opens an unchanged file. 500 MB dataset: 0.53 s → 0.007 s.
  An S3-backed `status` on a clean 1 000-file tree: 0.86 s → 0.07 s.
- **Multipart uploads run parts in parallel** with an 8 MiB part size and a
  128 MiB per-file memory budget (was 64 MiB parts uploaded one at a time).
- **S3→S3 content import copies server-side**: read once to hash, then
  `CopyObject` into the blob key. No second upload, no temp file the size of
  the object.
- **Sharded prefix listings only read the touched shard** (range test on the
  shard pointers). 30 k-file directory: 0.124 s → 0.008 s.
- **Sync planning no longer materializes the destination listing**, only the
  candidates it needs.

### Fixed

- **3-way merge crashed on identical deletions** (`AssertionError` when both
  branches deleted the same path and the containing directory also changed).
  Deleting the same file on both sides is now resolved silently, as it should
  be.
- **`default_branch` was ignored**: `init --default-branch develop` created an
  unborn `develop` ref but committed to `main`.
- **`rm`/`mv` silently resurrected data.** They were metadata-only, so the
  file stayed on disk and the next full commit re-added it (and `mv` left a
  duplicate). Both now update the worktree by default (`--keep-worktree` keeps
  the old behaviour).
- **`restore` left the stat cache cold**, so restored files were re-hashed on
  every subsequent command; it now records the digest (and restores a local
  pointer's mtime) after writing.
- `rm` of a missing path now fails instead of reporting a phantom removal.
- Branch/tag names longer than 200 bytes are rejected instead of surfacing a
  filesystem `ENAMETOOLONG`.
- `merge` reads the target ref fresh (like `reset`) instead of trusting a
  possibly stale client snapshot.

### Added

- **Shared `repo.json`** in the shared scope: `identity`, `parquet_footer`, and
  `default_branch` are repository-wide, so two clients cannot produce
  different trees for identical data. Client config keeps client-only knobs.
- **`reflake clone <remote> [dir]`** — metadata-only by default (`--with-data`
  to fetch blobs), so a virtual dataset is available without moving bytes.
- `pull`/`fetch` gain `--metadata-only`.
- `commit` prints `[branch <short-id>] message` plus added/modified/removed
  counts; `--json` carries the full summary (`CommitId.stats`).
- `ls` prints size and identity mode per entry.
- Global `--repo`/`--json` work before *or* after the command.
- Consistent argument order: paths are positional, refs are `--ref`
  (`cat <path> --ref`, `restore [<path>...] --ref`); `merge <source>
  [<target>]` defaults to the current branch.
- `status`/`commit` report skipped symbolic links instead of dropping them
  silently.

### Removed

- `src/reflake/cli.py` — 1 732 lines of dead code shadowed by the
  `reflake.cli` package since 0.4.0.
- `trust_mtime` config key (superseded by `stat_cache`).
- Package-root exports `build_parser`, `run_cli`, `StageChange`, `FileEntry`,
  the config classes, and `DEFAULT_CHUNK_SIZE`; the documented stable surface
  is now what `__all__` says it is.

## Unreleased

### Added

- **Tags (`refs/tags/*`)** — `reflake tag <name> [--ref <branch|commit>]`
  creates an immutable pin (default: current branch head); `tag` / `tag -l`
  lists, `tag -d` deletes. Tags resolve everywhere a ref is accepted (`log`,
  `diff`, `restore`, `query scan --ref`, and `push`/`pull`/`fetch --ref`),
  are transferred explicitly by push/pull, and are GC roots, so a pinned
  commit survives branch moves until the tag is deleted. Branches and tags
  use independent namespaces; a born branch wins name resolution.

## [0.4.0] - 2026-10-03

### Added

- **`reflake query scan "<where>"`** — executes a prune plan instead of just
  reporting it: reads only the kept row groups (ranged reads: local file
  handles, or S3 `Range` GETs through the repository client), applies the
  exact predicate, and streams matching rows as JSONL. Flags: `--ref`,
  `--path`, `--limit` (stops early; unread row groups are never fetched),
  `--explain` (plan only, zero data bytes), `--verify` (full-hash-check each
  content blob first), `--strict` (fail on unreachable pointer sources).
  `--json` emits a `{stats, rows}` envelope with `bytes_fetched`,
  `bytes_total`, `requests`, and row groups kept/total. Example: a selective
  predicate on a 1M-row / 9.4 MiB parquet (98 row groups) returns 1000 rows
  after fetching 132,269 of 9,847,615 bytes in 2 ranged reads — 98.7% saved.
- **Pointer entries are scannable through their `source_uri`** without
  promoting first. Missing or unreachable sources are skipped and counted
  (with a stderr warning), or raise under `--strict`. Entries without footer
  stats are read fully and counted as full scans; non-parquet entries are
  skipped (counted); a predicate column missing from a file's schema raises
  `ValueError` listing the file (typo protection), and a type-incompatible
  literal applies no filtering and is reported under `inapplicable`.
- **`core/query/execute.py`** (`execute_scan`, `ScanStats`, `Scan`) and
  **`core/objects/rangefile.py`** (`RangeFile`, local/S3/source openers): a
  seekable ranged file object with byte/request accounting, consumed by
  pyarrow. The store surface gains `BlobRangeReader.read_blob_range` on both
  adapters (`objects/rangefile.py` uses closed ranges; pyarrow serializes
  reads via `PyReadableFile`'s lock, and scans read row groups with
  `use_threads=False`).
- New tests (`tests/test_query_scan.py`): exact rows vs DuckDB `WHERE`
  (including NULL semantics), bytes bounded by kept row groups + footer tail,
  `--explain` fetching zero data bytes, missing-column errors, no-footer full
  scans, pointer source scanning/skipping/strict, CLI output modes, fake-S3
  only-kept-range assertions, and a benchmark-marked bytes-saved scaling test.
- **DuckDB over `reflake://`**: `ReflakeFileSystem` registers with
  `duckdb.register_filesystem(...)`, so SQL reads datasets directly through
  the VFS (`read_parquet('reflake://dataset@ref/path')`) with DuckDB's own
  pushdown. VFS files are now seekable ranged readers (local file handles or
  S3 `Range` GETs), replacing the whole-stream wrapper classes.
- **Parquet export provenance**: `query build --parquet` stamps the exported
  index file with `origin=reflake` and `commit_id=<commit>` kv metadata
  (readable via DuckDB's `parquet_kv_metadata(...)` or pyarrow), so derived
  files stay traceable to their commit.

### Changed

- `pyarrow` is now a hard dependency — scanning is a core product feature, not
  an optional extra.
- `plan_pruned_scan` and `execute_scan` share one per-file planner
  (`plan_pruned_file`), so pruning decisions cannot drift between the report
  and execution.
- `ObjectStore`/`RepositoryStore` protocols include `BlobRangeReader`.
- Internal cleanup: one prefix-match rule (`entry_codec.matches_logical_path`,
  replacing the duplicate `matches_prefix` and `repository_support` copies), a
  type→name registry for CLI command naming instead of an isinstance ladder,
  and a `SeekableReader` protocol for footer parsing so real file objects and
  ranged files both type-check. The CLI is now a `reflake.cli` package
  (`args`/`runner` plus one module per command group), option help is
  generated from field comments, and positional arguments render real names.
  Footer capture now reads through pyarrow's parquet reader (the hand-rolled
  thrift decoder is gone — ~320 lines removed), and byte-array bounds are
  captured only when the writer marks them exact: pyarrow/parquet-cpp does,
  DuckDB omits the flags, so flagless string stats are conservatively
  inapplicable instead of risking a wrong prune. Numeric bounds always apply.

### Removed

- **`reflake query prune`** — folded into `query scan --explain` (the same
  pruning plan, one command): use
  `reflake query scan --explain "<where>" [--ref REF] [--path PATH]`.

### Fixed

- **S3-sourced parquet ingest now captures footer stats.** `add s3://…` went
  through the non-seekable S3 streaming body (`StreamingBody.seek` raises
  `UnsupportedOperation`, swallowed by the best-effort wrapper) and
  `import_s3` skipped capture entirely, so S3-ingested parquet silently had no
  footers and could never prune. Footer capture now reads through the same
  ranged file object as scans (local file handles or S3 `Range` GETs).

## [0.3.0] - 2026-09-24

### Added

- **Invariant fuzz test** (`tests/test_invariants.py`): randomized sequences of
  commit / staged add / rm / mv / reset / branch / merge with tree sharding
  forced on; after every step it asserts that every reachable commit and tree
  parses, is duplicate-free, and references only existing objects. It found
  the branch-namespace collision fixed below on its first run.
- **`scripts/profile_gc.py`**: GC benchmark harness (orphan-heavy and
  reachable-heavy modes, optional tracemalloc live/peak accounting).
- **Nightly benchmark job** in CI (`schedule` + `workflow_dispatch`, excluded
  from PR runs); the S3 integration job already runs on every push/PR.
- **`reflake reset <ref>`** — move a branch pointer to any existing commit or
  ref (undo/redo) with a compare-and-set, without touching the worktree.
  Staged changes survive (with a warning); every move lands in the reflog.
  Library: `ReflakeRepository.reset()` returning `ResetResult`.
- **`reflake branch -d/--delete <name>`** — delete a branch by CAS-ing its ref
  to unborn; the name can be re-created afterwards. Deleting the current
  branch is refused.
- **Hierarchical branch names** (`feature/nightly-ingest`). Client-state
  filenames encode the name (`feature%2Fx`), local ref listing recurses, and
  the new validator rejects empty/`.`/`..`/leading-dot/consecutive-dot
  segments.
- **`identity verify --drift`** — metadata-only drift detection for pointer
  entries: one HEAD per entry, never a source byte read. Pointer entries
  imported from S3 now record the source ETag (optional trailing field on
  `m`/`mp` tree lines), and drift compares size + ETag (or last-modified for
  local-file sources).
- **`--ref <branch>` for `identity verify` / `identity promote`**, so a shared
  branch can be audited without changing the client's current branch.
- **Ignore rules**: worktree walks skip `.reflake/` and `.git/` by default and
  honor `.reflakeignore` (comments, `!` re-include, directory patterns,
  `*`/`?`/`**`, anchored patterns). Explicitly named paths are always staged.
- **GC grace window**: `gc --prune` never deletes objects younger than
  `gc_grace_seconds` (config, default 24h; `--grace-seconds` overrides),
  closing the mark-and-sweep race with a writer that has published objects
  but not yet CAS'd its ref. Unknown ages are treated as young; the CLI and
  JSON report `skipped_young`.
- **Multipart uploads and streaming downloads** for large blobs (64 MiB
  threshold): files are never buffered whole, the 5 GiB single-PUT ceiling is
  gone, and stream uploads verify the content hash *before* completing the
  upload (a mismatch aborts).
- **`restore` streams and verifies**: blobs are hashed while streaming into a
  temp file and renamed into place only when the digest matches.
- `--json` support for `branch`, `checkout`, `init`, `config`, `restore`,
  `reset`, and `transfer` (all structured commands are now covered).
- New domain errors `SourceNotFoundError` (missing source input) and
  `CorruptCommitError` (unparseable commit object).

### Changed

- **The GC sweep is streaming and bounded.** `gc` accepts an `inventory`
  existence source (`ObjectInventory`, defaulting to the repository store —
  the seam a future S3 Inventory adapter plugs into), tests membership
  against the reachable sets *as it lists*, and deletes in ≤1000-key batches
  on the way through. There is no `dict(stored)`/`set(stored)` copy and no
  per-subtree leaf-ref memo any more: leaf references are harvested once per
  unique tree node, so memory is proportional to the reachable sets, not to
  the store listing or to `files × depth`.
- Sweeps are idempotent and re-runnable: there is no cursor state to corrupt,
  and an entry a crashed sweep skipped is found by the next one. Leaking
  garbage is allowed; deleting live data never is.
- Local blob shards are snapshotted per directory while listing so deleting
  during iteration cannot skip siblings; emptied shard directories are
  removed best-effort.
- Sync planning (`push`/`pull`) walks the tree DAG once per unique node
  (shared seen set) instead of re-walking it per commit.
- **A missing *source* now exits 1 (validation), not 3** — exit 3 is reserved
  for missing repository refs/objects; the runbook and README say so.
- **Tree nodes are validated before they are written** (sorted, duplicate-free,
  single-component names): an invalid node can no longer be published and
  poisoned by a ref, the second shard-class corruption bug this guards
  against.
- `mv` refuses a destination whose parent path is a file, instead of
  silently replacing that leaf; staging a path and a path below it (`a` and
  `a/b`) is rejected at `add`.
- Staged local sources record size + mtime; `commit` warns when a staged
  source changed before the commit (staging is a recipe — the commit contains
  commit-time bytes).
- Ancestor checks, merge-base, `log` ordering and sync sorting derive
  generations for commits that predate the `generation` field instead of
  treating "missing" as zero.
- S3 source access (`add s3://…`, pointer reads/promotes) reuses the S3-backed
  repository's configured client/endpoint instead of building a default
  client.
- Tree caches are shared per store (one parsed copy per tree object per
  process instead of four independent caches).
- Interrupted multipart uploads are aborted (no orphaned parts).

### Fixed

- **Staged splice corruption (P0): a staged directory (or `mv`) landing on a
  committed leaf wrote a node with two entries of the same name.** The commit
  succeeded and the branch head became unparseable for every reader. Both
  shape-change directions now replace correctly, and the new write-time
  validation turns any future occurrence into a loud error before the ref
  moves.
- **S3 GC could never see blobs or commits.** Empty object ids built listing
  prefixes through `blob_relpath()`/`""`, producing `blobs/.` and
  `commits/.json` — prefixes that match nothing. `gc --prune` on S3 silently
  reported zero blob/commit orphans, and large sync plans treated every
  existing blob as missing (re-upload attempts that `IfNoneMatch` then
  discarded). Empty ids now yield clean directory prefixes (`blobs/`,
  `commits/`, …), with a regression test.
- **Branch namespace collisions.** Creating `feature` next to `feature/x`
  crashed with `IsADirectoryError` on local repositories (reading a ref path
  that is a directory) and was silently permitted on S3, diverging the two
  backends. Both orders are now rejected up front with a clear `ValueError`,
  and `read_branch_ref` treats a directory entry as "no such ref" rather than
  crashing.
- `S3ObjectStore.write_blob_file`/`write_blob_stream` no longer load whole
  objects into memory (transfer backend `upload` used `Path.read_bytes()`).
- `ReflakeRepository.log` still lists legacy histories after the generation
  change (root commits legitimately have generation 0).

### Removed

- **The package root re-exports only the documented stable surface** (stores,
  protocols, codec, pruning internals, config helpers); import internals from
  `reflake.core` explicitly if you need them.
- `write_branch_ref` is no longer part of the `RefCas` protocol — every ref
  mutation must go through compare-and-set.

## [0.2.1] - 2026-09-10

### Deprecated

- **v0.2.0** is deprecated and superseded by 0.2.1 — it corrupts full commits
  in directories with more than 10k entries (sharded directories). See the
  notice under 0.2.0 below.

### Fixed

- **`identity promote` keeps parquet footer stats.** Promotion rewrote
  pointer entries with the plain-blob kind, so an `mp` entry (stats attached)
  became `b` and every promoted file silently lost its row-group statistics —
  pruning stopped working on exactly the files that had been prepared for it.
- **Nested shards can no longer be written.** Rebuilding a shard body through
  the general builder re-sharded it once the range held `MAX_TREE_ENTRIES + 1`
  entries, producing shard pointers inside a shard; later operations then saw
  duplicate/misplaced names. Shard bodies are now written as plain nodes, and
  an overflowing range splits into two balanced sibling shards.
- **A staged file can replace a directory (and vice versa) in one splice.**
  The splice loop kept the existing subtree and then appended the new leaf,
  writing a node with two identical names (unparseable tree stream).
- **Sharded directories no longer corrupt full commits.** A directory with
  more than 10k entries is stored as name-range shard subtrees; the full
  commit path merged parent *shard pointers* as if they were named children.
  Depending on which file changed, this either silently dropped parent-only
  entries or produced duplicate paths and an unsorted tree stream (breaking
  `verify`, `promote`, and analytical indexing). Parent-directory resolution
  now expands shards to real children, and `_prune_tree` tests removal
  prefixes against real names. Regression suite: `tests/test_sharded_directories.py`.
- **Opening a repository no longer mutates it.** `RefManager` used to write
  an empty ref for the default branch, which also "created" nonexistent S3
  prefixes on open. Missing branches are now *unborn*: staging works, the ref
  is created by the first commit (CAS `expected=None`).
- **`verify` is strictly read-only.** Dry-run audits no longer build or write
  tree objects; only `promote` materializes and commits.
- **Path-prefix matching is component-aware everywhere.** Tree walks, VFS
  listings, and staged overlays now use the same rule as `rm`/`mv`
  (`a/b` matches `a/b` and `a/b/…`, never `a/bc`), so staged and committed
  paths can no longer disagree.
- **CLI usage errors exit 1**, not 2 (2 is reserved for retryable conflicts).
  Sync endpoint misuse raises `TransferEndpointError` instead of `TypeError`.
- **`log` shows the full parent DAG** (merged-in commits are no longer
  hidden by a first-parent-only walk).
- **`restore --path <dir>` restores directory prefixes**, and unknown paths
  fail with exit 3 instead of silently restoring nothing.
- **Blob reads are hash-verified** (`read_blob`/`cat`/`restore`), and s5cmd
  batch downloads re-hash blobs after transfer; s5cmd failures surface as
  `StorageUnavailableError` (never `CalledProcessError`).
- **Pruning parser**: `AND` inside quoted literals is no longer a clause
  separator, and binary/INT96 min-max bounds are dropped instead of compared
  in the wrong domain (pruning stays conservative).
- **GC walks shared subtrees once** (per-tree leaf-reference memo) instead of
  re-walking the tree DAG per commit.
- **Tree cache eviction** no longer stops at the first pinned entry.
- **Merge base is the nearest common ancestor.** `merge` used to walk the
  first-parent chain, so merging after a shared commit could report false
  conflicts for files that only one side had touched since the divergence.
  The new walk is generation-ordered over both frontiers and stops at the
  first commit reachable from both sides.

### Changed

- **Commits, splices, merges, diffs and prunes touch O(changed paths).**
  - Unchanged directory nodes (and, in sharded directories, unchanged shard
    bodies) are detected by content hash and never written: committing one
    changed file in a 50-directory repository now PUTs 2 tree nodes instead
    of 51. Full commits that change nothing PUT none.
  - Staged adds/removals in a sharded directory rewrite only the shard whose
    name range contains the touched paths (binary search per name), and
    removal pruning tests removal prefixes against shard ranges before
    loading anything.
  - Merging branches that changed different ranges of the same huge
    directory compares shard pointers pairwise and reads no shard bodies at
    all; only ranges that both sides changed are descended into.
  - `identity promote` splices materialized entries into the existing tree
    instead of rebuilding it from a flattened walk.
- **New or changed worktree files are hashed in parallel** (up to 8 workers;
  blake3 releases the GIL), measured at ~2.5x on a 20k-file ingest.
- **`trust_mtime` config key** (off by default): reuse a content entry whose
  size *and* `mtime_ns` match the worktree file without re-hashing it. Trade
  -off: a same-size, same-mtime edit is not detected.
- **`query prune` accepts a footer cache.** Footer stats are
  content-addressed, so repeat scans of the same revision read no footers at
  all.
- **GC deletes in batches** (`DeleteObjects`, up to 1000 keys per request)
  instead of one request per object.
- **Analytical index keeps its CSV ingestion.** Benchmarked: 50k rows take
  ~0.3s via the manifest CSV but ~46s via parametrized `INSERT`s (even in 10k
  batches) on the pinned DuckDB, so the intermediate CSV is the fast path,
  not a shortcut.

- **`merge` is tree-level and O(changed directories).** It compares
  content-addressed subtree hashes and short-circuits whenever a directory is
  unchanged on one side, so the tree is never flattened: merging two branches
  that each changed one file in a 10k-entry / 400-directory repository costs
  2 tree reads and 1 tree write (previously every directory was re-walked and
  re-materialized). Conflict rules are unchanged: one-sided changes win,
  delete/modify and file↔directory shape changes conflict with the offending
  paths, and identical add/add is accepted.
- **`verify`/`promote` are now nested under `reflake identity`** (breaking CLI
  change): `reflake identity verify` (read-only audit; exit 1 while
  unverifiable entries remain) and `reflake identity promote` (materialize
  blobs + promotion commit). The library methods `repo.verify()` /
  `repo.promote()` are unchanged, and the JSON payloads keep their fields.
- **Transfer planning is adaptive**: small plans probe object existence
  per object; plans above 64 candidates list the destination inventory once
  per object kind (one paginated listing instead of N HEAD requests). Commit
  collection uses the same strategy.
- **`commit` warns about unverifiable revisions when staged pointer entries
  are committed**, not only when the repository default identity is `pointer`.
- **Benchmarks are excluded from the default test run** (`pytest -m benchmark`
  to run them); CI runs `-m "not integration and not benchmark"`.

### Removed

- Top-level `reflake verify` / `reflake promote` (moved under `identity`).
- Dead v1-era surface: `ManifestReader`/`ManifestWriter`/`build_manifest_entries`,
  `LocalStorageBackend`/`StorageBackend`, the derived-manifest block index
  (`derived.py`, `lookup_derived_entry`), `merge_sorted_streams`,
  `Entry.from_dict`, `SUPPORTED_IDENTITY_MODES`, `StageStatus.modified`, and
  `TreeCache.pin`/`unpin`.
- `PLAN_PROGRESS.md` (stale duplicate of `docs/architecture.md`).
- Stale v1-era `.reflake/` state that had been committed into the source tree
  (`config.json`, refs, staging leftovers). `.reflake/` is now git-ignored:
  runtime state must never be committed.

## [0.2.0] - 2026-09-08

> **Deprecated — superseded by 0.2.1.** This release corrupts full commits in
> directories with more than 10k entries (sharded directories) and can drop
> parquet footer statistics on `identity promote`. Use 0.2.1 or later.

### Breaking pre-1.0 cleanup

No backcompat is kept for anything below — this is the last window for it.

- **Commit IDs are content-only**: `id = blake3(message, tree, parents)`.
  `branch`, `generation` (DAG-derivable perf hint, still stored), and
  `created_at` are recorded, not hashed — identical content yields identical
  ids across branches and retries are idempotent. Stored commit objects are
  compact canonical JSON instead of pretty-printed (parsed identically).
- **Identity modes renamed**: `blake3` → `content`, `meta` → `pointer`
  (persisted in every entry, CLI `--identity`, and config). The algorithm
  name no longer leaks into UX; `pointer` says what it is.
- **Single `Entry` record** (`core/entry_codec.py`): the `LeafRecord` /
  `ManifestEntry` / `TreeEntry` trio is gone — one frozen dataclass with
  `kind`-derived `identity_mode`/`blob_hash`, plus `CorruptEntryError` to
  distinguish unparseable lines from invalid entries. Validation is kept off
  the hot path: C-speed hex/path checks, and a plain `encode_leaf_parts()`
  serializer for producer-guaranteed values — every `Entry` instance stays
  valid, no exceptions. The 1M-file commit benchmark holds at ~19k files/sec.
- **CAS on commit ids, version tokens deleted**: `BranchRefState` is
  `(branch, commit_id)`; `compare_and_set_branch_ref` takes only
  `expected_commit_id` (`None` = must-not-exist). S3 keeps its ETag purely
  internal. Client snapshots, `RefManager` caches, and the ETag-quoting code
  collapse accordingly.
- **`branch_path()` removed** from the store protocol (`RefManager.branch()`
  returns the branch name); local locking is portable (`fcntl`/`msvcrt`).
- **`TransferPlan` replaces batch tuples**: `BlobTransferBackend` now has one
  `transfer(plan)` entry point with a `direction` enum; s5cmd rejects paths
  containing newlines (line-delimited manifest injection hardening).
- **Open never mutates**: `open_repository()` defaults to `must_exist=True`
  (`NotARepositoryError` otherwise); all creation goes through new
  `init_repository()` (idempotent, git-style) / `create_repository()`.
  The implicit default-config write on open is gone. `pull`/`fetch` bootstrap
  an empty local dir (clone flow); `push` requires a repo.
- **Global `--repo` / `--json`** (`reflake --repo <uri> [--json] <command>`);
  per-command copies removed.
- **`catalog` → `branches`** (plus `ls` alias for `list`).
- **`verify` is read-only** (exits non-zero while pointer entries remain);
  new **`promote`** command does the materializing commit.
- **Exit-code contract**: `0` ok · `1` usage/validation · `2` retryable
  conflict (`RefConflictError`, `NonFastForwardError`, `MergeConflictError`)
  · `3` missing ref/object; `--json` failures emit an error envelope on
  stderr.
- **Public Python API frozen** (see README): `init/create/open_repository`,
  `ReflakeRepository`, `ReflakeFileSystem`, `push`/`pull`/`fetch`, error
  types. `core.services` / `core.objects` internals carry no stability
  guarantees.

### Changed

- **Deterministic commit IDs**: the commit id now hashes only content
  — `created_at` is recorded in the payload but excluded from the hash, so
  identical content yields identical ids and retries are idempotent. Stored
  commit objects are now compact canonical JSON instead of pretty-printed
  (parsed identically). Old commits remain readable; only newly created ids
  use the new scheme.
- **Structural refactor — `TreeInspector` split from `TreeWriter`**:
  GC enumeration (`iter_tree_hashes`, `iter_leaf_refs`) and the
  derived-manifest cache live in `core/services/tree_inspect.py`;
  `TreeWriter` keeps thin delegating methods, so existing callers are
  unaffected and new code can depend on the read-only inspector.
- **Structural refactor — transfer endpoints out of `StoreInventory`**:
  `object_path` / `object_uri` moved to `HasLocalPath` / `HasRemoteURI`;
  `S3ObjectStore` no longer raises `NotImplementedError` for a method it
  cannot provide, and sync planning fails with a clear `TypeError` instead.
  Services now annotate narrow compositions (`RefObjectStore`,
  `ContentQueryStore`, `QueryRefStore`, `RepositoryStore`).
- **Batch sync is direction-aware**: `BlobTransferBackend` executes a
  `TransferPlan` (`direction` + items) through one `transfer()` entry point;
  `pull`/`fetch` through `s5cmd` no longer issue uploads for downloads, and
  batch paths are rejected if they contain newlines.
- Local blob writes are atomic (temp file + rename, verified hash) and
  hash-verified on write (`ValueError` on mismatch, no partial residue);
  the S3 buffered transfer path verifies too. Fixes torn-blob poisoning
  where a crashed write could stick forever behind `if_missing` guards.
- **Structural refactor — capability-split store protocols**: `ObjectStore` is
  now the composition of `ObjectIO`, `RefCas`, `TreeQuery`, and
  `StoreInventory`; services annotate against the narrow capability they use
  (e.g. sync transfers and footer capture depend on `ObjectIO` only).
- **Structural refactor — unified key-space**: `layout.object_relative_key()`
  is the single mapping from `(kind, id)` to a repository-relative location;
  the local filesystem layout and S3 key scheme both derive from it and can no
  longer drift.
- **Structural refactor — client state out of the shared refs namespace**:
  per-branch snapshots moved from `refs/heads/<branch>.json` to
  `state/branch-snapshots/<branch>.json`, so client-local files can never be
  mistaken for branch pointers (`iter_branches` no longer filters `.json`).
  Existing alpha clones with stale snapshot files can delete them safely.
- **`merge_sorted_streams` helper**: canonical k-way merge of path-sorted
  entry streams; staged overlays now build on it, keeping the tree sortedness
  invariant in one place.
- **Unified leaf-entry codec** (`core/entry_codec.py`): kind derivation, shape
  dispatch, field rules, encoding, and decoding now live in exactly one module
  shared by manifests and trees; adding a leaf attribute touches the codec and
  the record types instead of every serializer.
- **Slimmer entries, then a single `Entry`** *(breaking)*: `identity_value`
  and `blob_hash` were derived properties first (identity is always `hash`;
  the blob hash exists exactly when the entry is content-backed), then the
  whole `LeafRecord` / `ManifestEntry` / `TreeEntry` trio collapsed into one
  `Entry` record. Blob-backed entries can no longer carry `source_uri` —
  previously it was stored in memory but silently dropped on serialization.
- **Repository facade removal** *(breaking)*: the ~20 module-level convenience
  functions (`commit(root, ...)`, `add(root, ...)`, `cat`, `catalog`, …) are
  gone; the Python API is `open_repository()` plus `ReflakeRepository`
  methods, which now include `move_staged`, `cat`, `reflog`, and `branches`.
  `repository_ops` imports its types from `domain`, eliminating all runtime
  circular imports.
- New typed domain errors: `UnknownRefError`, `EmptyBranchError`,
  `UnknownCommitError` (all `ReflakeError` subclasses) replace bare
  `ValueError`s with magic strings.
- `BlobTransferBackend` gains `supports_batch()` / `upload_batch()` so sync no
  longer dispatches on backend class names.
- The three-way metadata merge streams merged entries into tree construction
  instead of materializing the full result in memory.
- `status --working-tree` skips content hashing when file sizes already differ.
- Removed dead code: unused `RepositoryObjectKind` members, duplicate
  `AnalyticalIndexPaths` definition, unreachable manifest validation branches,
  and the hidden `_leftover_additions_dirs` side channel.
- **CI quality gates**: `ruff check` + `pyrefly check` run on every push/PR,
  tests matrix across Python 3.11/3.12/3.13, clean-tree check ignores `dist/`,
  CI concurrency cancels superseded runs. `bench/bench.txt` moved out of
  `.github/workflows/`.
- **Operator runbook rewritten** for the v2 tree model and CAS-only
  concurrency: lock/`manifests/*.idx` procedures removed, `trees/` +
  `footers/` backup layout, `gc --prune` and footer-backfill operations
  documented.

### Fixed

- **`gc --prune` no longer deletes merged lineage**: reachability now walks
  *all* commit parents (BFS from every branch head) instead of the
  first-parent chain, so second parents of 3-way merge commits — and their
  trees/blobs — survive pruning. Tree walks are memoized across commits.
- **`commit --staged` no longer fails when a newly staged path sorts before an
  existing one**: the staged overlay now merges the parent tree and the
  additions as two sorted streams instead of appending leftovers at the end.
- **Merge-aware ancestry everywhere**: `is_ancestor`, fast-forward checks,
  merge-base computation, and push/pull commit collection now traverse *all*
  parent edges. Previously only first parents were walked, so after a 3-way
  merge a branch could not fast-forward to its own merge commit, and push
  silently omitted the merged-in lineage's commits.
- **`S3Config.endpoint_url` is now honored** when building boto3 clients and
  s5cmd invocations (previously stored but ignored; only ambient AWS env config
  worked).
- Source-URI reads for `file://` URIs decode percent-escaped paths, so files
  with quotes or spaces in their names can be staged, restored, and read back.
- Temp files are cleaned up when blob ingestion from a source URI or S3 stream
  is interrupted mid-copy.
- Derived-manifest index keys are extracted with real JSON parsing, so paths
  containing quote characters no longer corrupt block lookups.
- Local commits, branch refs, and repository config are written atomically
  (temp file + rename), preventing torn objects on crash.
- `transfer --execute` runs generated commands via argument lists instead of
  `shell=True`.
- `reflake gc`, sync planning, and tree-walk lookups are fully covered by the
  `ObjectStore` protocol; the type checker reports zero errors again.

## [0.1.0] - 2026-08-16

### Added

- **Footer-stats pruning engine (rev. 3, docs/architecture.md §4)**: `reflake query
  prune <ref> <path> --where "col >= x"` selects the parquet row groups that may
  match an AND-composed predicate (`= != < <= > >= IS NULL IS NOT NULL`) using only
  the compact `footers/<hash>` stats objects — no data bytes are read. Exposed as
  `parse_where_clause` / `prune_row_groups` / `plan_pruned_scan` in
  `core/query/pruning.py`; unknown columns and type mismatches keep row groups
  conservatively.
- **Store unification (rev. 3, §12)**: `core/repository_store/` and `core/storage/`
  are merged into `core/objects/` — one `ObjectStore` protocol
  (`objects/base.py`), two adapters (`LocalObjectStore`, `S3ObjectStore`), plus
  `backends.py` (storage/transfer protocols), `source.py` (source-URI access,
  `S3StorageBackend`), and `transfer.py` (boto3/s5cmd blob transfer).
- **Parquet footer capture (P1)**: with `config set parquet_footer true`, parquet
  files get a compact footer-stats object (schema hash + per-row-group column
  min/max/nulls, hand-decoded from the thrift-compact `FileMetaData`) stored
  under `footers/<hash>` and referenced from new `bp`/`mp` tree entries —
  enabling row-group pruning without reading object bytes. Unchanged files are
  backfilled on the next commit; `verify`-style re-scan can backfill later.
- `reflake cat <ref> <path>` prints a file's bytes from a ref; `list`, `cat`,
  `diff`, `log`, and `query` work on virtual refs (S3 URIs) without a local
  worktree.
- Streaming S3 import with metadata identity mode and repeatable path filters.
- Staged add support for arbitrary local files, directories, S3 objects, and S3 prefixes.
- Real S3 integration coverage for remote repository flows.
- AGPL-3.0-or-later licensing, attribution notice, and funding metadata for the first public release.
- **Tree-based object model (v2, P0 of `docs/architecture.md`)**: commits now
  build Merkle tree DAGs (`trees/`) instead of full JSONL manifests. Exact
  lookups descend the path chain through a client-side content-addressed
  tree cache (0–1 GETs warm); prefix/bulk listings stream from pruned
  subtree walks (O(matches + depth)); the `.idx` sidecar and embedded
  `commit.manifest_index` are gone.
- Derived manifests: a tree can be flattened to a JSONL manifest with block
  offsets, cached per-client keyed by the root-tree hash, for
  latency-critical point lookups (`export_derived_manifest`,
  `lookup_derived_entry`).
- Directory fanout is bounded (10k entries); oversized directories split
  into name-range shard subtrees, keeping tree depth ≤ ~4–5 at 100M entries.
- `commit --staged` re-applies the staged overlay onto a new parent and
  retries the CAS when a peer advanced the branch (P0 conflict-retry
  contract, `docs/architecture.md` §6).

### Changed

- **3-way metadata merge (P3, §9)**: diverged branches merge instead of
  erroring — `merge` computes the merge base (LCA), streams base/ours/theirs
  trees with standard merge rules (auto-keep identical additions, take the
  changed side, drop double-removals), and creates a merge commit with two
  parents when histories diverge; conflicting paths raise
  `MergeConflictError` with the offending paths.
- `reflake reflog` (P3): every successful ref update is recorded per-branch in
  client state (old → new commit, operation, timestamp); `reflake catalog`
  lists branches with their heads and messages.
- **Plan-then-batch sync (P2, §7)**: `push`/`pull`/`fetch` now compute the exact
  missing-object set (commits, trees, footers, blobs) as a transfer plan and
  execute it in one batch through the s5cmd backend (manifest file) or
  per-object through boto3, with an optional progress callback. Parquet
  footer stats objects now sync too.
- **Adapter error translation (P2, §8)**: the S3 adapters raise domain errors
  (`ObjectMissingError`, `PreconditionFailedError`, `StorageUnavailableError`,
  all `ReflakeError` subclasses) instead of raw botocore exceptions; the CLI no
  longer special-cases `BotoCoreError`/`ClientError`.
- `reflake gc` (P2, §11): audit-only by default — computes the reachable set
  from all refs (commit DAG → trees → blobs/footers) and reports orphans;
  `--prune` deletes them.
- `filesystem.py` moved to the `core/vfs/` package; `index.py` moved to the
  `core/query/` package (DuckDB catalog now carries a `footer` column); the
  CLI subcommand `index build` is now `query build`.
- `CommitObject` is now `{id, message, tree, parents: [...], created_at,
  branch, generation}`; the `manifest`/`parent`/`manifest_index` fields are
  gone. `SnapshotWriter` is replaced by `TreeWriter`
  (`services/tree.py`).
- Stores are `ObjectStore + RefStore + TreeQuerier`; S3 branch-lock
  machinery (locks, `lock list`, `lock cleanup`) is removed — version-token
  CAS is the only safety primitive.
- Full commits preserve parent-only entries and staged additions (v1 merge
  semantics); deletions require explicit staging, as before.
- Commit creation is faster than v1 in metadata mode (no per-file entry
  objects; ~48k files/sec on the 200k-file meta benchmark).
- CLI examples and tests now prefer `--repo` repository selection semantics.
- Client-local state writes now use atomic replace semantics for HEAD and staging payloads.
- Manifest index prefix iteration now streams rows instead of materializing full result sets.
- Manifest exact-path and prefix lookups now fall back to a full manifest scan when no index is available, so legacy or index-less repositories remain fully readable.
- `status(ref=...)` working-tree comparison now honors the requested branch instead of always comparing against the currently checked-out branch.
- The `RepositoryStore` contract is now split into focused `ObjectStore`, `RefStore`, `ManifestIndexStore`, and `ManifestQuerier` protocols, with `RepositoryStore` kept as the composed facade for compatibility.
- Manifest index lookups are deduplicated into a single shared implementation (`repository_store/manifest_query.py`) used by both local and S3 stores.
- Commit creation no longer relies on `_last_manifest_index` instance state; the manifest index is threaded explicitly through manifest writing and commit creation.
- S3 blob writes via streams (`push`/`pull`/`fetch`) now honor the configured blob transfer backend, so `s5cmd` accelerates sync transfers.
- The in-process commit cache is now bounded (LRU-style) instead of growing without limit.
- `ReflakeRepository` is now a facade over four focused collaborator services (`RefManager`, `SnapshotWriter`, `StagingArea`, `EntryFactory` in `core/services/`); the god-object class was split from ~1650 to ~790 lines and `repository_ops.py` no longer reaches into repository internals.

### Removed

- Removed `manifest_index.py`, `manifest_query.py`, `.idx` sidecars, the embedded manifest index, and the index/fallback decision tree.
- Removed the `reflake import` command; S3 ingress is now staged via `reflake add ... s3://... [--identity meta --as ...]` followed by `reflake commit --staged`.
- Removed `--identity` from `reflake commit`; the commit identity mode is now configured with `reflake config set identity meta`, or set per stage with `reflake add --identity ...`.
- Removed the direct-commit `-m/--message` flag from `reflake rm` and `reflake mv`; metadata-only mutations are staged and committed with `reflake commit --staged`.
- Removed `--ref` from `reflake verify` and `reflake index build`; both now target the current branch.
- Removed `reflake index query` and `reflake index drop`; `reflake index build` remains and the produced DuckDB database can be queried with the DuckDB CLI.

### Fixed

- Manifest parsing now validates entry shape, digests, and metadata-only invariants with line-aware errors.
- Commit creation is back to near-pre-refactor throughput: the commit hot loop now streams serialized manifest lines from the worktree instead of constructing and validating a `ManifestEntry` object per file (~2× faster for metadata-only commits; validated again on read).
- CLI commands now return clean `... error:` messages for common validation, filesystem, and object-storage failures instead of raw tracebacks.
- Corrupt S3-hosted manifest lines now surface actionable validation errors.
