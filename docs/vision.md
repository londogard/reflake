# Reflake — Vision & Design Principles

> **One line:** Reflake is a serverless, object-storage-first data versioning engine: Git-like history for datasets where the only infrastructure you need is a folder or an object-storage bucket, all intelligence lives in metadata, and data bytes move only when you ask for them.

*(Note: This document captures Reflake's product vision and core invariants as of **v0.8**. Earlier v0.2–v0.6 drafts that referenced bespoke `boto3`/`s5cmd` adapters, on-disk `staging/` overlays, and custom `query scan` row-group pruning were superseded in v0.7–v0.8 by the unified `obstore` backend, direct/transactional commits, and DuckDB/Polars/PyArrow over `reflake://`.)*

---

## 1. The Problem

Datasets live in object storage, yet workflows around them are still ad-hoc filesystem workflows:

- *"Which version of the data produced this model?"* is answered by folder naming conventions, not a verifiable version graph.
- Branching a multi-terabyte dataset to test a pipeline change requires either a full bucket copy or standing up a versioning proxy server (like lakeFS + Postgres).
- Table formats (Iceberg, Delta) give snapshot semantics for **one table**, not for a directory tree of arbitrary files (Parquet + images + audio + JSON + model checkpoints).

## 2. The Bet

1. **Canonical storage stays boring and immutable.** Content-addressed blobs (`blobs/<hh>/<rest>`, Blake3), written once, never mutated, never reorganized into custom tarballs.
2. **All intelligence is metadata.** History is a content-addressed commit DAG pointing at fixed 256-hash-bucket Merkle trees (`trees/<hash>`). Branching, diffing, merging, moving, removing, and squashing touch only metadata objects.
3. **The virtual dataset is the product.** A branch, tag, or commit *is* an addressable dataset (`reflake://<dataset>@<ref>/<path>`) queried directly via DuckDB, Polars, or PyArrow using ranged reads — no full download required.
4. **Serverless, coordination-free concurrency.** No server, no daemon, no central database. Concurrency safety comes from native object-store conditional writes (`If-Match` / `If-None-Match` via `obstore`, or POSIX `flock` locally).
5. **Zero-copy pointer onboarding.** Existing prefixes (`s3://raw-bucket/...`) can be versioned instantly via `pointer` entries (`source_uri` + ETag), audited with `identity verify --drift`, and materialized into canonical content blobs with `identity promote`.

## 3. Core Invariants

1. **Tree nodes are strictly name-sorted, duplicate-free, single-component entries** and validated before publishing.
2. **Directories > 2,048 entries** partition deterministically by `blake3(name)[:2]` into up to 256 buckets for O(1)-bucket lookups, splices, diffs, and merges.
3. **Bottom-up publish order:** blobs → trees → commits → CAS ref update. A crash or race can leave unreachable garbage, never a ref pointing at missing objects.
4. **Content-addressed commit IDs** hash `{message, tree, parents, [author], [metadata]}` — never timestamps — so retries are deterministic.
5. **Metadata-only operations never read blob bytes** (`branch`, `tag`, `diff`, `merge`, `rm`, `mv`, `squash`, `list`, `identity verify --drift`).
6. **Verified reads:** trees, commits, and full blob reads (`cat`, `restore`, `export`, `fsck --verify-blobs`) verify Blake3 integrity against their addresses.
7. **Client state stays client-local:** `HEAD`, `reflog`, `stat-cache.json`, and partial-pull markers never pollute the shared repository scope.
