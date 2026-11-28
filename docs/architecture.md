# Reflake Architecture (v0.8)

Reflake is a serverless, object-storage-first data versioning engine built on three core runtime dependencies (`blake3`, `msgspec`, `obstore`) and 17 focused Python modules.

## 1. Object Store Layout (`core/config.py`, `core/storage.py`)

Every repository — local (`.reflake/`) or remote (`s3://`, `gs://`, `az://`, `http://`) — shares one key space under a single `ObstoreObjectStore`:

```
<repo-root>/
├── repo.json                 # Shared policy: format_version (3), default_branch, identity
├── blobs/<hh>/<rest>         # Immutable content-addressed blobs (Blake3 hex)
├── trees/<hash>              # Immutable content-addressed JSONL tree nodes
├── commits/<hash>.json       # Immutable commit DAG objects
└── refs/
    ├── heads/<branch>        # Flat branch pointers (CAS-updated)
    └── tags/<tag>            # Immutable flat tag pointers (create-only)
```

Client-local state (`config.json`, `refs/HEAD`, `reflog/<branch>.log`, `state/partial/*.json`, `cache/stat-cache.json`) stays strictly local to each client and never enters the shared repository scope. For local repos, client state lives in `.reflake/`; for pure remote URIs (`reflake --repo s3://...`), it lives under `$REFLAKE_CLIENT_DIR` or `$XDG_CACHE_HOME/reflake/clients/<repo-id>/` (`~/.cache/reflake/...`) so remote commands never pollute the working directory.

## 2. Entry Codec & Canonical Recursive 256-HAMT Trees (`core/models.py`, `core/tree.py`)

Each tree node is sorted JSONL of compact positional arrays:

- `["b", name, blake3_hex, size]` — canonical blob-backed file
- `["m", name, revision_hex, size, source_uri(, etag)]` — pointer to an external source
- `["t", name, tree_hash]` — subdirectory pointer
- `["s", bucket_hex, bucket_tree_hash]` — deterministic 256-way HAMT hash bucket (`00`..`ff`)

When a directory (or bucket at HAMT depth `d`) exceeds `MAX_TREE_ENTRIES` (`2,048`), children are partitioned deterministically by `blake3(name)[2*d : 2*d+2]` into up to 256 sorted buckets, and collapsed back to a plain node whenever removals or merges shrink total children `<= 2,048`:

- **History-independent canonicality:** identical file sets always produce identical Merkle root hashes regardless of prior insertions or deletions.
- **Lookup (`lookup_entry`):** reads `root -> ... -> dir -> 1 bucket` per HAMT level (`3` node reads for 500k flat files; `4` reads for 10M+ flat files).
- **Direct directory listing (`list_dir`):** reads only the target directory node (and its buckets in parallel via `map_bounded`), with zero recursion into subdirectories (`VFS.ls` is O(directory), not O(repo)).
- **Splice (`splice_tree`) & Merge (`TreeMerger`):** buckets align deterministically across commits, so unchanged buckets are skipped in O(1) without reading their contents, and no-op commits write `0` tree nodes.
- **Full walk (`iter_all_entries`):** `heapq.merge` over leaf buckets streams entries in strict global lexicographical order.

## 3. Concurrency, GC Safety & Consistency (`core/refs.py`, `core/storage.py`, `core/ops.py`)

- **Objects (`blobs/`, `trees/`, `commits/`):** immutable and content-addressed; published in strict bottom-up waves (`blobs` → `trees` → `commits`) before any ref advances. When deduplicating an existing object older than 1 hour, `ObstoreObjectStore` refreshes `last_modified` so concurrent `gc --prune` grace windows never collect re-referenced blobs mid-commit.
- **Bounded-RAM GC (`repo_gc`):** reachability sets stay in memory up to 100,000 objects and transparently spill to a temporary `WITHOUT ROWID` SQLite index above that threshold, keeping RAM bounded on 10M+ object buckets.
- **Branches (`refs/heads/<name>`):** updated via compare-and-swap (`mode="create"` for new refs, `mode={"e_tag": ...}` for updates; `fcntl.flock` locally). `probe_cas()` (`init --verify-cas` / `fsck --check-cas`) tests `If-None-Match` and `If-Match` enforcement and fails closed on broken gateways.
- **Commit identity & provenance:** `id = blake3(canonical_json({message, tree, parents, [author], [metadata]}))`.

## 4. Write Path, CoW Reflinks, Streaming Delta & Subtree-Pruned Sync (`core/entries.py`, `core/sync.py`)

- **O(changes) full-worktree commit:** `materialize_worktree_delta` merge-joins `walk_files()` against `iter_all_entries(parent_tree)` using `StatCache`, hashing via multi-threaded `blake3().update_mmap` (≥64 KiB) and passing only added/modified/removed paths into `Transaction`.
- **Copy-on-write local blobs:** local `write_blob_file` clones blocks via macOS APFS `clonefile` or Linux `FICLONE` before falling back to byte copy.
- **Subtree-pruned sync:** incremental `push`/`pull` excludes subtrees already reachable from `dst_head`, uploads local blobs directly without `/tmp` spooling, and uses server-side `obstore.copy` within the same bucket.
- **Pooled external sources:** remote pointer `HEAD` and ranged reads share an LRU-cached `obstore` client pool per `(bucket, endpoint)`.

## 5. VFS, Native Compute URIs & Ranged Parquet Diffs (`core/vfs.py`, `core/report.py`)

- **`ReflakeFileSystem` (`fsspec`, `>=2023.6.0`):** supports catalog aliases (`reflake://demo@main/...`), zero-catalog self-describing remote URIs (`reflake://s3://bucket/prefix@main/...`), `repo.vfs()`, and `resolve_uri()` pinning.
- **Zero-GIL native URIs (`repo.resolve_storage_uris`):** maps tracked paths/globs directly to underlying `s3://` / `gs://` / `az://` / local blob paths for native Rust/C++/JVM execution in Polars, Ray Data, Spark, and PyTorch.
- **Ranged Data PR Diffs (`core/report.py`, `action.yml`):** `repo.diff_summary()` and `reflake diff --stat` / `--markdown` inspect Parquet footers over seekable `ObstoreReader` ranged reads to report row-count and Arrow schema deltas without downloading row groups.

## 6. Format v3 Stability & Compatibility Contract

Reflake `format_version = 3` (`repo.json`) defines the frozen pre-1.0 / 1.0 storage contract:

1. **Repository marker (`repo.json`):** JSON object containing `format_version` (`3`), `default_branch` (flat ref string), and `identity` (`"content"` | `"pointer"`). Readers reject `format_version > 3` with an explicit upgrade message and may ignore unknown additive keys.
2. **Content blobs (`blobs/<hh>/<rest>`):** Raw, unmodified file bytes addressed by lowercase 64-character hex `blake3(bytes)`.
3. **Tree nodes (`trees/<hash>`):** UTF-8 `\n`-terminated JSONL of strictly name-sorted, single-component positional arrays:
   - `["b", name, blake3_hex, size]`
   - `["m", name, pointer_id_hex, size, source_uri]` or `["m", name, pointer_id_hex, size, source_uri, source_etag]`
   - `["t", name, subtree_hash]`
   - `["s", hex_bucket_2char, bucket_node_hash]` (sole kind in node iff direct children `> 2,048`)
4. **Commits (`commits/<id>.json`):** Deterministic JSON containing `id`, `message`, `tree`, `parents` (list of 64-hex commit IDs), `created_at` (ISO-8601), `generation` (int), and optional `author` (str) and `metadata` (`dict[str, str]`). `id` hashes canonical `{message, tree, parents, [author], [metadata]}`.
5. **Refs (`refs/heads/<name>`, `refs/tags/<name>`, `refs/keep/<name>.json`):** UTF-8 `<commit_id>\n` for branches and immutable tags; JSON `{name, commit_id, created_at, expires_at}` for shared GC retention pins.
