# Reflake

**Serverless Git for AI & Lakehouse Datasets in 3 dependencies** — atomic branches, 3-way merges, immutable tags, and zero-copy analytics across Parquet, images, JSONL, audio, and model checkpoints where the only infrastructure you need is a folder or an object-storage bucket (`s3://`, `gs://`, `az://`, `http://`).

Modern object stores (AWS S3, GCS, Azure Blob, Cloudflare R2, MinIO) enforce native conditional writes (`If-Match` / `If-None-Match`). Reflake uses those primitives directly via Rust-backed [`obstore`](https://github.com/developmentseed/obstore) — no proxy server, no coordination database, no Git LFS/DVC sidecar repo, and zero vendor lock-in.

---

## Why Reflake?

Table formats (Iceberg, Delta) version **one structured table**. In reality, modern AI and data pipelines version **whole heterogeneous dataset trees** (`train.parquet` + `images/*.webp` + `embeddings.safetensors` + `prompts.jsonl` + `eval.json`) together.

| Capability | Reflake | lakeFS | DVC | Iceberg / Delta | S3 Versioning |
|---|---|---|---|---|---|
| **Zero servers / DB** | **Yes** | No (proxy + Postgres) | Yes (needs Git repo) | Catalog optional | Yes |
| **Multimodal file trees** (Parquet + images + JSONL + weights) | **Yes** | Yes | Yes | Tables only | Flat keys |
| **Atomic cross-file branches & 3-way merges** | **Yes (CAS)** | Yes | Partial (via Git) | Per-table | No |
| **Zero-copy existing bucket onboarding** | **Yes (`pointer` + `promote`)** | Yes | External remotes | Register files | N/A |
| **Zero-GIL native compute URIs** (Polars / Ray / Spark / PyTorch) | **Yes (`resolve_storage_uris`)** | S3 gateway | No | Native | Manual |
| **Virtual `reflake://` SQL & ranged PR diffs** | **Yes (zero-catalog)** | S3 gateway | `dvcfs` | Engine-specific | No |
| **Core dependencies** | **3 (`blake3`, `msgspec`, `obstore`)** | Go server | Heavy | JVM / engine | None |

> **Trade-off:** Because Reflake is client-first and serverless, access control uses your bucket's native IAM/ACL policies rather than a centralized RBAC proxy, and garbage collection uses a configurable grace window (`gc_grace_seconds`, default 7 days).

---

## 30-Second Local Demo (No Cloud Credentials Needed)

```bash
uv pip install 'reflake[vfs]' duckdb pyarrow
```

```python
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from reflake import init_repository, open_repository

# 1. Create a local versioned dataset and commit Parquet on main
init_repository("./demo-lake")
repo = open_repository("./demo-lake")
pq.write_table(pa.table({"id": [1, 2, 3], "split": ["a", "a", "b"]}), "./demo-lake/data.parquet")
c1 = repo.commit("seed v1", author="data-pipeline", metadata={"run_id": "001"})

# 2. Branch, experiment, and query BOTH versions side by side without copying buckets
repo.branch("experiment")
repo.checkout("experiment")
pq.write_table(
    pa.table({"id": [1, 2, 3, 4], "split": ["a", "a", "b", "c"], "score": [0.1, 0.2, 0.8, 0.9]}),
    "./demo-lake/data.parquet",
)
repo.commit("add row 4 + score feature", ["data.parquet"])

duckdb.register_filesystem(repo.vfs("demo"))
print(duckdb.sql("SELECT count(*) FROM read_parquet('reflake://demo@main/data.parquet')").fetchall())
# [(3,)]
print(duckdb.sql("SELECT count(*) FROM read_parquet('reflake://demo@experiment/data.parquet')").fetchall())
# [(4,)]

# 3. Inspect ranged Parquet row & schema diffs (reads footers only, never full files)
print(repo.diff_summary("main", "experiment").format_stat())
# main (...) -> experiment (...): +0 ~1 -0 files | ...
#   parquet data.parquet: 3 → 4 (+1) (+cols[score: double])
```

### Zero-Catalog Cloud Reads & Zero-GIL Native Compute (Polars, Ray, Spark, PyTorch)

Query any remote bucket directly via **self-describing `reflake://` URIs** (no catalog config required), or resolve immutable **native object-store URIs** so distributed engines read S3/GCS directly in Rust/C++/JVM without touching Python `fsspec`:

```python
import polars as pl
import pyarrow.dataset as ds
from reflake import ReflakeFileSystem, open_repository

# A) Zero-catalog virtual URI (works directly with DuckDB, Polars, PyArrow)
fs = ReflakeFileSystem()
pinned = fs.resolve_uri("reflake://s3://my-bucket/datasets/demo@main/data.parquet")
dataset = ds.dataset("reflake://s3://my-bucket/datasets/demo@main/", filesystem=fs, format="parquet")

# B) Zero-GIL native S3/GCS URI resolution (100% native Rust/JVM throughput on Polars/Ray/Spark!)
repo = open_repository("s3://my-bucket/datasets/demo")
s3_uris = list(repo.resolve_storage_uris("main", "train/*.parquet").values())
df = pl.scan_parquet(s3_uris).filter(pl.col("score") > 0.5).collect()
```

Optional team aliases can also be shared via `REFLAKE_CATALOG` (`local.json` or `s3://bucket/catalog.json`):

```json
{
  "datasets": {
    "demo": "s3://lake-bucket/datasets/demo",
    "images": {"uri": "s3://lake-bucket/datasets/images", "endpoint_url": "https://s3.example.com"}
  }
}
```

---

## Automated Dataset PR Diffs (GitHub Action)

Drop `londogard/reflake` into any GitHub workflow to post automatic **file, byte-size, pointer-drift, and ranged Parquet row/schema diffs** on Pull Requests:

```yaml
- name: Dataset PR Diff
  uses: londogard/reflake@main
  with:
    repo: s3://my-bucket/datasets/curated
    base: main
    head: pr-${{ github.event.pull_request.number }}
    drift-check: "true"
```

Or generate the exact same Markdown report locally or in CI:

```bash
reflake --repo s3://my-bucket/datasets/curated diff main..experiment --markdown
```

---

## Install

```bash
uv pip install reflake            # core: blake3 + msgspec + obstore (Local, S3, GCS, Azure, HTTP)
uv pip install 'reflake[vfs]'     # + fsspec (`reflake://` URIs for DuckDB, Polars, PyArrow)
```

Core dependencies: **`blake3`**, **`msgspec`**, **`obstore`** (Python 3.11+, POSIX). Licensed under **Apache-2.0**.

---

## Quick Start

### CLI

`--repo`, `--endpoint`, and `--json` are global flags and may appear before or after any subcommand.

```bash
# Local repository
reflake init
reflake commit -m "initial snapshot" --author alice --meta run=42
reflake branch experiment
reflake checkout experiment
reflake commit -m "add batch" data/batch_01/
reflake mv data/old data/archive
reflake rm data/scratch
reflake squash main -m "curated experiment"        # O(1) tree reuse
reflake diff main..experiment --stat               # byte + Parquet row/schema summary
reflake merge experiment main
reflake checkout main --restore --force            # sync worktree to branch
reflake export ./handoff --ref main                # materialize snapshot outside repo

# Direct remote repository (S3, GCS, Azure, MinIO/R2 via --endpoint)
reflake --repo s3://my-bucket/datasets/demo init --verify-cas
reflake --repo s3://my-bucket/datasets/demo commit -m "zero-copy import" \
  --identity pointer --as raw s3://my-bucket/landing/2026/
reflake --repo s3://my-bucket/datasets/demo identity verify --drift
reflake --repo s3://my-bucket/datasets/demo identity promote --path raw
reflake --repo s3://my-bucket/datasets/demo uris "raw/*.parquet" --values-only

# Sync & maintenance
reflake push s3://my-bucket/datasets/demo
reflake clone s3://my-bucket/datasets/demo ./local-copy          # metadata-only by default
reflake clone s3://my-bucket/datasets/demo ./full-copy --with-data
reflake fsck --verify-blobs --check-cas
reflake gc --prune
```

### Python API

```python
from reflake import init_repository, open_repository, push

init_repository("./dataset")
repo = open_repository("./dataset")

# Single-step commit with provenance (O(changes) streaming delta + CoW reflinks locally)
c1 = repo.commit("seed dataset", author="etl-bot", metadata={"pipeline": "daily"})

# Atomic multi-step transaction (one commit, one CAS update)
with repo.transaction("daily curation", author="etl-bot") as tx:
    tx.add(["s3://raw-bucket/2026-11-27/"], identity_mode="pointer", destination_path="raw")
    tx.mv("staging/clean.parquet", "curated/clean.parquet")
    tx.rm(["staging"])

# O(1) squash + immutable tag + subtree-pruned push
repo.squash(c1, "release v1")
repo.tag("v1")
push(repo, "s3://lake-bucket/datasets/my-dataset", ref="v1")
```

---

## Performance & Cost Model

Reproducible via `.venv/bin/python scripts/bench_scale.py` (Python 3.12.11, 8 CPUs, local NVMe, `MAX_TREE_ENTRIES = 2,048`):

| Workload (10,000 files) | Cold Commit | No-Op Commit | Clean `status` | Cold Lookup |
|---|---|---|---|---|
| 200 directories (201 tree nodes) | **2.34 s** | **0.12 s** (`0` tree writes) | **0.116 s** | **0.90 ms** (`2` reads) |
| 1 flat directory (256 hash buckets) | **2.65 s** | **0.15 s** (`0` tree writes) | **0.155 s** | **1.12 ms** (`3` reads) |

- **Local ingest:** SIMD `blake3` (`update_mmap` for ≥64 KiB files) + atomic copy-on-write reflinks (`clonefile` on macOS APFS, `FICLONE` on Linux XFS/Btrfs) so multi-GB checkpoints commit without duplicating disk blocks.
- **Incremental worktree commits:** streaming sorted merge-join against `parent_tree` + `StatCache` (`O(changed files)` memory and tree writes; no-op commits write `0` tree nodes).
- **Incremental `push` / `pull`:** prunes unchanged subtrees at `dst_head` (`0` full-bucket `LIST`s for small deltas), uploads directly from local blob files (`0` `/tmp` copies), and uses server-side `obstore.copy` within the same bucket.
- **Cold point lookup:** `≤ 3` metadata reads (`root -> dir -> 1 hash bucket`) on a 500k-file directory; multi-million flat directories split recursively via 256-way HAMT buckets and collapse canonically when shrinking.
- **Bounded-RAM GC:** mark sets spill automatically to a temporary `WITHOUT ROWID` SQLite index above 100k objects, supporting 10M+ object buckets on modest RAM.

---

## Object Store CAS Compatibility

Reflake requires conditional writes (`If-None-Match` / `If-Match`) for branch CAS. Run `reflake --repo <uri> init --verify-cas` or `fsck --check-cas` to validate any endpoint before production use:

| Backend | Conditional Writes | Notes |
|---|---|---|
| **Local POSIX** | `flock` + atomic replace | Supported out of the box (+ APFS/FICLONE CoW reflinks) |
| **AWS S3** | Native `If-Match` / `If-None-Match` | Supported (added 2024) |
| **Google Cloud Storage** | Native `if_generation_match` | Supported |
| **Azure Blob Storage** | Native `If-Match` / `If-None-Match` | Supported |
| **Cloudflare R2 / MinIO** | S3 conditional headers | Verify with `fsck --check-cas` |

---

## Architecture & Command Reference

```
src/reflake/
├── __init__.py          # Public API + lazy VFS exports (PEP 562)
├── cli/main.py          # Stdlib argparse CLI (zero extra deps)
└── core/
    ├── models.py        # 5 domain errors, result dataclasses, Entry JSONL codec
    ├── config.py        # Shared policy (repo.json), client config, StatCache, HEAD/reflog
    ├── utils.py         # Atomic writes, mmap Blake3, bounded I/O, ignore rules, DAG helpers
    ├── storage.py       # Unified obstore backend + CoW reflinks + pooled sources + CAS probe
    ├── tree.py          # Canonical recursive HAMT Merkle trees, LRU walker, splicer, diff
    ├── merge.py         # Hash-bucket-aligned 3-way metadata merge with canonical collapse
    ├── refs.py          # Flat branch/tag refs, CAS updates, bounded commit cache
    ├── entries.py       # Streaming worktree delta ingest, single-pass remote & pointer mode
    ├── ops.py           # status (branch/tag/commit), verify/promote, restore, SQLite-spilling GC, fsck
    ├── report.py        # Dataset diff summaries, Markdown PR reports & ranged Parquet diffs
    ├── sync.py          # Subtree-pruned 3-wave push, pull, fetch + server-side copy
    ├── repository.py    # ReflakeRepository, Transaction, resolve_storage_uris, vfs()
    └── vfs.py           # fsspec ReflakeFileSystem (catalog + self-describing reflake://s3://...)
```

| Area | Commands |
|---|---|
| Setup & Config | `init [--remote URI] [--default-branch NAME] [--verify-cas]`, `config list`, `config set <key> <value>` |
| Mutate | `commit -m MSG [paths...] [--identity content\|pointer] [--as DEST] [--ref BRANCH] [--sync-deletes] [--no-allow-empty] [--retries N] [--author A] [--meta K=V]`, `rm`, `mv`, `squash <base> -m MSG` |
| Branches, Tags & Retentions | `branch <name> [start_ref] [-d]`, `branches`, `tag [name] [--ref REF] [-d] [-l]`, `retain [name] [--ref REF] [--ttl SEC] [-d] [-l]`, `checkout [-b] <branch> [start_ref] [--restore] [--force]`, `merge <src> [dst]`, `reset <ref>` |
| Inspect & Export | `status [--ref REF]`, `diff <ref> \| <a>..<b> [--stat] [--markdown] [--drift]`, `log [ref] [-n N]`, `list`/`ls [prefix] [-H]`, `uris [glob] [--values-only]`, `cat <path>`, `restore [paths...] [--force]`, `export <dest> [paths...] [--force]`, `reflog [branch]` |
| Pointer Lifecycle | `identity verify [--drift] [--path P]`, `identity promote [--path P]` |
| Sync | `push [remote]`, `pull [remote] [--metadata-only]`, `fetch [remote] [--metadata-only]`, `clone <remote> [dir] [--with-data]` |
| Maintenance | `gc [--prune] [--grace-seconds N]`, `fsck [--ref REF] [--verify-blobs] [--check-cas]` |

Refs accept branch names, tag names, `HEAD`, unique short commit prefixes (`>= 7` hex chars), and relative ancestry (`main~2`, `HEAD^`, `merge_sha^2`) across CLI, Python API, and `reflake://` VFS URIs.

Exit codes: `0` ok · `1` usage / validation / integrity / audit failure · `2` retryable conflict (`ConflictError`) · `3` missing repo / ref / path (`NotFoundError`).

---

## Further Reading

- [docs/architecture.md](docs/architecture.md) — storage layout, canonical HAMT trees, Format v3 stability spec, CAS protocol, and native URI resolution
- [docs/operator-runbook.md](docs/operator-runbook.md) — bounded-RAM GC tuning, shared retentions, CAS verification, recovery via `reflog` + `reset`, and `fsck`
- [SECURITY.md](SECURITY.md) — threat model, cryptographic verification boundaries, IAM isolation, and vulnerability reporting
- [examples/multimodal_ai_lineage.py](examples/multimodal_ai_lineage.py) — runnable multimodal AI corpus + concurrent partition writers + DuckDB time-travel recipe
- [CHANGELOG.md](CHANGELOG.md) — release history
