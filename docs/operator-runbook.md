# Reflake Operator Runbook (v0.8)

## Garbage Collection (`reflake gc`)

Reflake garbage collection is mark-and-sweep:

1. Collect roots from all branches (`refs/heads/*`), all tags (`refs/tags/*`), and the local client's `reflog/*.log`.
2. Walk the commit DAG and reachable trees to compute live `commits`, `trees`, and `blobs`.
3. Sweep orphans older than `gc_grace_seconds` (default: **7 days / 604,800 s**).

```bash
# Dry-run audit (safe, read-only)
reflake gc

# Prune orphans older than the configured 7-day grace window
reflake gc --prune

# Override grace window for a one-off cleanup (e.g. 24 hours)
reflake gc --prune --grace-seconds 86400

# Persist a custom default grace window locally
reflake config set gc_grace_seconds 259200
```

> [!IMPORTANT]
> **Grace window & concurrent writers:** Reflake is serverless and uses no shared write leases. Objects younger than `gc_grace_seconds` are skipped so concurrent in-flight commits and recent resets/squashes are never pruned out from under writers, and re-ingesting an older deduplicated blob/tree refreshes its `last_modified` timestamp automatically. Reachability sets spill to a temporary SQLite index above 100,000 objects to bound RAM on 10M+ object buckets. Because `reflog` is client-local, run `gc --prune` with a conservative grace period (default 7 days) when multiple clients actively reset branches.

## Verifying Conditional Writes (`--verify-cas` / `--check-cas`)

Reflake's coordination-free concurrency depends on the object store honoring `If-None-Match` (`mode="create"`) and `If-Match` (`mode={"e_tag": ...}`). Before trusting a new S3-compatible endpoint (MinIO, R2, Ceph, custom gateways) with concurrent writers, probe it:

```bash
reflake --repo s3://my-bucket/datasets/demo --endpoint https://s3.example.com init --verify-cas
reflake --repo s3://my-bucket/datasets/demo --endpoint https://s3.example.com fsck --check-cas
```

If an endpoint silently ignores conditional headers, `probe_cas()` fails closed with `StorageError`.

## Recovery (`reflog` + `reset`)

Because commits and trees are immutable until pruned by GC, accidental `reset` or `squash` operations are reversible:

```bash
# 1. Inspect recent local pointer moves on the branch
reflake reflog main

# 2. Jump the branch back to the previous commit id
reflake reset <previous-commit-id>
```

## Integrity Verification (`reflake fsck`)

```bash
# Fast metadata graph + object existence check (commits, trees, blobs)
reflake fsck

# Full byte-level Blake3 re-hash of every reachable blob
reflake fsck --verify-blobs

# Audit a single ref and verify object-store CAS enforcement
reflake --json fsck --ref main --check-cas
```

Exit code is `0` when healthy and `1` when missing or corrupt objects are found.

## Pointer Hygiene (`identity verify` / `promote`)

```bash
# Audit remaining pointer entries and check whether external sources drifted
reflake identity verify --drift

# Materialize external pointer entries into immutable canonical blobs
reflake identity promote --path raw/
```

## Concurrency & Retries

All branch-mutating commands exit with code **`2`** (`ConflictError`) on a CAS race, non-fast-forward sync, or merge conflict. Automated pipelines can safely retry idempotent commits or run `fetch` → `merge` → `push` whenever exit code `2` is returned.
