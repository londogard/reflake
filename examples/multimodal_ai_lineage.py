#!/usr/bin/env python3
"""Runnable end-to-end Multimodal AI & Lakehouse Lineage recipe.

Demonstrates:
1. Atomic multi-asset commits (Parquet + embeddings + JSON card) with provenance.
2. Lock-free concurrent partition commits via `retries=5` (metadata CAS re-splice).
3. Branching an experiment (`checkout -b`), time-traveling with `main~1` in DuckDB SQL,
   resolving zero-GIL native storage paths (`resolve_storage_uris`), and generating a
   GitHub-Flavored Markdown Data PR report (`diff_summary().to_markdown()`).

Run with:
    uv run python examples/multimodal_ai_lineage.py
"""

from __future__ import annotations

import json
import struct
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from reflake import init_repository, open_repository


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="reflake-ai-lineage-") as tmp:
        root = Path(tmp) / "corpus"
        root.mkdir()
        init_repository(root)
        repo = open_repository(root)

        # 1. Seed multimodal v1 snapshot (Parquet prompts + binary vectors + JSON card).
        pq.write_table(
            pa.table({"id": [1, 2], "prompt": ["summarize doc", "classify ticket"]}),
            root / "prompts.parquet",
        )
        (root / "embeddings.f32").write_bytes(struct.pack("<4f", 0.1, 0.2, 0.3, 0.4))
        (root / "eval_card.json").write_text(json.dumps({"accuracy": 0.88}))

        c1 = repo.commit(
            "seed multimodal corpus v1",
            author="ml-pipeline",
            metadata={"git_sha": "9f8e7d6", "wandb_run": "run-101"},
        )
        repo.tag("v1.0")
        print(f"[1] Committed v1.0 @ {str(c1)[:12]}")

        # 2. Simulate 4 parallel workers committing disjoint shards simultaneously!
        shards_staging = Path(tmp) / "shards"
        shards_staging.mkdir()

        def write_partition(part_id: int) -> str:
            shard_file = shards_staging / f"part-{part_id:02d}.parquet"
            pq.write_table(
                pa.table({"shard": [part_id], "rows": [100 * (part_id + 1)]}),
                shard_file,
            )
            worker_repo = open_repository(root)
            cid = worker_repo.commit(
                f"ingest shard {part_id:02d}",
                [str(shard_file)],
                destination_path=f"shards/part={part_id:02d}/data.parquet",
                retries=5,
                author=f"worker-{part_id}",
            )
            return str(cid)

        with ThreadPoolExecutor(max_workers=4) as pool:
            shard_commits = list(pool.map(write_partition, range(4)))
        print(
            f"[2] 4 parallel partition writers succeeded: {len(shard_commits)} commits"
        )

        # 3. Branch experiment (`checkout -b`), add quality score column, and compare!
        repo.checkout("experiment", create=True)
        pq.write_table(
            pa.table(
                {
                    "id": [1, 2, 3],
                    "prompt": ["summarize doc", "classify ticket", "extract entities"],
                    "quality_score": [0.95, 0.91, 0.98],
                }
            ),
            root / "prompts.parquet",
        )
        exp_cid = repo.commit(
            "curate v2 prompts + quality_score",
            ["prompts.parquet"],
            author="researcher",
            metadata={"wandb_run": "run-142"},
        )

        # 4. Query v1.0, main~1, and experiment side by side in DuckDB!
        fs = repo.vfs("corpus")
        pinned_exp_uri = fs.resolve_uri("reflake://corpus@experiment/prompts.parquet")
        short_exp = str(exp_cid)[:12]
        print(f"[3] Reproducible URI: {pinned_exp_uri} (commit {short_exp})")

        duckdb.register_filesystem(fs)
        try:
            v1_rows = duckdb.sql(
                "SELECT count(*) FROM read_parquet('reflake://corpus@v1.0/prompts.parquet')"
            ).fetchone()
            exp_rows = duckdb.sql(
                "SELECT count(*), round(avg(quality_score), 3) "
                "FROM read_parquet('reflake://corpus@experiment/prompts.parquet')"
            ).fetchone()
            print(
                f"[4] DuckDB time-travel -> v1.0 rows={v1_rows}, experiment={exp_rows}"
            )
        finally:
            duckdb.unregister_filesystem("reflake")

        # 5. Zero-GIL native blob paths for Polars / Ray Data / PyTorch DataLoader:
        native_uris = repo.resolve_storage_uris("main", "shards/**/*.parquet")
        print(
            f"[5] Resolved {len(native_uris)} native shard paths for zero-GIL compute"
        )

        # 6. Render automated Data PR Markdown summary (ranged Parquet footer diff):
        print("\n" + repo.diff_summary("main", "experiment").to_markdown())


if __name__ == "__main__":
    main()
