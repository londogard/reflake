"""Rich dataset diff summaries with ranged Parquet footer & schema inspection."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .models import DiffEntry, Entry
from .storage import open_source_reader
from .utils import format_bytes, map_bounded

if TYPE_CHECKING:
    from .repository import ReflakeRepository


@dataclass(frozen=True)
class ParquetFileDiff:
    path: str
    change: str
    rows_before: int | None = None
    rows_after: int | None = None
    added_columns: list[str] = field(default_factory=list)
    removed_columns: list[str] = field(default_factory=list)
    changed_columns: list[str] = field(default_factory=list)

    @property
    def row_delta(self) -> int | None:
        if self.rows_before is None and self.rows_after is None:
            return None
        return (self.rows_after or 0) - (self.rows_before or 0)


@dataclass(frozen=True)
class DiffSummary:
    from_ref: str
    to_ref: str
    from_commit: str
    to_commit: str
    added: int
    modified: int
    removed: int
    bytes_added: int
    bytes_removed: int
    bytes_delta: int
    changes: list[DiffEntry] = field(default_factory=list)
    parquet_diffs: list[ParquetFileDiff] = field(default_factory=list)
    drifted_pointers: list[str] = field(default_factory=list)

    @property
    def total_changes(self) -> int:
        return self.added + self.modified + self.removed

    def format_stat(self) -> str:
        """Compact CLI summary with file counts, byte deltas, and Parquet stats."""
        header = (
            f"{self.from_ref} ({self.from_commit[:12]}) -> "
            f"{self.to_ref} ({self.to_commit[:12]}): "
            f"+{self.added} ~{self.modified} -{self.removed} files | "
            f"+{format_bytes(self.bytes_added)} / -{format_bytes(self.bytes_removed)} "
            f"(net {format_bytes(self.bytes_delta, signed=True)})"
        )
        lines = [header]
        for pq_diff in self.parquet_diffs:
            row_part = _format_row_change(pq_diff)
            schema_parts: list[str] = []
            if pq_diff.added_columns:
                schema_parts.append(f"+cols[{', '.join(pq_diff.added_columns)}]")
            if pq_diff.removed_columns:
                schema_parts.append(f"-cols[{', '.join(pq_diff.removed_columns)}]")
            if pq_diff.changed_columns:
                schema_parts.append(f"~cols[{', '.join(pq_diff.changed_columns)}]")
            extra = f" ({'; '.join(schema_parts)})" if schema_parts else ""
            lines.append(f"  parquet {pq_diff.path}: {row_part}{extra}")
        if self.drifted_pointers:
            lines.append(
                f"  warning: {len(self.drifted_pointers)} drifted pointer(s): "
                + ", ".join(self.drifted_pointers[:10])
            )
        return "\n".join(lines)

    def to_markdown(
        self, *, title: str = "Reflake Dataset Diff", max_files: int = 50
    ) -> str:
        """Render a GitHub-Flavored Markdown report for Pull Requests & CI."""
        refs_val = (
            f"`{self.from_ref}` (`{self.from_commit[:12]}`) → "
            f"`{self.to_ref}` (`{self.to_commit[:12]}`)"
        )
        files_val = (
            f"**+{self.added}** added · "
            f"**~{self.modified}** modified · "
            f"**-{self.removed}** removed"
        )
        size_val = (
            f"+{format_bytes(self.bytes_added)} / "
            f"-{format_bytes(self.bytes_removed)} "
            f"(**net {format_bytes(self.bytes_delta, signed=True)}**)"
        )
        lines = [
            f"## {title}",
            "",
            "| Metric | Value |",
            "|---|---|",
            f"| **Refs** | {refs_val} |",
            f"| **Files Changed** | {files_val} |",
            f"| **Byte Delta** | {size_val} |",
        ]

        if self.drifted_pointers:
            drift_count = len(self.drifted_pointers)
            drift_list = ", ".join(f"`{p}`" for p in self.drifted_pointers[:15])
            lines.extend(
                [
                    "",
                    "> [!WARNING]",
                    f"> **{drift_count} external pointer(s) drifted** on "
                    f"`{self.to_ref}`: {drift_list}",
                ]
            )

        if self.parquet_diffs:
            lines.extend(
                [
                    "",
                    "### Parquet Table & Schema Diffs *(ranged footer reads)*",
                    "",
                    "| File | Rows | Schema Changes |",
                    "|---|---|---|",
                ]
            )
            for pq_diff in self.parquet_diffs:
                schema_notes: list[str] = []
                schema_notes.extend(f"`+{c}`" for c in pq_diff.added_columns)
                schema_notes.extend(f"`-{c}`" for c in pq_diff.removed_columns)
                schema_notes.extend(f"`~{c}`" for c in pq_diff.changed_columns)
                schema_cell = ", ".join(schema_notes) if schema_notes else "—"
                row_cell = _format_row_change(pq_diff)
                lines.append(f"| `{pq_diff.path}` | {row_cell} | {schema_cell} |")

        if self.changes:
            shown = self.changes[:max_files]
            lines.extend(
                [
                    "",
                    f"### Changed Paths ({len(self.changes)})",
                    "",
                    "| Change | Path | Size |",
                    "|---|---|---|",
                ]
            )
            for ch in shown:
                if ch.change == "added":
                    sz = format_bytes(ch.after_size or 0)
                    badge = "`+ added`"
                elif ch.change == "removed":
                    sz = format_bytes(ch.before_size or 0)
                    badge = "`- removed`"
                else:
                    delta = (ch.after_size or 0) - (ch.before_size or 0)
                    after_fmt = format_bytes(ch.after_size or 0)
                    delta_fmt = format_bytes(delta, signed=True)
                    sz = f"{after_fmt} ({delta_fmt})"
                    badge = "`~ modified`"
                lines.append(f"| {badge} | `{ch.path}` | {sz} |")
            if len(self.changes) > max_files:
                rem = len(self.changes) - max_files
                lines.append(f"| … | *and {rem} more file(s)* | |")
        else:
            lines.extend(["", "*No file differences between refs.*"])

        return "\n".join(lines) + "\n"


def _format_row_change(pq_diff: ParquetFileDiff) -> str:
    if pq_diff.rows_before is None and pq_diff.rows_after is not None:
        return f"+{pq_diff.rows_after:,} rows"
    if pq_diff.rows_before is not None and pq_diff.rows_after is None:
        return f"-{pq_diff.rows_before:,} rows"
    if pq_diff.rows_before is not None and pq_diff.rows_after is not None:
        delta = pq_diff.rows_after - pq_diff.rows_before
        sign = "+" if delta >= 0 else ""
        return f"{pq_diff.rows_before:,} → {pq_diff.rows_after:,} ({sign}{delta:,})"
    return "n/a"


def _read_parquet_footer(
    repo: ReflakeRepository, entry: Entry | None
) -> tuple[int, dict[str, str]] | None:
    """Read Parquet row count & Arrow schema via seekable ranged footer reads."""
    if entry is None:
        return None
    try:
        import pyarrow.parquet as pq
    except ModuleNotFoundError:
        return None

    handle: Any = None
    try:
        if entry.blob_hash is not None:
            handle = repo.store.open_blob_reader(entry.blob_hash)
        elif entry.source_uri is not None:
            handle = open_source_reader(
                entry.source_uri, endpoint_url=repo.entries._endpoint()
            )
        else:
            return None
        pf = pq.ParquetFile(handle)
        num_rows = int(pf.metadata.num_rows)
        schema = {field.name: str(field.type) for field in pf.schema_arrow}
        return num_rows, schema
    except Exception:  # noqa: BLE001
        return None
    finally:
        if handle is not None:
            handle.close()


def build_diff_summary(
    repo: ReflakeRepository,
    from_ref: str,
    to_ref: str,
    *,
    inspect_parquet: bool = True,
    drift_check: bool = False,
    max_parquet_files: int = 32,
) -> DiffSummary:
    """Compute a structured diff summary with byte totals & ranged Parquet diffs."""
    from_cid = repo.resolve_ref(from_ref)
    to_cid = repo.resolve_ref(to_ref)
    from_tree = repo.read_commit(from_cid).tree
    to_tree = repo.read_commit(to_cid).tree

    changes = repo.tree_writer.diff_trees(from_tree, to_tree)

    added = modified = removed = 0
    bytes_added = bytes_removed = 0
    for ch in changes:
        b_sz = ch.before_size or 0
        a_sz = ch.after_size or 0
        if a_sz > b_sz:
            bytes_added += a_sz - b_sz
        elif b_sz > a_sz:
            bytes_removed += b_sz - a_sz
        match ch.change:
            case "added":
                added += 1
            case "removed":
                removed += 1
            case _:
                modified += 1

    parquet_diffs: list[ParquetFileDiff] = []
    if inspect_parquet:
        pq_candidates = [ch for ch in changes if ch.path.lower().endswith(".parquet")][
            :max_parquet_files
        ]

        def inspect_one(ch: DiffEntry) -> ParquetFileDiff | None:
            before_entry = (
                repo.store.lookup_entry(from_tree, ch.path)
                if ch.change != "added"
                else None
            )
            after_entry = (
                repo.store.lookup_entry(to_tree, ch.path)
                if ch.change != "removed"
                else None
            )
            b_info = _read_parquet_footer(repo, before_entry)
            a_info = _read_parquet_footer(repo, after_entry)
            if b_info is None and a_info is None:
                return None
            b_rows, b_schema = b_info if b_info is not None else (None, {})
            a_rows, a_schema = a_info if a_info is not None else (None, {})
            added_cols: list[str] = []
            removed_cols: list[str] = []
            changed_cols: list[str] = []
            if b_info is not None and a_info is not None:
                added_cols = [
                    f"{k}: {a_schema[k]}" for k in a_schema if k not in b_schema
                ]
                removed_cols = [k for k in b_schema if k not in a_schema]
                changed_cols = [
                    f"{k}: {b_schema[k]} -> {a_schema[k]}"
                    for k in a_schema
                    if k in b_schema and b_schema[k] != a_schema[k]
                ]
            return ParquetFileDiff(
                path=ch.path,
                change=ch.change,
                rows_before=b_rows,
                rows_after=a_rows,
                added_columns=added_cols,
                removed_columns=removed_cols,
                changed_columns=changed_cols,
            )

        if pq_candidates:
            inspected = (
                map_bounded(inspect_one, pq_candidates)
                if len(pq_candidates) > 1
                else [inspect_one(pq_candidates[0])]
            )
            parquet_diffs = [item for item in inspected if item is not None]

    drifted: list[str] = []
    if drift_check:
        drifted = repo.verify(ref=to_cid, drift_check=True).drifted_paths

    return DiffSummary(
        from_ref=from_ref,
        to_ref=to_ref,
        from_commit=from_cid,
        to_commit=to_cid,
        added=added,
        modified=modified,
        removed=removed,
        bytes_added=bytes_added,
        bytes_removed=bytes_removed,
        bytes_delta=bytes_added - bytes_removed,
        changes=changes,
        parquet_diffs=parquet_diffs,
        drifted_pointers=drifted,
    )
