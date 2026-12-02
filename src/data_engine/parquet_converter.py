"""CSV-to-Parquet conversion utilities for X-AgenticDB.

Uses DuckDB's streaming ``COPY`` engine so multi-million-row CSV files can be
converted to compressed Apache Parquet without loading the full dataset into
memory or Pandas.
"""

from __future__ import annotations

import csv
import logging
import os
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable, Sequence

import duckdb

logger = logging.getLogger(__name__)

DEFAULT_NULL_STRINGS: tuple[str, ...] = (
    "",
    "NA",
    "N/A",
    "null",
    "NULL",
    "nan",
    "NaN",
)


@dataclass(frozen=True)
class ConversionResult:
    """Summary metrics and validation status from a CSV-to-Parquet conversion."""

    csv_path: str
    parquet_path: str
    csv_row_count: int
    parquet_row_count: int
    column_count: int
    column_names: list[str]
    duration_seconds: float
    csv_size_bytes: int
    parquet_size_bytes: int
    validated: bool

    def to_dict(self) -> dict:
        """Return a JSON-friendly dictionary representation."""
        return asdict(self)


def _read_csv_header(csv_path: Path) -> list[str]:
    """Read only the first row of the CSV file to obtain exact column names."""
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV file is empty: {csv_path}") from exc
    if not header or all(col.strip() == "" for col in header):
        raise ValueError(f"CSV file has no valid header columns: {csv_path}")
    return header


def _format_nullstr_sql(null_strings: Sequence[str]) -> str:
    """Safely format a SQL list literal of null-string tokens for DuckDB."""
    escaped = ["'" + token.replace("'", "''") + "'" for token in null_strings]
    return "[" + ", ".join(escaped) + "]"


def _format_path_sql(path: Path) -> str:
    """Safely quote a filesystem path for DuckDB statements that disallow params."""
    return "'" + str(path.resolve()).replace("'", "''") + "'"


def _build_read_csv_sql(
    csv_path: Path,
    null_strings: Sequence[str],
    sample_size: int,
) -> str:
    """Build a DuckDB ``read_csv_auto`` relation expression."""
    path_sql = _format_path_sql(csv_path)
    null_sql = _format_nullstr_sql(null_strings)
    return (
        f"read_csv_auto({path_sql}, header=true, "
        f"nullstr={null_sql}, sample_size={int(sample_size)})"
    )


def convert_csv_to_parquet(
    csv_path: str | Path,
    parquet_path: str | Path,
    *,
    overwrite: bool = False,
    compression: str = "ZSTD",
    null_strings: Iterable[str] = DEFAULT_NULL_STRINGS,
    sample_size: int = 200_000,
) -> ConversionResult:
    """Convert a large CSV dataset into a compressed Parquet file via DuckDB.

    Missing values matching ``null_strings`` (such as ``"NA"`` or empty cells)
    are preserved as SQL/Parquet ``NULL`` rather than coerced to zero.
    The original CSV file is never modified or deleted.

    Args:
        csv_path: Path to the source CSV file.
        parquet_path: Destination path for the Parquet output file.
        overwrite: If ``False`` and ``parquet_path`` already exists, raise
            ``FileExistsError`` instead of overwriting.
        compression: Parquet compression codec (``ZSTD``, ``SNAPPY``, ``GZIP``,
            ``LZ4``, or ``UNCOMPRESSED``).
        null_strings: Tokens treated as missing (``NULL``) when parsing CSV.
        sample_size: Number of rows DuckDB samples for initial type inference.
            If type conversion fails later in the file, automatically retries
            once with ``sample_size=-1`` (full-file scan).

    Returns:
        A :class:`ConversionResult` with row counts, column validation, timing,
        and file sizes.
    """
    src_path = Path(csv_path).resolve()
    dst_path = Path(parquet_path).resolve()

    if not src_path.exists() or not src_path.is_file():
        raise FileNotFoundError(f"Source CSV file not found: {src_path}")

    if dst_path.exists() and not overwrite:
        raise FileExistsError(
            f"Parquet file already exists at {dst_path}. "
            "Pass overwrite=True to regenerate it."
        )

    allowed_codecs = {"ZSTD", "SNAPPY", "GZIP", "LZ4", "UNCOMPRESSED"}
    codec = compression.upper().strip()
    if codec not in allowed_codecs:
        raise ValueError(
            f"Unsupported Parquet compression '{compression}'. "
            f"Expected one of: {sorted(allowed_codecs)}"
        )

    dst_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dst_path.with_name(dst_path.name + ".tmp")
    if tmp_path.exists():
        tmp_path.unlink()

    null_tuple = tuple(null_strings)
    expected_columns = _read_csv_header(src_path)
    csv_size_bytes = src_path.stat().st_size

    start_time = time.perf_counter()
    con = duckdb.connect(":memory:")
    used_sample_size = sample_size
    try:
        logger.info("Starting CSV-to-Parquet conversion: %s -> %s", src_path, dst_path)
        read_expr = _build_read_csv_sql(src_path, null_tuple, used_sample_size)
        copy_sql = (
            f"COPY (SELECT * FROM {read_expr}) "
            f"TO {_format_path_sql(tmp_path)} (FORMAT PARQUET, COMPRESSION {codec})"
        )
        try:
            con.execute(copy_sql)
        except duckdb.Error as first_err:
            if used_sample_size != -1:
                logger.warning(
                    "CSV conversion hit a type inference mismatch with sample_size=%d "
                    "(%s). Retrying with full-file type detection (sample_size=-1).",
                    used_sample_size,
                    first_err,
                )
                if tmp_path.exists():
                    tmp_path.unlink()
                used_sample_size = -1
                read_expr = _build_read_csv_sql(src_path, null_tuple, used_sample_size)
                copy_sql = (
                    f"COPY (SELECT * FROM {read_expr}) "
                    f"TO {_format_path_sql(tmp_path)} (FORMAT PARQUET, COMPRESSION {codec})"
                )
                con.execute(copy_sql)
            else:
                raise

        os.replace(tmp_path, dst_path)

        # Validate row count and column names against the source CSV
        csv_row_count = int(
            con.execute(f"SELECT COUNT(*) FROM {read_expr}").fetchone()[0]
        )
        parquet_row_count = int(
            con.execute(
                "SELECT COUNT(*) FROM read_parquet(?)", [str(dst_path)]
            ).fetchone()[0]
        )
        parquet_desc = con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)", [str(dst_path)]
        ).fetchall()
        parquet_columns = [row[0] for row in parquet_desc]

        if csv_row_count != parquet_row_count:
            raise RuntimeError(
                f"Row count mismatch after conversion: CSV has {csv_row_count}, "
                f"Parquet has {parquet_row_count}."
            )
        if expected_columns != parquet_columns:
            raise RuntimeError(
                "Column mismatch after conversion: "
                f"expected {len(expected_columns)} columns, got {len(parquet_columns)}."
            )
        if not src_path.exists():
            raise RuntimeError(f"Original CSV disappeared unexpectedly: {src_path}")

    except Exception as exc:
        if tmp_path.exists():
            tmp_path.unlink()
        logger.error("CSV-to-Parquet conversion failed: %s", exc)
        raise RuntimeError(f"CSV-to-Parquet conversion failed: {exc}") from exc
    finally:
        con.close()

    duration = round(time.perf_counter() - start_time, 3)
    parquet_size_bytes = dst_path.stat().st_size

    logger.info(
        "Parquet conversion complete in %.2fs (%d rows, %d cols, %.2f MiB).",
        duration,
        parquet_row_count,
        len(parquet_columns),
        parquet_size_bytes / (1024 ** 2),
    )

    return ConversionResult(
        csv_path=str(src_path),
        parquet_path=str(dst_path),
        csv_row_count=csv_row_count,
        parquet_row_count=parquet_row_count,
        column_count=len(parquet_columns),
        column_names=parquet_columns,
        duration_seconds=duration,
        csv_size_bytes=csv_size_bytes,
        parquet_size_bytes=parquet_size_bytes,
        validated=True,
    )
