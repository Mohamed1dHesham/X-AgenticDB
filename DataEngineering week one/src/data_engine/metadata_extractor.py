"""Privacy-preserving metadata extraction for X-AgenticDB.

Computes structural and aggregate statistics directly from Parquet using a
single-pass DuckDB scan and exports ``data/metadata/metadata.json``.
No raw dataset records are ever stored in or sent through the metadata output.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
import os
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from src.data_engine.duckdb_manager import (
    DEFAULT_PARQUET_PATH,
    get_failure_distribution,
    get_table_schema,
    quote_identifier,
)

logger = logging.getLogger(__name__)

DEFAULT_METADATA_PATH = Path("data/metadata/metadata.json")

_NUMERIC_TYPE_PREFIXES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "INT",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "FLOAT",
    "REAL",
    "DOUBLE",
    "DECIMAL",
)

_TEMPORAL_TYPE_PREFIXES = ("DATE", "TIMESTAMP", "TIME")


def _is_numeric_type(duckdb_type: str) -> bool:
    upper = duckdb_type.upper().strip()
    return any(upper.startswith(prefix) for prefix in _NUMERIC_TYPE_PREFIXES)


def _is_temporal_type(duckdb_type: str) -> bool:
    upper = duckdb_type.upper().strip()
    return any(upper.startswith(prefix) for prefix in _TEMPORAL_TYPE_PREFIXES)


def _to_json_scalar(value: Any) -> Any:
    """Convert DuckDB scalar values into strict JSON-serializable primitives."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Decimal):
        f_val = float(value)
        return f_val if math.isfinite(f_val) else str(value)
    if isinstance(value, (dt.date, dt.datetime, dt.time)):
        return value.isoformat()
    return str(value)


def _identify_target_column(column_names: list[str]) -> str | None:
    """Identify the likely supervised target column without hardcoding failure."""
    if "failure" in column_names:
        return "failure"
    for col in column_names:
        lower = col.lower()
        if "fail" in lower or lower in {"target", "label", "is_failed"}:
            return col
    return None


def extract_metadata(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    dataset_name: str = "harddrive",
) -> dict[str, Any]:
    """Compute aggregate dataset metadata in a single DuckDB Parquet scan.

    Returns a dictionary containing schema, missing-value counts, approximate
    distinct counts (clearly marked), numeric/temporal min & max bounds, and
    target class distribution. Never includes raw sample records.
    """
    pq_path = Path(parquet_path).resolve()
    if not pq_path.exists() or not pq_path.is_file():
        raise FileNotFoundError(f"Parquet file not found for metadata extraction: {pq_path}")

    schema = get_table_schema(conn, parquet_path=pq_path)
    column_names = [col["column_name"] for col in schema]

    # Build a single-pass aggregation query across all columns
    select_exprs: list[str] = ["COUNT(*) AS __row_count"]
    col_specs: list[tuple[str, str, bool]] = []

    for col in schema:
        name = col["column_name"]
        dtype = col["data_type"]
        safe_col = quote_identifier(name, allowed=column_names)
        supports_minmax = _is_numeric_type(dtype) or _is_temporal_type(dtype)
        col_specs.append((name, dtype, supports_minmax))

        select_exprs.append(f"SUM(CASE WHEN {safe_col} IS NULL THEN 1 ELSE 0 END)")
        select_exprs.append(f"APPROX_COUNT_DISTINCT({safe_col})")
        if supports_minmax:
            select_exprs.append(f"MIN({safe_col})")
            select_exprs.append(f"MAX({safe_col})")

    logger.info("Extracting aggregate metadata from %s in a single Parquet scan...", pq_path)
    sql = f"SELECT {', '.join(select_exprs)} FROM read_parquet(?)"
    row = conn.execute(sql, [str(pq_path)]).fetchone()

    row_count = int(row[0])
    idx = 1
    columns_metadata: list[dict[str, Any]] = []
    fully_missing_columns: list[str] = []
    columns_with_missing = 0
    quality_notes: list[str] = []

    for name, dtype, supports_minmax in col_specs:
        missing_count = int(row[idx] or 0)
        approx_distinct = int(row[idx + 1] or 0)
        idx += 2

        min_val = None
        max_val = None
        if supports_minmax:
            min_val = _to_json_scalar(row[idx])
            max_val = _to_json_scalar(row[idx + 1])
            idx += 2

        missing_pct = round((missing_count / row_count) * 100.0, 4) if row_count > 0 else 0.0
        if missing_count > 0:
            columns_with_missing += 1
        if row_count > 0 and missing_count == row_count:
            fully_missing_columns.append(name)

        if (
            name == "capacity_bytes"
            and isinstance(min_val, (int, float))
            and isinstance(max_val, (int, float))
            and 0 < max_val < 1e-100
        ):
            quality_notes.append(
                "Column 'capacity_bytes' contains IEEE-754 subnormal float64 values (~1e-313 to 1e-311), "
                "indicating 64-bit integer byte capacities stored as raw float64 bit patterns."
            )

        col_entry: dict[str, Any] = {
            "name": name,
            "data_type": dtype,
            "missing_count": missing_count,
            "non_null_count": row_count - missing_count,
            "missing_percentage": missing_pct,
            "distinct_count": approx_distinct,
            "distinct_count_is_approximate": True,
            "distinct_count_method": "APPROX_COUNT_DISTINCT",
        }
        if supports_minmax:
            col_entry["min"] = min_val
            col_entry["max"] = max_val

        columns_metadata.append(col_entry)

    if fully_missing_columns:
        quality_notes.append(
            f"{len(fully_missing_columns)} column(s) are 100% missing (all NULL): "
            f"{fully_missing_columns}."
        )

    target_col = _identify_target_column(column_names)
    target_info: dict[str, Any] | None = None
    failure_distribution: list[dict[str, Any]] | None = None

    if target_col is not None:
        failure_distribution = get_failure_distribution(
            conn, failure_column=target_col, parquet_path=pq_path
        )
        target_col_meta = next(
            (c for c in columns_metadata if c["name"] == target_col), None
        )
        positive_entry = next(
            (item for item in failure_distribution if item["value"] == 1), None
        )
        target_info = {
            "column_name": target_col,
            "data_type": target_col_meta["data_type"] if target_col_meta else None,
            "missing_count": target_col_meta["missing_count"] if target_col_meta else None,
            "is_binary_classification": len(failure_distribution) == 2,
            "positive_class_value": 1 if positive_entry is not None else None,
            "positive_class_count": positive_entry["count"] if positive_entry else 0,
            "positive_class_percentage": positive_entry["percentage"] if positive_entry else 0.0,
            "class_distribution_is_approximate": False,
            "class_distribution": failure_distribution,
        }

    metadata: dict[str, Any] = {
        "dataset_name": dataset_name,
        "source_parquet_file": pq_path.name,
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "llm_safe_metadata_only": True,
        "contains_raw_records": False,
        "row_count": row_count,
        "column_count": len(column_names),
        "column_names": column_names,
        "statistics_notes": {
            "distinct_count": "Computed via DuckDB APPROX_COUNT_DISTINCT (HyperLogLog estimate).",
            "missing_count_and_minmax": "Exact values computed over the full Parquet file.",
            "target_class_distribution": "Exact counts computed via GROUP BY.",
        },
        "data_quality_summary": {
            "columns_with_zero_missing": len(column_names) - columns_with_missing,
            "columns_with_missing": columns_with_missing,
            "columns_100_percent_missing": fully_missing_columns,
            "notes": quality_notes,
        },
        "target_column": target_info,
        "failure_distribution": failure_distribution,
        "columns": columns_metadata,
    }
    return metadata


def export_metadata_json(
    metadata: dict[str, Any],
    output_path: str | Path = DEFAULT_METADATA_PATH,
) -> Path:
    """Write extracted metadata dictionary atomically to a JSON file."""
    dst = Path(output_path).resolve()
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(dst.name + ".tmp")

    with tmp.open("w", encoding="utf-8") as handle:
        json.dump(metadata, handle, indent=2, ensure_ascii=False)
        handle.write("\n")

    os.replace(tmp, dst)
    logger.info("Exported metadata JSON to %s", dst)
    return dst


def generate_and_export_metadata(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    output_path: str | Path = DEFAULT_METADATA_PATH,
    dataset_name: str = "harddrive",
) -> tuple[dict[str, Any], Path]:
    """Convenience helper to extract metadata and save ``metadata.json``."""
    metadata = extract_metadata(
        conn, parquet_path=parquet_path, dataset_name=dataset_name
    )
    saved_path = export_metadata_json(metadata, output_path=output_path)
    return metadata, saved_path
