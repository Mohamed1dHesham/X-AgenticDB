"""DuckDB connection management and safe Parquet query utilities for X-AgenticDB.

Provides parameterized, read-safe query helpers backed by DuckDB and Apache
Parquet so multi-million-row analytics run without loading the full dataset
into Pandas.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)

DEFAULT_DB_PATH = Path("data/x_agenticdb.duckdb")
DEFAULT_PARQUET_PATH = Path("data/processed/harddrive.parquet")
DEFAULT_VIEW_NAME = "harddrive"

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_ALLOWED_READ_FIRST_KEYWORDS = frozenset(
    {"SELECT", "WITH", "DESCRIBE", "SHOW", "EXPLAIN", "SUMMARIZE"}
)

_FORBIDDEN_SQL_KEYWORDS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "DROP",
        "ALTER",
        "CREATE",
        "REPLACE",
        "TRUNCATE",
        "MERGE",
        "UPSERT",
        "COPY",
        "EXPORT",
        "IMPORT",
        "ATTACH",
        "DETACH",
        "CALL",
        "PRAGMA",
        "INSTALL",
        "LOAD",
        "SET",
        "RESET",
        "VACUUM",
        "CHECKPOINT",
        "GRANT",
        "REVOKE",
    }
)


def validate_identifier(
    identifier: str,
    *,
    allowed: Iterable[str] | None = None,
) -> str:
    """Validate that a SQL identifier (table, view, or column) is safe to use.

    Args:
        identifier: Column, table, or view name to validate.
        allowed: Optional allowlist of known valid identifiers (for example,
            actual column names retrieved from ``DESCRIBE``).

    Returns:
        The validated identifier string.

    Raises:
        ValueError: If the identifier contains unsafe characters or is not in
            ``allowed``.
    """
    if not isinstance(identifier, str) or not _IDENTIFIER_RE.match(identifier):
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")

    if allowed is not None:
        allowed_set = set(allowed)
        if identifier not in allowed_set:
            raise ValueError(
                f"Identifier {identifier!r} is not present in allowed identifiers."
            )

    return identifier


def quote_identifier(
    identifier: str,
    *,
    allowed: Iterable[str] | None = None,
) -> str:
    """Validate and double-quote a SQL identifier."""
    safe = validate_identifier(identifier, allowed=allowed)
    return f'"{safe}"'


def _resolve_parquet_path(parquet_path: str | Path | None) -> Path:
    """Resolve and validate that the target Parquet file exists."""
    target = Path(parquet_path if parquet_path is not None else DEFAULT_PARQUET_PATH).resolve()
    if not target.exists() or not target.is_file():
        raise FileNotFoundError(f"Parquet file not found: {target}")
    return target


def _strip_sql_comments_and_literals(query: str) -> str:
    """Replace SQL comments and quoted literals with spaces for keyword inspection."""
    out: list[str] = []
    i = 0
    n = len(query)
    while i < n:
        ch = query[i]
        # Line comment: -- ...
        if ch == "-" and i + 1 < n and query[i + 1] == "-":
            while i < n and query[i] != "\n":
                i += 1
            out.append(" ")
            continue
        # Block comment: /* ... */
        if ch == "/" and i + 1 < n and query[i + 1] == "*":
            i += 2
            while i + 1 < n and not (query[i] == "*" and query[i + 1] == "/"):
                i += 1
            i += 2
            out.append(" ")
            continue
        # Single-quoted string literal
        if ch == "'":
            i += 1
            while i < n:
                if query[i] == "'" and i + 1 < n and query[i + 1] == "'":
                    i += 2
                    continue
                if query[i] == "'":
                    i += 1
                    break
                i += 1
            out.append(" '' ")
            continue
        # Double-quoted identifier
        if ch == '"':
            i += 1
            while i < n:
                if query[i] == '"' and i + 1 < n and query[i + 1] == '"':
                    i += 2
                    continue
                if query[i] == '"':
                    i += 1
                    break
                i += 1
            out.append(" IDENT ")
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _validate_read_only_sql(query: str) -> str:
    """Ensure ``query`` is a single, read-only SQL statement."""
    if not isinstance(query, str) or not query.strip():
        raise ValueError("SQL query must be a non-empty string.")

    stripped = _strip_sql_comments_and_literals(query).strip()
    if not stripped:
        raise ValueError("SQL query contains no executable tokens.")

    # Allow at most a single trailing semicolon; reject multi-statement queries.
    if stripped.endswith(";"):
        stripped = stripped[:-1].rstrip()
    if ";" in stripped:
        raise ValueError("Multiple SQL statements are not allowed in execute_read_query.")

    tokens = re.findall(r"[A-Za-z_][A-Za-z0-9_]*", stripped.upper())
    if not tokens:
        raise ValueError("SQL query contains no valid SQL keywords.")

    if tokens[0] not in _ALLOWED_READ_FIRST_KEYWORDS:
        raise PermissionError(
            f"Only read-only queries ({sorted(_ALLOWED_READ_FIRST_KEYWORDS)}) are allowed; "
            f"got '{tokens[0]}'."
        )

    forbidden_found = _FORBIDDEN_SQL_KEYWORDS.intersection(tokens)
    if forbidden_found:
        raise PermissionError(
            f"Forbidden SQL operation(s) detected in read query: {sorted(forbidden_found)}"
        )

    return query.strip()


def connect_database(
    db_path: str | Path = DEFAULT_DB_PATH,
    *,
    read_only: bool = False,
    parquet_path: str | Path | None = None,
    register_view: bool = True,
    view_name: str = DEFAULT_VIEW_NAME,
) -> duckdb.DuckDBPyConnection:
    """Connect to the X-AgenticDB DuckDB database file.

    When ``read_only=False`` and ``register_view=True`` (and the Parquet file
    exists), creates or updates a lightweight view named ``harddrive`` pointing
    directly to ``harddrive.parquet`` without copying data.
    """
    resolved_db = Path(db_path).resolve()
    if not read_only:
        resolved_db.parent.mkdir(parents=True, exist_ok=True)
    elif not resolved_db.exists():
        raise FileNotFoundError(
            f"Cannot open non-existent DuckDB database in read-only mode: {resolved_db}"
        )

    conn = duckdb.connect(str(resolved_db), read_only=read_only)
    logger.info("Connected to DuckDB at %s (read_only=%s).", resolved_db, read_only)

    if not read_only and register_view:
        candidate_pq = (
            Path(parquet_path).resolve()
            if parquet_path is not None
            else DEFAULT_PARQUET_PATH.resolve()
        )
        if candidate_pq.exists() and candidate_pq.is_file():
            safe_view = quote_identifier(view_name)
            safe_pq_literal = "'" + str(candidate_pq).replace("'", "''") + "'"
            conn.execute(
                f"CREATE OR REPLACE VIEW {safe_view} AS "
                f"SELECT * FROM read_parquet({safe_pq_literal})"
            )
            logger.debug("Registered DuckDB view %s -> %s", safe_view, candidate_pq)

    return conn


def close_database(conn: duckdb.DuckDBPyConnection | None) -> None:
    """Safely close an open DuckDB connection if it is not already closed."""
    if conn is None:
        return
    try:
        conn.close()
        logger.info("Closed DuckDB connection.")
    except duckdb.Error as exc:
        logger.warning("Ignored error while closing DuckDB connection: %s", exc)


def get_total_records(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_path: str | Path | None = None,
) -> int:
    """Return the exact total row count from the Parquet dataset."""
    pq = _resolve_parquet_path(parquet_path)
    row = conn.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(pq)]).fetchone()
    return int(row[0])


def get_table_schema(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_path: str | Path | None = None,
) -> list[dict[str, str]]:
    """Return column names and DuckDB data types for the Parquet dataset."""
    pq = _resolve_parquet_path(parquet_path)
    rows = conn.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(pq)]).fetchall()
    return [
        {
            "column_name": str(row[0]),
            "data_type": str(row[1]),
            "nullable": str(row[2]),
        }
        for row in rows
    ]


def get_column_names(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_path: str | Path | None = None,
) -> list[str]:
    """Return the ordered list of column names in the Parquet dataset."""
    return [col["column_name"] for col in get_table_schema(conn, parquet_path=parquet_path)]


def get_sample_records(
    conn: duckdb.DuckDBPyConnection,
    *,
    limit: int = 5,
    parquet_path: str | Path | None = None,
) -> pd.DataFrame:
    """Return a bounded sample of rows (default 5) as a Pandas DataFrame."""
    if not isinstance(limit, int) or limit < 1 or limit > 1000:
        raise ValueError("limit must be an integer between 1 and 1000.")
    pq = _resolve_parquet_path(parquet_path)
    return conn.execute(
        "SELECT * FROM read_parquet(?) LIMIT ?", [str(pq), limit]
    ).df()


def get_missing_values_summary(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_path: str | Path | None = None,
    only_with_missing: bool = False,
) -> list[dict[str, Any]]:
    """Compute per-column NULL counts and percentages in a single Parquet scan."""
    pq = _resolve_parquet_path(parquet_path)
    columns = get_column_names(conn, parquet_path=pq)
    if not columns:
        return []

    null_exprs = []
    for col in columns:
        safe_col = quote_identifier(col, allowed=columns)
        null_exprs.append(f"SUM(CASE WHEN {safe_col} IS NULL THEN 1 ELSE 0 END)")

    sql = f"SELECT COUNT(*), {', '.join(null_exprs)} FROM read_parquet(?)"
    row = conn.execute(sql, [str(pq)]).fetchone()
    total_rows = int(row[0])
    null_counts = row[1:]

    summary: list[dict[str, Any]] = []
    for col, missing in zip(columns, null_counts):
        missing_int = int(missing or 0)
        pct = round((missing_int / total_rows) * 100.0, 4) if total_rows > 0 else 0.0
        if only_with_missing and missing_int == 0:
            continue
        summary.append(
            {
                "column_name": col,
                "missing_count": missing_int,
                "non_null_count": total_rows - missing_int,
                "missing_percentage": pct,
            }
        )
    return summary


def get_failure_distribution(
    conn: duckdb.DuckDBPyConnection,
    *,
    failure_column: str = "failure",
    parquet_path: str | Path | None = None,
) -> list[dict[str, Any]]:
    """Return class counts and percentages for the target failure column."""
    pq = _resolve_parquet_path(parquet_path)
    columns = get_column_names(conn, parquet_path=pq)
    safe_col = quote_identifier(failure_column, allowed=columns)

    rows = conn.execute(
        f"""
        SELECT
            {safe_col} AS label,
            COUNT(*) AS row_count,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 6) AS percentage
        FROM read_parquet(?)
        GROUP BY {safe_col}
        ORDER BY {safe_col} ASC NULLS LAST
        """,
        [str(pq)],
    ).fetchall()

    return [
        {
            "value": row[0],
            "count": int(row[1]),
            "percentage": float(row[2]),
        }
        for row in rows
    ]


def execute_read_query(
    conn: duckdb.DuckDBPyConnection,
    query: str,
    *,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    as_dataframe: bool = True,
) -> pd.DataFrame | list[tuple[Any, ...]]:
    """Execute a validated, read-only SQL query with optional parameter binding.

    Blocks destructive or mutating SQL statements such as ``DROP``, ``DELETE``,
    ``INSERT``, ``UPDATE``, ``COPY``, and multi-statement queries.
    """
    safe_sql = _validate_read_only_sql(query)
    if params is not None:
        cursor = conn.execute(safe_sql, params)
    else:
        cursor = conn.execute(safe_sql)

    if as_dataframe:
        return cursor.df()
    return cursor.fetchall()
