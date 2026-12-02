"""Tests for X-AgenticDB Data & Database pipeline."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

import main as cli_main
from src.data_engine.duckdb_manager import (
    close_database,
    connect_database,
    execute_read_query,
    get_column_names,
    get_failure_distribution,
    get_missing_values_summary,
    get_sample_records,
    get_table_schema,
    get_total_records,
    validate_identifier,
)
from src.data_engine.ingestion import (
    locate_and_validate_dataset,
    prepare_data_pipeline,
    validate_csv_dataset,
)
from src.data_engine.metadata_extractor import (
    extract_metadata,
    generate_and_export_metadata,
)
from src.data_engine.parquet_converter import convert_csv_to_parquet


def _write_sample_csv(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "date,serial_number,model,capacity_bytes,failure,smart_1_raw,smart_2_raw\n"
        "2016-01-01,S001,ModelA,4000787030016,0,10,NA\n"
        "2016-01-01,S002,ModelA,4000787030016,0,20,5\n"
        "2016-01-02,S001,ModelA,4000787030016,1,30,NA\n"
        "2016-01-02,S003,ModelB,3000592982016,0,,8\n"
        "2016-01-03,S004,ModelB,3000592982016,0,0,12\n",
        encoding="utf-8",
    )
    return path


def test_missing_dataset_raises_file_not_found(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Dataset not found"):
        locate_and_validate_dataset(tmp_path)


def test_invalid_format_and_empty_csv_errors(tmp_path: Path) -> None:
    bad_ext = tmp_path / "data.txt"
    bad_ext.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid dataset format"):
        validate_csv_dataset(bad_ext)

    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        validate_csv_dataset(empty_csv)


def test_locate_dataset_search_order(tmp_path: Path) -> None:
    root_csv = _write_sample_csv(tmp_path / "harddrive.csv")
    found = locate_and_validate_dataset(tmp_path)
    assert found == root_csv.resolve()

    # data/raw/harddrive.csv takes priority over project root
    raw_csv = _write_sample_csv(tmp_path / "data" / "raw" / "harddrive.csv")
    found_priority = locate_and_validate_dataset(tmp_path)
    assert found_priority == raw_csv.resolve()


def test_parquet_conversion_preserves_nulls_and_csv(tmp_path: Path) -> None:
    csv_path = _write_sample_csv(tmp_path / "data" / "raw" / "harddrive.csv")
    pq_path = tmp_path / "data" / "processed" / "harddrive.parquet"

    result = convert_csv_to_parquet(csv_path, pq_path)
    assert result.validated is True
    assert result.csv_row_count == 5
    assert result.parquet_row_count == 5
    assert result.column_count == 7
    assert csv_path.exists()

    conn = connect_database(tmp_path / "data" / "test.duckdb", parquet_path=pq_path)
    try:
        # Missing values ("NA" and empty cell) must remain NULL, not 0
        missing = get_missing_values_summary(conn, parquet_path=pq_path)
        by_col = {m["column_name"]: m for m in missing}
        assert by_col["smart_1_raw"]["missing_count"] == 1
        assert by_col["smart_2_raw"]["missing_count"] == 2
        assert by_col["failure"]["missing_count"] == 0
    finally:
        close_database(conn)


def test_duckdb_manager_queries_and_security(tmp_path: Path) -> None:
    csv_path = _write_sample_csv(tmp_path / "data" / "raw" / "harddrive.csv")
    status = prepare_data_pipeline(tmp_path)
    assert status.conversion_performed is True
    assert csv_path.exists()

    # Second run should skip conversion
    status_2 = prepare_data_pipeline(tmp_path)
    assert status_2.conversion_performed is False
    assert status_2.parquet_already_existed is True

    conn = connect_database(status.paths.duckdb_path, parquet_path=status.paths.parquet_path)
    try:
        assert get_total_records(conn, parquet_path=status.paths.parquet_path) == 5
        cols = get_column_names(conn, parquet_path=status.paths.parquet_path)
        assert cols[0] == "date" and "failure" in cols

        schema = get_table_schema(conn, parquet_path=status.paths.parquet_path)
        assert len(schema) == 7

        sample_df = get_sample_records(conn, limit=5, parquet_path=status.paths.parquet_path)
        assert isinstance(sample_df, pd.DataFrame)
        assert len(sample_df) == 5

        dist = get_failure_distribution(conn, parquet_path=status.paths.parquet_path)
        assert dist == [
            {"value": 0, "count": 4, "percentage": 80.0},
            {"value": 1, "count": 1, "percentage": 20.0},
        ]

        # Safe parameterized read query works
        df = execute_read_query(
            conn,
            "SELECT model, COUNT(*) AS cnt FROM harddrive WHERE failure = ? GROUP BY model ORDER BY model",
            params=[0],
        )
        assert df["cnt"].sum() == 4

        # String literal containing 'DROP' is allowed
        df_lit = execute_read_query(
            conn,
            "SELECT COUNT(*) AS cnt FROM harddrive WHERE model = 'DROP TABLE harddrive'",
        )
        assert int(df_lit.iloc[0]["cnt"]) == 0

        # Destructive SQL and SQL injection attempts are blocked
        for bad_sql in [
            "DROP TABLE harddrive",
            "DELETE FROM harddrive",
            "INSERT INTO harddrive VALUES (1)",
            "COPY harddrive TO 'evil.csv'",
            "SELECT 1; DROP TABLE harddrive",
        ]:
            with pytest.raises((PermissionError, ValueError)):
                execute_read_query(conn, bad_sql)

        with pytest.raises(ValueError):
            validate_identifier("failure; DROP TABLE x")
    finally:
        close_database(conn)


def test_metadata_extraction_and_main_cli(tmp_path: Path) -> None:
    _write_sample_csv(tmp_path / "data" / "raw" / "harddrive.csv")
    exit_code = cli_main.main(["--project-root", str(tmp_path)])
    assert exit_code == 0

    meta_file = tmp_path / "data" / "metadata" / "metadata.json"
    assert meta_file.exists()
    meta = json.loads(meta_file.read_text(encoding="utf-8"))

    assert meta["dataset_name"] == "harddrive"
    assert meta["row_count"] == 5
    assert meta["column_count"] == 7
    assert meta["contains_raw_records"] is False
    assert meta["llm_safe_metadata_only"] is True
    assert meta["target_column"]["column_name"] == "failure"
    assert meta["target_column"]["positive_class_count"] == 1
    assert all(c["distinct_count_is_approximate"] is True for c in meta["columns"])


def test_real_project_artifacts_if_present() -> None:
    """Validate the real graduation dataset outputs once main.py has been run."""
    project_root = Path(__file__).resolve().parent.parent
    csv_path = (
        project_root / "harddrive.csv"
        if (project_root / "harddrive.csv").exists()
        else project_root.parent / "harddrive.csv"
    )
    pq_path = project_root / "data" / "processed" / "harddrive.parquet"
    meta_path = project_root / "data" / "metadata" / "metadata.json"
    db_path = project_root / "data" / "x_agenticdb.duckdb"

    if not pq_path.exists():
        pytest.skip("Real Parquet dataset has not been generated yet.")

    assert csv_path.exists() and csv_path.stat().st_size == 1_257_878_049
    assert pq_path.exists() and pq_path.stat().st_size > 0
    assert db_path.exists()
    assert meta_path.exists()

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    assert meta["row_count"] == 3_179_295
    assert meta["column_count"] == 95
    assert meta["contains_raw_records"] is False

    conn = connect_database(db_path, parquet_path=pq_path)
    try:
        total = get_total_records(conn, parquet_path=pq_path)
        assert total == 3_179_295
        cols = get_column_names(conn, parquet_path=pq_path)
        assert len(cols) == 95
        sample = get_sample_records(conn, limit=5, parquet_path=pq_path)
        assert sample.shape == (5, 95)
        dist = get_failure_distribution(conn, parquet_path=pq_path)
        assert sum(item["count"] for item in dist) == 3_179_295
    finally:
        close_database(conn)
