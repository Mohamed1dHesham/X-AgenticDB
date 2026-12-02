"""Main entry point for the X-AgenticDB Data & Database pipeline.

Run ``python main.py`` to validate the raw dataset, convert CSV to Parquet
when needed, query summary diagnostics through DuckDB, and export metadata.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Sequence

import pandas as pd

from src.data_engine.duckdb_manager import (
    close_database,
    connect_database,
    get_column_names,
    get_failure_distribution,
    get_missing_values_summary,
    get_sample_records,
    get_table_schema,
    get_total_records,
)
from src.data_engine.ingestion import prepare_data_pipeline
from src.data_engine.metadata_extractor import generate_and_export_metadata

logger = logging.getLogger(__name__)


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="X-AgenticDB Data & Database Pipeline"
    )
    parser.add_argument(
        "--project-root",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="Root directory of the X-AgenticDB project.",
    )
    parser.add_argument(
        "--force-convert",
        action="store_true",
        help="Re-convert CSV to Parquet even if harddrive.parquet already exists.",
    )
    parser.add_argument(
        "--refresh-metadata",
        action="store_true",
        help="Regenerate data/metadata/metadata.json even if it already exists.",
    )
    parser.add_argument(
        "--skip-sample",
        action="store_true",
        help="Skip printing the first 5 sample records to stdout.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    return parser.parse_args(argv)


def run_pipeline(
    project_root: str | Path = ".",
    *,
    force_convert: bool = False,
    refresh_metadata: bool = False,
    skip_sample: bool = False,
) -> int:
    """Execute the end-to-end X-AgenticDB data pipeline."""
    # 1-3. Locate dataset, check Parquet existence, convert only when needed
    status = prepare_data_pipeline(
        project_root=project_root,
        force_convert=force_convert,
    )
    paths = status.paths

    print("=== X-AgenticDB Data Pipeline ===")
    print(f"CSV source     : {paths.csv_path}")
    print(f"Parquet target : {paths.parquet_path}")
    if status.conversion_performed and status.conversion_result is not None:
        conv = status.conversion_result
        print(
            f"Conversion     : completed in {conv.duration_seconds:.2f}s "
            f"({conv.parquet_size_bytes / (1024 ** 2):.2f} MiB, "
            f"validated={conv.validated})"
        )
    else:
        print("Conversion     : skipped (valid Parquet file already exists)")

    # 4. Connect to DuckDB
    conn = connect_database(
        db_path=paths.duckdb_path,
        parquet_path=paths.parquet_path,
    )
    try:
        # 5. Print total record count
        total_records = get_total_records(conn, parquet_path=paths.parquet_path)
        print(f"\nTotal records  : {total_records:,}")

        # 6. Display column names and schema
        schema = get_table_schema(conn, parquet_path=paths.parquet_path)
        column_names = get_column_names(conn, parquet_path=paths.parquet_path)
        print(f"Column count   : {len(column_names)}")
        print("\nSchema (first 15 columns shown; full list in metadata.json):")
        for col in schema[:15]:
            print(f"  - {col['column_name']}: {col['data_type']}")
        if len(schema) > 15:
            print(f"  ... ({len(schema) - 15} more columns)")

        # 7. Display the first five records
        if not skip_sample:
            sample_df = get_sample_records(conn, limit=5, parquet_path=paths.parquet_path)
            print("\nFirst 5 records (first 8 columns shown for readability):")
            preview_cols = list(sample_df.columns[:8])
            with pd.option_context("display.max_columns", 8, "display.width", 140):
                print(sample_df[preview_cols].to_string(index=False))

        # 8. Display missing-value summary
        missing_summary = get_missing_values_summary(
            conn, parquet_path=paths.parquet_path, only_with_missing=True
        )
        print(
            f"\nMissing-value summary ({len(missing_summary)} of {len(column_names)} "
            "columns contain NULLs):"
        )
        for item in missing_summary[:15]:
            print(
                f"  - {item['column_name']}: "
                f"{item['missing_count']:,} ({item['missing_percentage']:.2f}%)"
            )
        if len(missing_summary) > 15:
            print(f"  ... ({len(missing_summary) - 15} more columns with missing values)")

        # 9. Display failure distribution if the failure column exists
        if "failure" in column_names:
            failure_dist = get_failure_distribution(
                conn, failure_column="failure", parquet_path=paths.parquet_path
            )
            print("\nFailure column distribution:")
            for entry in failure_dist:
                print(
                    f"  - failure={entry['value']}: "
                    f"{entry['count']:,} ({entry['percentage']:.4f}%)"
                )
        else:
            print("\nFailure column not present in dataset.")

        # Generate metadata.json if missing, converted, or explicitly requested
        if (
            not paths.metadata_path.exists()
            or status.conversion_performed
            or refresh_metadata
        ):
            _, meta_path = generate_and_export_metadata(
                conn,
                parquet_path=paths.parquet_path,
                output_path=paths.metadata_path,
            )
            print(f"\nMetadata JSON  : {meta_path}")
        else:
            print(f"\nMetadata JSON  : {paths.metadata_path} (already up to date)")

    finally:
        # 10. Close the database connection correctly
        close_database(conn)

    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    _configure_logging(verbose=args.verbose)
    try:
        return run_pipeline(
            project_root=args.project_root,
            force_convert=args.force_convert,
            refresh_metadata=args.refresh_metadata,
            skip_sample=args.skip_sample,
        )
    except (FileNotFoundError, ValueError, RuntimeError, PermissionError) as exc:
        logger.error("Pipeline aborted: %s", exc)
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
