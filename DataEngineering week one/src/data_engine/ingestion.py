"""Dataset discovery, validation, and pipeline preparation.

Provides helpers to locate ``harddrive.csv``, validate its structure, and
trigger Parquet conversion only when required.
"""

from __future__ import annotations

import csv
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from src.data_engine.parquet_converter import (
    ConversionResult,
    convert_csv_to_parquet,
)

logger = logging.getLogger(__name__)

DEFAULT_CSV_NAME = "harddrive.csv"
DEFAULT_PARQUET_NAME = "harddrive.parquet"
DEFAULT_DB_NAME = "x_agenticdb.duckdb"
DEFAULT_METADATA_NAME = "metadata.json"


@dataclass(frozen=True)
class ProjectPaths:
    """Resolved filesystem paths for the X-AgenticDB data pipeline."""

    project_root: Path
    raw_dir: Path
    processed_dir: Path
    metadata_dir: Path
    csv_path: Path
    parquet_path: Path
    duckdb_path: Path
    metadata_path: Path


@dataclass(frozen=True)
class PipelineStatus:
    """Summary returned by :func:`prepare_data_pipeline`."""

    paths: ProjectPaths
    parquet_already_existed: bool
    conversion_performed: bool
    conversion_result: Optional[ConversionResult]


def ensure_project_directories(project_root: str | Path) -> dict[str, Path]:
    """Create the standard ``data/`` folder hierarchy if missing."""
    root = Path(project_root).resolve()
    raw_dir = root / "data" / "raw"
    processed_dir = root / "data" / "processed"
    metadata_dir = root / "data" / "metadata"

    for directory in (raw_dir, processed_dir, metadata_dir):
        directory.mkdir(parents=True, exist_ok=True)

    return {
        "project_root": root,
        "raw_dir": raw_dir,
        "processed_dir": processed_dir,
        "metadata_dir": metadata_dir,
    }


def locate_and_validate_dataset(
    project_root: str | Path = ".",
    *,
    csv_path: str | Path | None = None,
) -> Path:
    """Locate ``harddrive.csv`` in the project and validate its basic format.

    Search order when ``csv_path`` is not explicitly provided:
    1. ``<project_root>/data/raw/harddrive.csv``
    2. ``<project_root>/harddrive.csv`` (kept in place without duplicating)
    3. ``<project_root>/../harddrive.csv`` (parent repo root when run from a subfolder)
    """
    dirs = ensure_project_directories(project_root)
    root = dirs["project_root"]
    raw_dir = dirs["raw_dir"]

    resolved_csv: Optional[Path] = None

    if csv_path is not None:
        candidate = Path(csv_path).resolve()
        if not candidate.exists():
            raise FileNotFoundError(f"Dataset file not found at specified path: {candidate}")
        resolved_csv = candidate
    else:
        csv_candidates = [
            raw_dir / DEFAULT_CSV_NAME,
            root / DEFAULT_CSV_NAME,
            root.parent / DEFAULT_CSV_NAME,
        ]
        for candidate in csv_candidates:
            if candidate.exists() and candidate.is_file():
                resolved_csv = candidate.resolve()
                break

    if resolved_csv is None:
        raise FileNotFoundError(
            "Dataset not found. Place 'harddrive.csv' in "
            f"'{raw_dir}' (or in '{root}')."
        )

    validate_csv_dataset(resolved_csv)
    return resolved_csv


def validate_csv_dataset(csv_path: str | Path) -> tuple[int, list[str]]:
    """Validate that ``csv_path`` is a readable, non-empty CSV with a valid header.

    Returns:
        Tuple of ``(file_size_bytes, header_columns)``.
    """
    path = Path(csv_path).resolve()
    if not path.exists() or not path.is_file():
        raise FileNotFoundError(f"CSV file does not exist: {path}")

    if path.suffix.lower() != ".csv":
        raise ValueError(f"Invalid dataset format '{path.suffix}'; expected a '.csv' file: {path}")

    size_bytes = path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"Dataset CSV file is empty (0 bytes): {path}")

    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            first_row = next(reader, None)
    except UnicodeDecodeError as exc:
        raise ValueError(f"CSV file is not valid UTF-8 text: {path}") from exc
    except csv.Error as exc:
        raise ValueError(f"Malformed CSV format in {path}: {exc}") from exc

    if not header or all(col.strip() == "" for col in header):
        raise ValueError(f"CSV file has no valid column header: {path}")
    if len(set(header)) != len(header):
        raise ValueError(f"CSV header contains duplicate column names: {path}")
    if first_row is None:
        raise ValueError(f"CSV file contains a header but zero data rows: {path}")
    if len(first_row) != len(header):
        raise ValueError(
            f"CSV column count mismatch in first data row: header has {len(header)}, "
            f"first row has {len(first_row)} in {path}"
        )

    logger.info(
        "Validated CSV dataset at %s (%.2f MiB, %d columns).",
        path,
        size_bytes / (1024 ** 2),
        len(header),
    )
    return size_bytes, header


def _is_valid_parquet(parquet_path: Path) -> bool:
    """Check whether a Parquet file exists, is non-empty, and has Parquet magic bytes."""
    if not parquet_path.exists() or not parquet_path.is_file():
        return False
    if parquet_path.stat().st_size < 12:
        return False
    with parquet_path.open("rb") as handle:
        head = handle.read(4)
        handle.seek(-4, 2)
        tail = handle.read(4)
    return head == b"PAR1" and tail == b"PAR1"


def prepare_data_pipeline(
    project_root: str | Path = ".",
    *,
    csv_path: str | Path | None = None,
    parquet_path: str | Path | None = None,
    force_convert: bool = False,
) -> PipelineStatus:
    """Locate/validate the raw dataset and ensure ``harddrive.parquet`` is ready.

    Converts CSV to Parquet only when the Parquet file is missing/invalid or
    when ``force_convert=True``.
    """
    dirs = ensure_project_directories(project_root)
    root = dirs["project_root"]

    resolved_csv = locate_and_validate_dataset(root, csv_path=csv_path)
    resolved_parquet = (
        Path(parquet_path).resolve()
        if parquet_path is not None
        else (dirs["processed_dir"] / DEFAULT_PARQUET_NAME).resolve()
    )

    paths = ProjectPaths(
        project_root=root,
        raw_dir=dirs["raw_dir"],
        processed_dir=dirs["processed_dir"],
        metadata_dir=dirs["metadata_dir"],
        csv_path=resolved_csv,
        parquet_path=resolved_parquet,
        duckdb_path=(root / "data" / DEFAULT_DB_NAME).resolve(),
        metadata_path=(dirs["metadata_dir"] / DEFAULT_METADATA_NAME).resolve(),
    )

    parquet_exists = _is_valid_parquet(resolved_parquet)
    if parquet_exists and not force_convert:
        logger.info("Existing Parquet dataset found at %s; skipping conversion.", resolved_parquet)
        return PipelineStatus(
            paths=paths,
            parquet_already_existed=True,
            conversion_performed=False,
            conversion_result=None,
        )

    conversion_result = convert_csv_to_parquet(
        resolved_csv,
        resolved_parquet,
        overwrite=True,
    )
    return PipelineStatus(
        paths=paths,
        parquet_already_existed=parquet_exists,
        conversion_performed=True,
        conversion_result=conversion_result,
    )
