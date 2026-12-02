"""X-AgenticDB Data Engine package."""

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
    PipelineStatus,
    ProjectPaths,
    locate_and_validate_dataset,
    prepare_data_pipeline,
    validate_csv_dataset,
)
from src.data_engine.metadata_extractor import (
    export_metadata_json,
    extract_metadata,
    generate_and_export_metadata,
)
from src.data_engine.parquet_converter import (
    ConversionResult,
    convert_csv_to_parquet,
)

__all__ = [
    "ConversionResult",
    "PipelineStatus",
    "ProjectPaths",
    "close_database",
    "connect_database",
    "convert_csv_to_parquet",
    "execute_read_query",
    "export_metadata_json",
    "extract_metadata",
    "generate_and_export_metadata",
    "get_column_names",
    "get_failure_distribution",
    "get_missing_values_summary",
    "get_sample_records",
    "get_table_schema",
    "get_total_records",
    "locate_and_validate_dataset",
    "prepare_data_pipeline",
    "validate_csv_dataset",
    "validate_identifier",
]
