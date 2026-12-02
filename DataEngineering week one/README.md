# X-AgenticDB — Data & Database Pipeline

Data ingestion, Parquet conversion, DuckDB analytics, and privacy-preserving metadata extraction for the **X-AgenticDB** graduation project (Backblaze hard-drive telemetry dataset).

## Folder Structure

```text
DataEngineering week one/
  data/
    raw/                   # Place harddrive.csv here (or in folder/repo root)
    processed/             # Generated harddrive.parquet (gitignored, >100 MB)
    metadata/
      metadata.json        # Privacy-safe schema & aggregate statistics (no raw records)
    x_agenticdb.duckdb     # DuckDB database registering the `harddrive` view
  src/
    data_engine/
      __init__.py
      ingestion.py         # Dataset discovery & CSV validation
      parquet_converter.py # Streaming DuckDB CSV -> Parquet conversion
      duckdb_manager.py    # Safe, read-only DuckDB query helpers
      metadata_extractor.py# Single-pass privacy-safe metadata export
  tests/
    test_data_engine.py    # Automated unit & integration tests
  main.py                  # Main CLI entry point
  requirements.txt         # Python dependencies
  README.md
```

## Setup

```powershell
cd "DataEngineering week one"
pip install -r requirements.txt
```

Place `harddrive.csv` in `DataEngineering week one/data/raw/harddrive.csv`, `DataEngineering week one/harddrive.csv`, or the repository root.

## Usage

Run the full pipeline:

```powershell
cd "DataEngineering week one"
python main.py
```

Optional flags:
- `python main.py --force-convert` — Rebuild `data/processed/harddrive.parquet` from CSV.
- `python main.py --refresh-metadata` — Regenerate `data/metadata/metadata.json`.
- `python main.py --skip-sample` — Omit printing the 5-row sample preview.

Run the test suite:

```powershell
cd "DataEngineering week one"
python -m pytest -v
```
