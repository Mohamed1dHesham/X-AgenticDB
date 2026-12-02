# X-AgenticDB

Data ingestion, Parquet conversion, DuckDB analytics, and privacy-preserving metadata extraction for the **X-AgenticDB** graduation project (Backblaze hard-drive telemetry dataset), alongside the React frontend.

## Project Structure

```text
my-react-app/                  # Frontend React + Vite application
DataEngineering week one/
  data/
    raw/                       # Place harddrive.csv here (or in repo/folder root)
    processed/                 # Generated harddrive.parquet (gitignored, >100 MB)
    metadata/
      metadata.json            # Privacy-safe schema & aggregate statistics (no raw records)
    x_agenticdb.duckdb
  src/
    data_engine/
      ingestion.py
      parquet_converter.py
      duckdb_manager.py
      metadata_extractor.py
  tests/
    test_data_engine.py
  main.py
  requirements.txt
```

## Setup

```powershell
cd "DataEngineering week one"
pip install -r requirements.txt
```

Place `harddrive.csv` in `DataEngineering week one/data/raw/harddrive.csv`, `DataEngineering week one/harddrive.csv`, or the repository root.

## Usage

Run the pipeline:

```powershell
cd "DataEngineering week one"
python main.py
```

Optional flags:
- `python main.py --force-convert` — Rebuild `data/processed/harddrive.parquet` from CSV.
- `python main.py --refresh-metadata` — Regenerate `data/metadata/metadata.json`.
- `python main.py --skip-sample` — Omit printing the 5-row sample preview.

Run the tests:

```powershell
cd "DataEngineering week one"
python -m pytest -v
```
