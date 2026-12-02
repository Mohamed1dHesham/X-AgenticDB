# X-AgenticDB — Data & Database Pipeline

Data ingestion, Parquet conversion, DuckDB analytics, and privacy-preserving metadata extraction for the **X-AgenticDB** graduation project (Backblaze hard-drive telemetry dataset).

## Project Structure

```text
my-react-app/       # Frontend React + Vite application
data/
  raw/              # Place harddrive.csv here (or in project root)
  processed/        # Generated harddrive.parquet (gitignored, >100 MB)
  metadata/
    metadata.json   # Privacy-safe schema & aggregate statistics (no raw records)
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
pip install -r requirements.txt
```

Place `harddrive.csv` in `data/raw/harddrive.csv` (or in the project root).

## Usage

Run the pipeline:

```powershell
python main.py
```

Optional flags:
- `python main.py --force-convert` — Rebuild `data/processed/harddrive.parquet` from CSV.
- `python main.py --refresh-metadata` — Regenerate `data/metadata/metadata.json`.
- `python main.py --skip-sample` — Omit printing the 5-row sample preview.

Run the tests:

```powershell
python -m pytest -v
```
