"""
Open the DuckDB web UI on an environment's warehouse, read-only.

The UI needs a WRITABLE main connection for its own state (_duckdb_ui), so we
start it on an in-memory database and ATTACH the warehouse READ_ONLY. The pipeline
can keep writing to the warehouse while the UI is open (re-run a query to see new
data).

  python api_ingestion\\open_ui.py                 # dev, opens http://localhost:4213
  python api_ingestion\\open_ui.py --env prod
  python api_ingestion\\open_ui.py --no-browser
"""

import argparse
import os
import sys
from pathlib import Path

import duckdb

import config_loader


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=os.environ.get("PIPELINE_ENV", "dev"))
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()

    sources = config_loader.list_sources()
    db = Path(config_loader.load(args.env, sources[0])["warehouse"]["path"])
    if not db.exists():
        sys.exit(f"Warehouse not found: {db}\nRun: python api_ingestion\\run_pipeline.py --env {args.env}")

    con = duckdb.connect()  # in-memory, writable -> UI can store its state
    con.execute(f"ATTACH '{db.as_posix()}' AS dw (READ_ONLY)")
    con.execute("USE dw")
    con.execute("CALL start_ui_server()" if args.no_browser else "CALL start_ui()")
    print(f"DuckDB UI on http://localhost:4213  - env '{args.env}', warehouse {db} attached read-only as 'dw'")
    print("Try:  SELECT * FROM gold.dim_product WHERE is_current;")
    input("Press Enter to stop the UI...")


if __name__ == "__main__":
    main()
