"""
End-to-end, per source:
  ingest (API -> raw JSON) -> silver (raw -> Parquet) -> warehouse (Parquet -> DuckDB + SCD2)

Silver always runs, even if ingest failed: it picks up EVERY raw batch that has a
manifest and isn't in silver yet (including batches fixed later by --replay).

  python api_ingestion\\run_pipeline.py                                # env dev, source products
  python api_ingestion\\run_pipeline.py --env dev --source recipes
  python api_ingestion\\run_pipeline.py --env dev --all-sources       # every enabled source
  set PIPELINE_ENV=prod  (or --env prod)                                # prod needs its env vars

Exit code = the worst step of the worst source. A broken config for one source
does not stop the other sources.
"""

import argparse
import logging
import os
import sys

import config_loader
import ingest
import silver
import warehouse


def run_source(env: str, source: str, log) -> int:
    try:
        cfg = config_loader.load(env, source)
    except config_loader.ConfigError as e:
        log.error("[%s/%s] config error: %s", env, source, e)
        return 6
    log.info("=== [%s/%s] step 1: ingest (bronze) ===", env, source)
    rc_ingest = ingest.run(cfg, fresh=False, forced_fail=set())
    log.info("=== [%s/%s] step 2: silver ===", env, source)
    rc_silver = silver.run_silver(cfg)
    log.info("=== [%s/%s] step 3: warehouse (DuckDB) ===", env, source)
    rc_dwh = warehouse.run_warehouse(cfg)
    log.info("[%s/%s] ingest exit=%s, silver exit=%s, warehouse exit=%s",
             env, source, rc_ingest, rc_silver, rc_dwh)
    return max(rc_ingest, rc_silver, rc_dwh)


def main() -> int:
    ap = argparse.ArgumentParser(description="run the pipeline for one or all sources")
    ap.add_argument("--env", default=os.environ.get("PIPELINE_ENV", "dev"))
    ap.add_argument("--source", action="append", help="source name (repeatable); default products")
    ap.add_argument("--all-sources", action="store_true", help="every enabled source in config/sources/")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)-8s %(message)s",
                        datefmt="%H:%M:%S")
    log = logging.getLogger("pipeline")

    sources = config_loader.list_sources() if args.all_sources else (args.source or ["products"])
    results = {s: run_source(args.env, s, log) for s in sources}
    log.info("=== summary [%s]: %s ===", args.env, ", ".join(f"{s}={rc}" for s, rc in results.items()))
    return max(results.values()) if results else 0


if __name__ == "__main__":
    sys.exit(main())
