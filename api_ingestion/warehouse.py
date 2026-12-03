"""
Warehouse load: silver Parquet -> DuckDB (local stand-in for Redshift).

Loads the latest complete silver snapshot of ONE source (silver/<source>/_latest.json).
All sources share one DuckDB file per environment; table names must be unique across sources.

  1. VERIFY     silver manifest exists; every parquet file matches its md5
  2. SKIP       if this batch is already in etl_load_log (idempotent)
  3. SCHEMA     per table, compare Parquet columns vs warehouse columns:
                  table missing            -> CREATE TABLE from Parquet schema
                  new column in Parquet    -> ALTER TABLE ADD COLUMN   (SCHEMA-EVOLVED)
                  column gone from Parquet -> column KEPT, loaded as NULL (DEVELOPER CHECK)
                  type differs             -> load ABORTED, nothing changed (DEVELOPER CHECK)
                Never DROP / RENAME / ALTER TYPE automatically.
  4. LOAD       full snapshot -> DELETE + INSERT ... BY NAME, all 4 tables in ONE
                transaction (DDL included). Any error -> ROLLBACK, warehouse untouched.
  5. RECONCILE  rows loaded == rows in the silver manifest, else rollback
  6. SCD2       gold.dim_product history updated in the SAME transaction (see scd2.py)
  7. LOG        etl_load_log row per table; one alert per run

Redshift equivalent:  COPY ... FROM 's3://.../products.parquet' FORMAT AS PARQUET
                      inside BEGIN/COMMIT, with ALTER TABLE ADD COLUMN before it.

Usage
  python warehouse.py                  # load latest silver snapshot
  python warehouse.py --batch B130449  # load a specific silver batch
  python warehouse.py --force          # reload even if already loaded
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

import duckdb

import config_loader
import scd2
from ingest import HERE, AlertCollector, LocalS3, now_iso
from silver import file_md5

log = logging.getLogger("dwh")

EVOLVED = "SCHEMA-EVOLVED"
DEV_CHECK = "DEVELOPER CHECK"


class LoadError(Exception):
    pass


def q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def parquet_src(path: Path) -> str:
    p = path.as_posix().replace("'", "''")
    return f"read_parquet('{p}', hive_partitioning = false)"


def table_columns(con, schema: str, table: str) -> dict[str, str] | None:
    rows = con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [schema, table]).fetchall()
    return {r[0]: r[1] for r in rows} if rows else None


def find_silver_batch(s3: LocalS3, source: str, batch: str | None) -> str | None:
    if batch:
        hits = sorted(s3.path(f"silver/{source}").glob(f"run_date=*/batch_id={batch}/_manifest.json"))
        return hits[-1].parent.relative_to(s3.base).as_posix() if hits else None
    latest = s3.get_json(f"silver/{source}/_latest.json")
    return latest["path"] if latest else None


def run_warehouse(cfg: dict, batch: str | None = None, force: bool = False) -> int:
    source = cfg["source_name"]
    wcfg = cfg["warehouse"]
    s3 = LocalS3(HERE / cfg["s3_root"], cfg["bucket"])
    alerts = AlertCollector(s3, f"warehouse_{source}", cfg.get("alert_webhook_env"), prefix="WAREHOUSE")
    sch = wcfg["schema"]
    db_path = (HERE / wcfg["path"]).resolve()
    db_path.parent.mkdir(parents=True, exist_ok=True)

    prefix = find_silver_batch(s3, source, batch)
    if not prefix:
        log.error("No silver batch %s found", batch or "(latest)")
        return 4
    manifest = s3.get_json(f"{prefix}/_manifest.json")
    batch_id = manifest["batch_id"]
    events: list[str] = []

    con = duckdb.connect(str(db_path))
    try:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {q(sch)}")
        con.execute(f"""CREATE TABLE IF NOT EXISTS {q(sch)}.etl_load_log (
            batch_id VARCHAR, run_date VARCHAR, table_name VARCHAR, rows_loaded BIGINT,
            schema_version INTEGER, loaded_at TIMESTAMPTZ, source VARCHAR)""")
        if "source" not in table_columns(con, sch, "etl_load_log"):
            # log created before multi-source support: every existing row is from 'products'
            con.execute(f"ALTER TABLE {q(sch)}.etl_load_log ADD COLUMN source VARCHAR")
            con.execute(f"UPDATE {q(sch)}.etl_load_log SET source = 'products' WHERE source IS NULL")

        already = con.execute(f"SELECT count(*) FROM {q(sch)}.etl_load_log "
                              f"WHERE source = ? AND batch_id = ? AND run_date = ?",
                              [source, batch_id, manifest["run_date"]]).fetchone()[0]
        if already and not force:
            log.info("Warehouse already has %s loaded - skipping (use --force to reload)", batch_id)
            return 0

        # ---- 1. VERIFY files before touching the warehouse -----------------
        for tname, info in manifest["tables"].items():
            p = s3.path(info["file"])
            if not p.exists():
                raise LoadError(f"silver file missing: {info['file']}")
            if file_md5(p)[1] != info["md5"]:
                raise LoadError(f"checksum mismatch: {info['file']}")

        log.info("Loading silver %s (schema v%s) into %s [%s]",
                 batch_id, manifest.get("schema_version"), db_path.name, sch)

        # ---- 2-4. SCHEMA SYNC + LOAD, all in ONE transaction ----------------
        con.execute("BEGIN TRANSACTION")
        try:
            loaded = {}
            for tname, info in manifest["tables"].items():
                src = parquet_src(s3.path(info["file"]))
                fq = f"{q(sch)}.{q(tname)}"
                src_cols = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
                tgt_cols = table_columns(con, sch, tname)

                if tgt_cols is None:
                    con.execute(f"CREATE TABLE {fq} AS SELECT * FROM {src} LIMIT 0")
                    log.info("created table %s (%d columns)", fq, len(src_cols))
                else:
                    mismatched = [f"{c}: warehouse {tgt_cols[c]} vs parquet {t}"
                                  for c, t in src_cols.items() if c in tgt_cols and tgt_cols[c] != t]
                    if mismatched:
                        raise LoadError(f"{DEV_CHECK}: type change on {tname}: {mismatched}. "
                                        f"Warehouse NOT altered; migrate the column by hand.")
                    for c, t in src_cols.items():
                        if c not in tgt_cols:
                            con.execute(f"ALTER TABLE {fq} ADD COLUMN {q(c)} {t}")
                            events.append(f"{EVOLVED}: {tname}.{c} {t} added to warehouse")
                            log.info("ALTER TABLE %s ADD COLUMN %s %s", fq, c, t)
                    missing = [c for c in tgt_cols if c not in src_cols]
                    if missing:
                        events.append(f"{DEV_CHECK}: {tname}: column(s) {missing} not in batch "
                                      f"{batch_id} - KEPT in warehouse, loaded as NULL")

                # full snapshot: replace contents; BY NAME = match columns by name, missing -> NULL
                con.execute(f"DELETE FROM {fq}")
                con.execute(f"INSERT INTO {fq} BY NAME SELECT * FROM {src}")
                n = con.execute(f"SELECT count(*) FROM {fq}").fetchone()[0]
                if n != info["rows"]:
                    raise LoadError(f"{tname}: loaded {n} rows, manifest says {info['rows']}")
                loaded[tname] = n

            # SCD2 history - same transaction: current + history commit together or not at all
            if wcfg.get("scd2"):
                st = wcfg["scd2"]["source_table"]
                scd2.apply_scd2(con, cfg, parquet_src(s3.path(manifest["tables"][st]["file"])),
                                batch_id, manifest["run_date"], f"{q(sch)}.{q(st)}", events)

            for tname, n in loaded.items():
                con.execute(f"INSERT INTO {q(sch)}.etl_load_log BY NAME SELECT ? AS batch_id, "
                            f"? AS run_date, ? AS table_name, ? AS rows_loaded, ? AS schema_version, "
                            f"now() AS loaded_at, ? AS source",
                            [batch_id, manifest["run_date"], tname, n, manifest.get("schema_version"), source])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        log.info("Warehouse loaded %s: %s", batch_id, ", ".join(f"{t}={n}" for t, n in loaded.items()))
        rc = 0
    except Exception as e:
        msg = str(e) if isinstance(e, (LoadError, scd2.SCDError)) else f"{type(e).__name__}: {e}"
        log.error("Warehouse load of %s FAILED (rolled back): %s", batch_id, msg)
        alerts.add(batch_id, msg)
        rc = 1
    finally:
        con.close()

    for ev in events:
        log.warning(ev)
        alerts.add("developer-check" if ev.startswith(DEV_CHECK) else "schema-evolved", ev)
    run_id = datetime.now().strftime("RUN%H%M%S")
    today = datetime.now().strftime("%Y-%m-%d")
    if rc:
        alerts.flush(run_id, today, "FAILED", "Load rolled back; warehouse still holds the previous snapshot.")
    elif any(e.startswith(DEV_CHECK) for e in events):
        alerts.flush(run_id, today, "DEVELOPER-CHECK", "Loaded. Nothing was dropped or retyped.")
    elif events:
        alerts.flush(run_id, today, "SCHEMA-EVOLVED", "Loaded; columns added (additive only).")
    return rc


def main() -> int:
    ap = argparse.ArgumentParser(description="silver parquet -> DuckDB warehouse")
    config_loader.add_args(ap)
    ap.add_argument("--batch", help="silver batch id to load (default: latest)")
    ap.add_argument("--force", action="store_true", help="reload even if already loaded")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s",
                        datefmt="%H:%M:%S")
    return run_warehouse(config_loader.from_args(args), args.batch, args.force)


if __name__ == "__main__":
    sys.exit(main())
