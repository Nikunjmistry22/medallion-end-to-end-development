"""
SCD Type 2 dimension per source, e.g. gold.dim_product / gold.dim_recipe
(DuckDB; same SQL pattern as Redshift). Configured in config/sources/<source>.json -> scd2.

Each silver snapshot is compared with the CURRENT version of every product:

  product                         action                              end_reason
  ------------------------------  ----------------------------------  ----------
  new product_id                  INSERT version 1                    -
  tracked column changed          close current row, INSERT new ver   changed
  only untracked column changed   UPDATE current row in place (Type 1) -
  product missing from snapshot   close current row                   deleted
  deleted product comes back      INSERT new version                  -
  nothing changed                 nothing                             -

  Columns per row:
    product_sk          surrogate key (one per version)  <- facts join on this
    product_id          business key
    ...business columns...
    row_hash            md5 of the TRACKED columns only
    valid_from          snapshot time (min _ingested_at of the batch)
    valid_to            9999-12-31 while current
    is_current          exactly one TRUE per product (unless deleted)
    end_reason          changed / deleted (null while current)
    _batch_id           batch that created this version

Rules
  * Tracked columns (config warehouse.scd2.tracked_columns) -> Type 2 (new version).
    Everything else, including columns added later by schema evolution -> Type 1.
  * Additive schema only: new silver columns -> ALTER TABLE ADD COLUMN. Never drops.
  * Idempotent: a batch already applied is skipped (gold.dim_product_loads).
  * Out-of-order: a snapshot OLDER than the latest applied one is NOT applied
    (it would rewrite history) -> DEVELOPER CHECK.
  * Tracked-column list changed -> current rows re-hashed, no fake versions.

Usage
  (runs automatically inside warehouse.py, same transaction as the current-table load)
  python scd2.py --env dev --source products --backfill      # build history from ALL silver snapshots, oldest first
                                 # (only when gold.dim_product is empty / missing)
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import config_loader
from ingest import HERE, LocalS3

log = logging.getLogger("scd2")

LINEAGE_DROP = ["_run_date", "_source_page", "_ingested_at", "_processed_at"]
SCD_BASE = {"row_hash", "valid_from", "valid_to", "is_current", "end_reason"}
OPEN_END = "TIMESTAMPTZ '9999-12-31 00:00:00+00'"
DEV_CHECK = "DEVELOPER CHECK"
EVOLVED = "SCHEMA-EVOLVED"


class SCDError(Exception):
    pass


def q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def cols_of(con, schema: str, table: str) -> dict[str, str]:
    return {r[0]: r[1] for r in con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [schema, table]).fetchall()}


def hash_expr(cols: list[str], alias: str = "") -> str:
    a = f"{alias}." if alias else ""
    parts = ", ".join(f"coalesce(CAST({a}{q(c)} AS VARCHAR), '<NULL>')" for c in cols)
    return f"md5(concat_ws('||', {parts}))"


def ensure_tables(con, cfg: dict, current_fq: str, events: list[str]) -> tuple[str, str]:
    """Create dim + loads tables if missing; add new columns (additive only)."""
    s = cfg["warehouse"]["scd2"]
    gsch, tbl = s["schema"], s["table"]
    dim = f"{q(gsch)}.{q(tbl)}"
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {q(gsch)}")
    con.execute(f"CREATE SEQUENCE IF NOT EXISTS {q(gsch)}.{q(tbl + '_sk_seq')} START 1")
    con.execute(f"""CREATE TABLE IF NOT EXISTS {q(gsch)}.{q(tbl + '_loads')} (
        batch_id VARCHAR, run_date VARCHAR, snapshot_ts TIMESTAMPTZ, tracked_columns VARCHAR,
        inserted BIGINT, closed_changed BIGINT, closed_deleted BIGINT, type1_updated BIGINT,
        applied_at TIMESTAMPTZ)""")

    cur_schema, cur_table = [x.strip('"') for x in current_fq.split(".")]
    src_cols = {c: t for c, t in cols_of(con, cur_schema, cur_table).items() if c not in LINEAGE_DROP}
    dim_cols = cols_of(con, gsch, tbl)
    if not dim_cols:
        con.execute(f"""CREATE TABLE {dim} AS
            SELECT 0::BIGINT AS {q(s["surrogate_key"])}, * EXCLUDE ({', '.join(LINEAGE_DROP)}),
                   ''::VARCHAR AS row_hash, now()::TIMESTAMPTZ AS valid_from,
                   now()::TIMESTAMPTZ AS valid_to, TRUE AS is_current, ''::VARCHAR AS end_reason
            FROM {current_fq} LIMIT 0""")
        log.info("created %s", dim)
    else:
        mism = [f"{c}: dim {dim_cols[c]} vs source {t}" for c, t in src_cols.items()
                if c in dim_cols and dim_cols[c] != t]
        if mism:
            raise SCDError(f"{DEV_CHECK}: type change for {dim}: {mism}. Not altered.")
        for c, t in src_cols.items():
            if c not in dim_cols:
                con.execute(f"ALTER TABLE {dim} ADD COLUMN {q(c)} {t}")
                events.append(f"{EVOLVED}: {gsch}.{tbl}.{c} {t} added (Type 1 until added to tracked_columns)")
    return dim, f"{q(gsch)}.{q(tbl + '_loads')}"


def apply_scd2(con, cfg: dict, src_sql: str, batch_id: str, run_date: str,
               current_fq: str, events: list[str]) -> dict | None:
    """Apply one silver snapshot. Must run inside the caller's transaction."""
    s = cfg["warehouse"]["scd2"]
    bk = s["business_key"]
    tracked = s["tracked_columns"]
    dim, loads = ensure_tables(con, cfg, current_fq, events)

    dim_cols = cols_of(con, s["schema"], s["table"])
    missing = [c for c in tracked if c not in dim_cols]
    if missing:
        raise SCDError(f"{DEV_CHECK}: tracked_columns not in {dim}: {missing}")
    scd_cols = SCD_BASE | {s["surrogate_key"]}
    type1 = [c for c in dim_cols if c not in scd_cols and c not in tracked and c not in (bk, "_batch_id")]

    # ---- staging: snapshot shaped like the current table (missing cols -> NULL)
    con.execute("DROP TABLE IF EXISTS stg_snap")
    con.execute(f"CREATE TEMP TABLE stg_snap AS SELECT * FROM {current_fq} LIMIT 0")
    con.execute(f"INSERT INTO stg_snap BY NAME SELECT * FROM {src_sql}")
    con.execute("DROP TABLE IF EXISTS stg")
    con.execute(f"CREATE TEMP TABLE stg AS SELECT *, {hash_expr(tracked)} AS row_hash FROM stg_snap")
    snap_ts, n_stg, dupes = con.execute(
        f"SELECT min(_ingested_at), count(*), count(*) - count(DISTINCT {q(bk)}) FROM stg").fetchone()
    if dupes:
        raise SCDError(f"snapshot {batch_id} has {dupes} duplicate {bk} values")
    if n_stg == 0:
        raise SCDError(f"snapshot {batch_id} is empty - refusing to close every product")

    # ---- guards: idempotent + no rewriting history -------------------------
    if con.execute(f"SELECT count(*) FROM {loads} WHERE batch_id = ? AND run_date = ?",
                   [batch_id, run_date]).fetchone()[0]:
        log.info("SCD2: %s already applied - skipping", batch_id)
        return None
    last = con.execute(f"SELECT max(snapshot_ts), arg_max(tracked_columns, snapshot_ts) FROM {loads}").fetchone()
    if last[0] is not None and snap_ts <= last[0]:
        events.append(f"{DEV_CHECK}: SCD2 skipped {batch_id}: snapshot {snap_ts} is not newer than last "
                      f"applied {last[0]}. History NOT changed (rebuild with --backfill if needed).")
        return None

    # ---- tracked list changed -> re-hash current rows (no fake versions) ----
    tracked_json = json.dumps(tracked)
    if last[1] is not None and last[1] != tracked_json:
        con.execute(f"UPDATE {dim} SET row_hash = {hash_expr(tracked)} WHERE is_current")
        events.append(f"{DEV_CHECK}: SCD2 tracked_columns changed; current rows re-hashed, "
                      f"no new versions created for the change itself")

    # ---- 1. close versions whose tracked columns changed --------------------
    closed_changed = con.execute(f"""
        UPDATE {dim} AS d SET valid_to = ?, is_current = FALSE, end_reason = 'changed'
        FROM stg s
        WHERE d.{q(bk)} = s.{q(bk)} AND d.is_current AND d.row_hash <> s.row_hash""",
        [snap_ts]).fetchone()[0]

    # ---- 2. close products that vanished from the snapshot (soft delete) ----
    closed_deleted = con.execute(f"""
        UPDATE {dim} SET valid_to = ?, is_current = FALSE, end_reason = 'deleted'
        WHERE is_current AND {q(bk)} NOT IN (SELECT {q(bk)} FROM stg)""",
        [snap_ts]).fetchone()[0]

    # ---- 3. Type 1: overwrite untracked columns on unchanged current rows ---
    type1_updated = 0
    if type1:
        sets = ", ".join(f"{q(c)} = s.{q(c)}" for c in type1)
        diff = " OR ".join(f"d.{q(c)} IS DISTINCT FROM s.{q(c)}" for c in type1)
        type1_updated = con.execute(f"""
            UPDATE {dim} AS d SET {sets}
            FROM stg s WHERE d.{q(bk)} = s.{q(bk)} AND d.is_current AND ({diff})""").fetchone()[0]

    # ---- 4. insert new versions: new products + just-closed + re-appeared ---
    seq = f"{q(cfg['warehouse']['scd2']['schema'])}.{q(cfg['warehouse']['scd2']['table'] + '_sk_seq')}"
    inserted = con.execute(f"""
        INSERT INTO {dim} BY NAME
        SELECT nextval('{seq.replace('"', '')}') AS {q(s["surrogate_key"])},
               * EXCLUDE ({', '.join(LINEAGE_DROP)}),
               ?::TIMESTAMPTZ AS valid_from, {OPEN_END} AS valid_to,
               TRUE AS is_current, NULL AS end_reason
        FROM stg
        WHERE {q(bk)} NOT IN (SELECT {q(bk)} FROM {dim} WHERE is_current)""",
        [snap_ts]).fetchone()[0]

    # ---- 5. reconcile -------------------------------------------------------
    n_current, multi = con.execute(f"""
        SELECT (SELECT count(*) FROM {dim} WHERE is_current),
               (SELECT count(*) FROM (SELECT {q(bk)} FROM {dim} WHERE is_current
                                      GROUP BY 1 HAVING count(*) > 1))""").fetchone()
    if n_current != n_stg or multi:
        raise SCDError(f"SCD2 reconcile failed: current={n_current} snapshot={n_stg} "
                       f"products_with_2_current={multi}")

    con.execute(f"INSERT INTO {loads} VALUES (?, ?, ?, ?, ?, ?, ?, ?, now())",
                [batch_id, run_date, snap_ts, tracked_json, inserted, closed_changed,
                 closed_deleted, type1_updated])
    stats = {"inserted": inserted, "closed_changed": closed_changed,
             "closed_deleted": closed_deleted, "type1_updated": type1_updated,
             "snapshot_ts": str(snap_ts)}
    log.info("SCD2 %s: +%d versions, %d changed, %d deleted, %d type-1 updates",
             batch_id, inserted, closed_changed, closed_deleted, type1_updated)
    con.execute("DROP TABLE IF EXISTS stg")
    con.execute("DROP TABLE IF EXISTS stg_snap")
    return stats


# --------------------------------------------------------------------------- #
# Backfill: replay every silver snapshot, oldest first
# --------------------------------------------------------------------------- #
def backfill(cfg: dict) -> int:
    import duckdb
    from silver import file_md5
    from warehouse import parquet_src

    s = cfg["warehouse"]["scd2"]
    s3 = LocalS3(HERE / cfg["s3_root"], cfg["bucket"])
    con = duckdb.connect(str((HERE / cfg["warehouse"]["path"]).resolve()))
    current_fq = f"{q(cfg['warehouse']['schema'])}.{q(s['source_table'])}"
    try:
        if not cols_of(con, cfg["warehouse"]["schema"], s["source_table"]):
            log.error("Run warehouse.py first: %s must exist to define the column shape", current_fq)
            return 4
        if cols_of(con, s["schema"], s["table"]) and \
                con.execute(f"SELECT count(*) FROM {q(s['schema'])}.{q(s['table'])}").fetchone()[0]:
            log.error("%s.%s is not empty - backfill only builds history from scratch. "
                      "A developer must drop/rename it deliberately first.", s["schema"], s["table"])
            return 4

        mans = sorted(s3.path(f"silver/{cfg['source_name']}").glob("run_date=*/batch_id=*/_manifest.json"),
                      key=lambda p: (p.parent.parent.name, p.parent.name))
        events: list[str] = []
        for mp in mans:
            m = json.loads(mp.read_text(encoding="utf-8"))
            info = m["tables"][s["source_table"]]
            p = s3.path(info["file"])
            if file_md5(p)[1] != info["md5"]:
                log.error("checksum mismatch %s - stopping backfill", info["file"])
                return 1
            con.execute("BEGIN TRANSACTION")
            try:
                apply_scd2(con, cfg, parquet_src(p), m["batch_id"], m["run_date"], current_fq, events)
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
        for e in events:
            log.warning(e)
        tot, cur = con.execute(f"SELECT count(*), count(*) FILTER (is_current) "
                               f"FROM {q(s['schema'])}.{q(s['table'])}").fetchone()
        log.info("Backfill done from %d snapshots: %d versions, %d current", len(mans), tot, cur)
        return 0
    finally:
        con.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="SCD2 dimension tools")
    config_loader.add_args(ap)
    ap.add_argument("--backfill", action="store_true", help="build history from all silver snapshots")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s",
                        datefmt="%H:%M:%S")
    cfg = config_loader.from_args(args)
    if not cfg["warehouse"].get("scd2"):
        log.error("scd2 is not enabled for source %s", cfg["source_name"])
        return 4
    if args.backfill:
        return backfill(cfg)
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
