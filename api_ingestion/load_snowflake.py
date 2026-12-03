"""
Bronze -> Snowflake loader.   local lake (raw JSON pages)  ->  @RAW.LAKE_STAGE  ->  RAW.API_PAGES

Only batches whose manifest says COMPLETE (and that have _SUCCESS) are loaded.

Per batch:
  1. skip if RAW.LOAD_LOG already has SUCCESS for (source, batch_id)   [unless --reload]
  2. verify every page's md5 against the manifest (a changed file never reaches Snowflake)
  3. PUT the pages to  @RAW.LAKE_STAGE/<source>/<run_date>/<batch_id>/
  4. one transaction:  DELETE old rows of this batch -> COPY INTO -> set FILE_MD5
                       -> reconcile pages + records with the manifest -> LOAD_LOG SUCCESS
     any mismatch = ROLLBACK + LOAD_LOG FAILED + alert.  Re-running is always safe.

Usage:
  python load_snowflake.py --env dev --source products
  python load_snowflake.py --env dev --all-sources
  python load_snowflake.py --env dev --source products --batch B125535 --reload

Exit codes: 0 ok (or nothing new), 1 at least one batch failed, 6 config error.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import config_loader
from ingest import AlertCollector, LocalS3

PAGE_GLOB = "page_*.json"


class LoadError(Exception):
    pass


# ---- connection --------------------------------------------------------------
def connect(sf: dict):
    import snowflake.connector
    return snowflake.connector.connect(
        account=sf["account"], user=sf["user"],
        authenticator="SNOWFLAKE_JWT", private_key_file=sf["private_key_file"],
        role=sf["role"], warehouse=sf["warehouse"],
        database=sf["database"], schema=sf["raw_schema"],
        session_parameters={"QUERY_TAG": "de_pipeline:load_snowflake"},
        autocommit=True,
    )


def q(cur, sql: str, params=None) -> list:
    cur.execute(sql, params)
    try:
        return cur.fetchall()
    except Exception:
        return []


# ---- lake side ---------------------------------------------------------------
def complete_batches(root: Path, source: str) -> list[tuple[str, str, Path, dict]]:
    """(run_date, batch_id, folder, manifest) for every COMPLETE batch, oldest first."""
    out = []
    for mf in sorted((root / "raw" / source).glob("*/*/_manifest.json")):
        folder = mf.parent
        m = json.loads(mf.read_text(encoding="utf-8"))
        if m.get("status") == "COMPLETE" and (folder / "_SUCCESS").exists():
            out.append((m["run_date"], m["batch_id"], folder, m))
    return sorted(out, key=lambda t: (t[0], t[1]))


def verify_md5(root: Path, manifest: dict) -> dict[str, str]:
    """file name -> md5; raises if any page is missing or changed."""
    md5s = {}
    for f in manifest["files"]:
        p = root / f["key"]
        if not p.exists():
            raise LoadError(f"missing page file {f['key']}")
        got = hashlib.md5(p.read_bytes()).hexdigest()
        if got != f["md5"]:
            raise LoadError(f"md5 mismatch {f['key']}: manifest {f['md5']} file {got}")
        md5s[Path(f["key"]).name] = got
    return md5s


# ---- one batch ---------------------------------------------------------------
def load_batch(con, cfg: dict, root: Path, run_date: str, batch_id: str, folder: Path,
               manifest: dict) -> dict:
    sf, source, rkey = cfg["snowflake"], cfg["source_name"], cfg["records_key"]
    md5s = verify_md5(root, manifest)
    prefix = f"{source}/{run_date}/{batch_id}/"
    stage = f"@{sf['stage']}/{prefix}"
    cur = con.cursor()

    # PUT is not transactional; it is idempotent with OVERWRITE
    local = folder.as_posix() + "/" + PAGE_GLOB
    q(cur, f"PUT 'file://{local}' '{stage}' AUTO_COMPRESS=TRUE OVERWRITE=TRUE PARALLEL=4")

    try:
        q(cur, "BEGIN")
        q(cur, "DELETE FROM API_PAGES WHERE SOURCE = %s AND BATCH_ID = %s", (source, batch_id))
        # FORCE: rows were just deleted, so COPY's 64-day "already loaded" memory must not skip files
        q(cur, f"""
            COPY INTO API_PAGES (SOURCE, BATCH_ID, RUN_DATE, PAGE, FETCHED_AT, FILE_NAME, PAYLOAD)
            FROM (
              SELECT $1:_meta.source::STRING, $1:_meta.batch_id::STRING, TO_DATE('{run_date}'),
                     $1:_meta.page::NUMBER, $1:_meta.fetched_at::TIMESTAMP_TZ,
                     REGEXP_SUBSTR(METADATA$FILENAME, '[^/]+$'), $1
              FROM '{stage}'
            )
            PATTERN = '.*page_[0-9]+[.]json([.]gz)?'
            FORCE = TRUE
            ON_ERROR = ABORT_STATEMENT""")
        # FILE_NAME was stored with the .gz suffix PUT adds; keep the lake name instead
        q(cur, """UPDATE API_PAGES SET FILE_NAME = REGEXP_REPLACE(FILE_NAME, '[.]gz$', '')
                  WHERE SOURCE = %s AND BATCH_ID = %s""", (source, batch_id))
        values = ", ".join(["(%s, %s)"] * len(md5s))
        q(cur, f"""UPDATE API_PAGES t SET FILE_MD5 = v.md5
                   FROM (SELECT column1 AS fname, column2 AS md5 FROM VALUES {values}) v
                   WHERE t.SOURCE = %s AND t.BATCH_ID = %s AND t.FILE_NAME = v.fname""",
          [x for kv in md5s.items() for x in kv] + [source, batch_id])

        (pages, records, wrong_meta, no_md5), = q(cur, f"""
            SELECT COUNT(*),
                   COALESCE(SUM(ARRAY_SIZE(PAYLOAD:data:"{rkey}")), 0),
                   COUNT_IF(SOURCE <> %s OR BATCH_ID <> %s),
                   COUNT_IF(FILE_MD5 IS NULL)
            FROM API_PAGES WHERE SOURCE = %s AND BATCH_ID = %s""",
            (source, batch_id, source, batch_id))
        problems = []
        if pages != manifest["page_count"]:
            problems.append(f"pages {pages} != manifest {manifest['page_count']}")
        if records != manifest["record_count"]:
            problems.append(f"records {records} != manifest {manifest['record_count']}")
        if wrong_meta:
            problems.append(f"{wrong_meta} page(s) have _meta for another source/batch")
        if no_md5:
            problems.append(f"{no_md5} page(s) did not match a manifest file name")
        if problems:
            raise LoadError("; ".join(problems))

        q(cur, """INSERT INTO LOAD_LOG (SOURCE, BATCH_ID, RUN_DATE, FILES, RECORDS_EXPECTED,
                                        RECORDS_LOADED, STATUS, MESSAGE)
                  VALUES (%s, %s, %s, %s, %s, %s, 'SUCCESS', NULL)""",
          (source, batch_id, run_date, pages, manifest["record_count"], records))
        q(cur, "COMMIT")
        return {"pages": int(pages), "records": int(records)}
    except Exception:
        q(cur, "ROLLBACK")
        raise


def log_failure(con, source, batch_id, run_date, manifest, msg):
    try:
        con.cursor().execute(
            """INSERT INTO LOAD_LOG (SOURCE, BATCH_ID, RUN_DATE, FILES, RECORDS_EXPECTED,
                                     RECORDS_LOADED, STATUS, MESSAGE)
               VALUES (%s, %s, %s, %s, %s, 0, 'FAILED', %s)""",
            (source, batch_id, run_date, manifest.get("page_count"),
             manifest.get("record_count"), msg[:4000]))
    except Exception as e:                                   # never hide the original error
        print(f"   (could not write LOAD_LOG: {e})")


# ---- run ---------------------------------------------------------------------
def run_load(cfg: dict, batch: str | None = None, reload: bool = False, con=None) -> int:
    if not cfg.get("snowflake"):
        raise config_loader.ConfigError(cfg.get("snowflake_error")
                                        or f"env '{cfg['env']}' has no 'snowflake' section")
    source = cfg["source_name"]
    s3 = LocalS3(Path(cfg["s3_root"]), cfg["bucket"])
    root = Path(cfg["s3_root"]) / cfg["bucket"]
    alerts = AlertCollector(s3, source, cfg.get("alert_webhook_env"), prefix="SNOWFLAKE")

    batches = complete_batches(root, source)
    if batch:
        batches = [b for b in batches if b[1] == batch]
        if not batches:
            print(f"[{source}] batch {batch} not found or not COMPLETE")
            return 1

    own = con is None
    con = con or connect(cfg["snowflake"])
    try:
        done = {r[0] for r in q(con.cursor(),
                "SELECT DISTINCT BATCH_ID FROM LOAD_LOG WHERE SOURCE = %s AND STATUS = 'SUCCESS'",
                (source,))}
        todo = [b for b in batches if reload or b[1] not in done]
        print(f"[{source}] complete batches in lake: {len(batches)} | already in Snowflake: "
              f"{len([b for b in batches if b[1] in done])} | to load: {len(todo)}")
        failed = 0
        for run_date, batch_id, folder, m in todo:
            try:
                r = load_batch(con, cfg, root, run_date, batch_id, folder, m)
                print(f"   OK   {run_date} {batch_id}: {r['pages']} pages, {r['records']} records")
            except Exception as e:
                failed += 1
                msg = f"{type(e).__name__}: {e}"
                print(f"   FAIL {run_date} {batch_id}: {msg}")
                log_failure(con, source, batch_id, run_date, m, msg)
                alerts.add("snowflake_load", f"batch {batch_id} ({run_date}): {msg}")
        if failed:
            last = todo[-1]
            alerts.flush(last[1], last[0], "FAILED",
                         f"{failed}/{len(todo)} batch(es) failed to load into Snowflake")
        return 1 if failed else 0
    finally:
        if own:
            con.close()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    config_loader.add_args(ap)
    ap.add_argument("--all-sources", action="store_true", help="every enabled source")
    ap.add_argument("--batch", help="only this batch id")
    ap.add_argument("--reload", action="store_true", help="load again even if LOAD_LOG says SUCCESS")
    args = ap.parse_args()
    try:
        sources = config_loader.list_sources() if args.all_sources else [args.source]
        cfgs = [config_loader.load(args.env, s) for s in sources]
        if not cfgs[0].get("snowflake"):
            raise config_loader.ConfigError(cfgs[0].get("snowflake_error") or "no 'snowflake' section")
    except config_loader.ConfigError as e:
        print(f"CONFIG ERROR: {e}")
        return 6
    con = connect(cfgs[0]["snowflake"])
    try:
        rc = 0
        for cfg in cfgs:
            rc = max(rc, run_load(cfg, args.batch, args.reload, con=con))
        return rc
    finally:
        con.close()


if __name__ == "__main__":
    sys.exit(main())
