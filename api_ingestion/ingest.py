"""
API -> local "S3" ingestion.

Features
  * Local folder treated as an S3 bucket (atomic "put" = write tmp + rename)
  * Batch id  = B<hhmmss> of the run start, e.g. B143012
  * Every API page stored as raw JSON:
        <s3_root>/<bucket>/raw/<source>/<YYYY-MM-DD>/<batch_id>/page_00001.json
  * Checkpoint after every page -> a rerun resumes the same batch
        <s3_root>/<bucket>/checkpoints/<source>/checkpoint.json
  * Manifest written ONLY when every page succeeded (plus a _SUCCESS marker)
        <batch folder>/_manifest.json
  * Retry with exponential backoff + jitter on network errors / 408 / 429 / 5xx
  * Pages still failing at the end of the main pass get a cooldown + retry pass
  * A batch gets at most `max_runs_per_batch` runs. After that its failed pages
    go to deadletter/, the batch is marked FAILED and the next run starts a new batch.
  * Alerts are collected during the run and sent ONCE at the end, only for pages
    still failing: one failure -> one alert, many -> one consolidated alert.
    Levels: PARTIAL (will retry next run), DEAD-LETTERED (gave up), CRASHED, FAILED.

Checkpoint status: IN_PROGRESS / PARTIAL / CRASHED  -> resumed by the next run
                   COMPLETE / FAILED                -> terminal, next run = new batch

Exit codes: 0 complete, 1 partial/validation failed, 2 crashed, 3 dead-lettered,
            4 nothing to replay

Replay: `--replay B130351` re-fetches only the dead-lettered pages into the
        batch's existing folder, rebuilds the manifest from disk and moves the
        dead-letter entry to deadletter/.../resolved/.

Usage
  python ingest.py                     # new batch, or resume an unfinished one
  python ingest.py --fresh             # ignore unfinished checkpoint, start a new batch
  python ingest.py --fail-pages 3,5    # testing: force pages 3 and 5 to fail
  python ingest.py --replay B130351    # fix a dead-lettered batch
  python ingest.py --fail-pages 3 --recover-on-retry --cooldown 2
                                       # testing: page 3 fails, then recovers on retry pass
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import config_loader  # noqa: E402

HERE = Path(__file__).resolve().parent
log = logging.getLogger("ingest")


# --------------------------------------------------------------------------- #
# Local S3
# --------------------------------------------------------------------------- #
class LocalS3:
    """Tiny S3-like wrapper over a local folder: bucket + key -> file."""

    def __init__(self, root: Path, bucket: str):
        self.base = (root / bucket).resolve()
        self.base.mkdir(parents=True, exist_ok=True)

    def path(self, key: str) -> Path:
        return self.base / key

    def put_json(self, key: str, obj) -> dict:
        """Atomic write: readers never see a half-written object."""
        target = self.path(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        body = json.dumps(obj, indent=2, ensure_ascii=False).encode("utf-8")
        tmp = target.with_suffix(target.suffix + ".tmp")
        tmp.write_bytes(body)
        os.replace(tmp, target)
        return {"key": key, "size_bytes": len(body), "md5": hashlib.md5(body).hexdigest()}

    def put_text(self, key: str, text: str) -> None:
        target = self.path(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def get_json(self, key: str):
        p = self.path(key)
        return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None

    def exists(self, key: str) -> bool:
        return self.path(key).exists()


# --------------------------------------------------------------------------- #
# Alerts: collect, then send once
# --------------------------------------------------------------------------- #
class AlertCollector:
    def __init__(self, s3: LocalS3, source: str, webhook_env: str | None, prefix: str = "INGEST"):
        self.s3 = s3
        self.source = source
        self.prefix = prefix
        self.webhook_url = os.environ.get(webhook_env or "", "").strip()
        self.failures: list[dict] = []

    def add(self, stage: str, error: str, page: int | None = None, attempts: int | None = None):
        self.failures.append({
            "stage": stage, "page": page, "attempts": attempts, "error": error,
            "at": now_iso(),
        })

    def flush(self, batch_id: str, run_date: str, level: str = "FAILED", note: str = "") -> None:
        if not self.failures:
            return
        n = len(self.failures)
        if n == 1:
            f = self.failures[0]
            where = f" page={f['page']}" if f["page"] is not None else ""
            title = f"[{self.prefix} {level}] {self.source} {batch_id}: {f['stage']}{where} - {f['error']}"
        else:
            title = f"[{self.prefix} {level}] {self.source} {batch_id}: {n} failures (consolidated)"

        lines = [title, note, ""] if note else [title, ""]
        for f in self.failures:
            parts = [f"stage={f['stage']}"]
            if f["page"] is not None:
                parts.append(f"page={f['page']}")
            if f["attempts"] is not None:
                parts.append(f"attempts={f['attempts']}")
            lines.append(f"  - {' '.join(parts)} error={f['error']}")
        text = "\n".join(lines)

        # 1) console
        log.error("ALERT\n%s", text)
        # 2) alert object in the bucket (one file per batch)
        key = f"alerts/{self.source}/{run_date}/{batch_id}_{datetime.now():%H%M%S}_{level.lower()}.json"
        self.s3.put_json(key, {
            "source": self.source, "batch_id": batch_id, "level": level, "failure_count": n,
            "title": title, "note": note, "failures": self.failures, "created_at": now_iso(),
        })
        log.info("Alert written to %s", self.s3.path(key))
        # 3) optional webhook (Slack / Teams incoming webhook) - one POST total
        if self.webhook_url:
            try:
                req = urllib.request.Request(
                    self.webhook_url,
                    data=json.dumps({"text": text}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                urllib.request.urlopen(req, timeout=10).read()
                log.info("Alert sent to webhook")
            except Exception as e:  # never let alerting crash the job
                log.error("Webhook alert failed: %s", e)


# --------------------------------------------------------------------------- #
# HTTP with retry
# --------------------------------------------------------------------------- #
class RetryableError(Exception):
    pass


class FatalHTTPError(Exception):
    pass


def http_get_json(url: str, timeout: int, retry_on_status: set[int], headers: dict | None = None):
    req = urllib.request.Request(url, headers={"Accept": "application/json",
                                               "User-Agent": "local-ingest/1.0", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        if e.code in retry_on_status:
            raise RetryableError(f"HTTP {e.code}") from e
        raise FatalHTTPError(f"HTTP {e.code}") from e
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        raise RetryableError(f"network: {e}") from e
    except json.JSONDecodeError as e:
        raise RetryableError(f"bad JSON: {e}") from e


def fetch_with_retry(url: str, cfg: dict, page: int, forced_fail: set[int]):
    """Returns (payload, attempts). Raises after the last attempt."""
    r = cfg["retry"]
    max_attempts = r["max_attempts"]
    retry_on = set(r["retry_on_status"])
    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            if page in forced_fail:
                raise RetryableError("simulated failure (--fail-pages)")
            return http_get_json(url, cfg["timeout_sec"], retry_on, cfg.get("headers")), attempt
        except FatalHTTPError as e:
            e.attempts = attempt
            raise
        except RetryableError as e:
            last_err = e
            if attempt == max_attempts:
                break
            delay = min(r["max_delay_sec"], r["base_delay_sec"] * 2 ** (attempt - 1))
            delay += random.uniform(0, delay * 0.25)  # jitter
            log.warning("page %d attempt %d/%d failed (%s) - retrying in %.1fs",
                        page, attempt, max_attempts, e, delay)
            time.sleep(delay)
    last_err.attempts = max_attempts
    raise last_err


# --------------------------------------------------------------------------- #
# Pipeline
# --------------------------------------------------------------------------- #
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def page_url(cfg: dict, page: int) -> str:
    if cfg.get("pagination_type", "offset") == "page":
        params = {cfg["limit_param"]: cfg["page_size"],
                  cfg["page_param"]: cfg.get("page_start", 1) + page - 1}
    else:
        params = {cfg["limit_param"]: cfg["page_size"],
                  cfg["offset_param"]: (page - 1) * cfg["page_size"]}
    sep = "&" if "?" in cfg["base_url"] else "?"
    return f"{cfg['base_url']}{sep}{urllib.parse.urlencode(params)}"


def store_page(s3: LocalS3, raw_prefix: str, source: str, batch_id: str, page: int,
               url: str, payload: dict, attempts: int, records: list) -> dict:
    info = s3.put_json(f"{raw_prefix}/page_{page:05d}.json", {
        "_meta": {"source": source, "batch_id": batch_id, "page": page,
                  "url": url, "fetched_at": now_iso(), "attempts": attempts,
                  "record_count": len(records)},
        "data": payload,
    })
    info["record_count"] = len(records)
    return info


# --------------------------------------------------------------------------- #
# Replay a dead-lettered batch
# --------------------------------------------------------------------------- #
def replay(cfg: dict, batch_id: str, forced_fail: set[int]) -> int:
    """Re-fetch only the failed pages of a dead-lettered batch into its existing
    raw folder. If they all succeed, rebuild the manifest from the files on disk
    and mark the dead-letter entry resolved. Does not touch the main checkpoint."""
    source = cfg["source_name"]
    s3 = LocalS3((HERE / cfg["s3_root"]), cfg["bucket"])
    alerts = AlertCollector(s3, source, cfg.get("alert_webhook_env"))

    matches = sorted(s3.path(f"deadletter/{source}").glob(f"*/{batch_id}_failed_pages.json"))
    if not matches:
        log.error("No open dead-letter entry for batch %s (already resolved, or wrong id?)", batch_id)
        return 4
    dl_key = matches[-1].relative_to(s3.base).as_posix()
    dl = s3.get_json(dl_key)
    raw_prefix, run_date = dl["raw_prefix"], dl_key.split("/")[2]
    if s3.exists(f"{raw_prefix}/_manifest.json"):
        log.error("Batch %s already has a manifest; nothing to replay", batch_id)
        return 4

    dl["replay_attempts"] = dl.get("replay_attempts", 0) + 1
    log.info("Replaying batch %s (replay #%d): pages %s",
             batch_id, dl["replay_attempts"], sorted(dl["failed_pages"], key=int))

    for p in sorted(list(dl["failed_pages"]), key=int):
        url = dl["failed_pages"][p]["url"]
        try:
            payload, attempts = fetch_with_retry(url, cfg, int(p), forced_fail)
        except (RetryableError, FatalHTTPError) as e:
            attempts = getattr(e, "attempts", None)
            log.error("page %s still failing after %s attempts: %s", p, attempts, e)
            dl["failed_pages"][p].update(error=str(e), attempts=attempts, last_failed_at=now_iso())
            alerts.add("replay", str(e), page=int(p), attempts=attempts)
            continue
        records = payload.get(cfg["records_key"], [])
        store_page(s3, raw_prefix, source, batch_id, int(p), url, payload, attempts, records)
        del dl["failed_pages"][p]
        log.info("page %s replayed (%d records)", p, len(records))

    if dl["failed_pages"]:
        s3.put_json(dl_key, dl)
        alerts.flush(batch_id, run_date, "REPLAY-FAILED",
                     f"Replay #{dl['replay_attempts']} did not fix all pages; still dead-lettered.")
        return 3

    # rebuild the manifest from what is actually on disk
    files, total_records, expected = [], 0, None
    for f in sorted(s3.path(raw_prefix).glob("page_*.json")):
        key = f.relative_to(s3.base).as_posix()
        body = f.read_bytes()
        obj = json.loads(body)
        n = obj["_meta"]["record_count"]
        if expected is None and cfg.get("total_key") in obj["data"]:
            expected = int(obj["data"][cfg["total_key"]])
        files.append({"key": key, "size_bytes": len(body),
                      "md5": hashlib.md5(body).hexdigest(), "record_count": n})
        total_records += n

    if expected is not None and total_records != expected:
        s3.put_json(dl_key, dl)
        alerts.add("validate", f"record count {total_records} != expected {expected}")
        alerts.flush(batch_id, run_date, "REPLAY-FAILED",
                     "All pages present but record count mismatch (source likely changed). "
                     "Consider discarding this batch.")
        return 1

    s3.put_json(f"{raw_prefix}/_manifest.json", {
        "source": source, "batch_id": batch_id, "run_date": run_date,
        "status": "COMPLETE", "completed_at": now_iso(),
        "replayed": True, "replay_attempts": dl["replay_attempts"],
        "page_count": len(files), "record_count": total_records,
        "expected_record_count": expected, "files": files,
    })
    s3.put_text(f"{raw_prefix}/_SUCCESS", "")

    # move the dead-letter entry out of the open queue
    dl.update(resolved_at=now_iso())
    resolved_key = f"deadletter/{source}/{run_date}/resolved/{batch_id}_failed_pages.json"
    s3.put_json(resolved_key, dl)
    s3.path(dl_key).unlink()
    log.info("Batch %s RECOVERED by replay: %d pages, %d records. Dead-letter moved to %s",
             batch_id, len(files), total_records, resolved_key)
    return 0


def run(cfg: dict, fresh: bool, forced_fail: set[int], recover_on_retry: bool = False) -> int:
    source = cfg["source_name"]
    s3 = LocalS3((HERE / cfg["s3_root"]), cfg["bucket"])
    alerts = AlertCollector(s3, source, cfg.get("alert_webhook_env"))
    ckpt_key = f"checkpoints/{source}/checkpoint.json"

    # ---- start a new batch or resume an unfinished one --------------------
    fh = cfg.get("failure_handling", {})
    max_runs = fh.get("max_runs_per_batch", 3)
    retry_passes = fh.get("end_of_run_retry_passes", 1)
    cooldown = fh.get("end_of_run_cooldown_sec", 60)

    # Resumable states. COMPLETE and FAILED (dead-lettered) are terminal -> new batch.
    ckpt = s3.get_json(ckpt_key)
    if ckpt and ckpt["status"] in ("IN_PROGRESS", "PARTIAL", "CRASHED") and not fresh:
        ckpt["resumed_count"] = ckpt.get("resumed_count", 0) + 1
        log.info("Resuming unfinished batch %s (run %d/%d, status=%s, next_page=%s, failed=%s)",
                 ckpt["batch_id"], ckpt["resumed_count"] + 1, max_runs, ckpt["status"],
                 ckpt["next_page"], list(ckpt["failed_pages"]))
    else:
        if ckpt and ckpt["status"] == "FAILED":
            log.warning("Previous batch %s was dead-lettered; starting a new batch", ckpt["batch_id"])
        started = datetime.now()
        ckpt = {
            "source": source,
            "batch_id": started.strftime("B%H%M%S"),
            "run_date": started.strftime("%Y-%m-%d"),
            "status": "IN_PROGRESS",
            "started_at": now_iso(),
            "next_page": 1,
            "total_pages": None,
            "total_records_expected": None,
            "completed_pages": {},   # "page" -> file info
            "failed_pages": {},      # "page" -> last error
            "resumed_count": 0,
        }
        log.info("Starting new batch %s", ckpt["batch_id"])

    batch_id, run_date = ckpt["batch_id"], ckpt["run_date"]
    raw_prefix = f"raw/{source}/{run_date}/{batch_id}"
    outcome = {"level": "FAILED", "note": ""}  # used by the single end-of-run alert

    def save_ckpt():
        ckpt["updated_at"] = now_iso()
        s3.put_json(ckpt_key, ckpt)

    def ingest_page(page: int) -> int | None:
        """Fetch + store one page. Returns record count, or None on failure."""
        url = page_url(cfg, page)
        try:
            payload, attempts = fetch_with_retry(url, cfg, page, forced_fail)
        except (RetryableError, FatalHTTPError) as e:
            attempts = getattr(e, "attempts", None)
            log.error("page %d FAILED after %s attempts: %s", page, attempts, e)
            # no alert here: we alert once at the end, only for pages still failing
            ckpt["failed_pages"][str(page)] = {"error": str(e), "attempts": attempts,
                                               "url": url, "last_failed_at": now_iso()}
            return None

        records = payload.get(cfg["records_key"], [])
        if ckpt["total_records_expected"] is None and cfg.get("total_key") in payload:
            total = int(payload[cfg["total_key"]])
            ckpt["total_records_expected"] = total
            ckpt["total_pages"] = max(1, -(-total // cfg["page_size"]))  # ceil

        info = store_page(s3, raw_prefix, source, batch_id, page, url, payload, attempts, records)
        ckpt["completed_pages"][str(page)] = info
        ckpt["failed_pages"].pop(str(page), None)
        log.info("page %d stored (%d records, attempt %d)", page, len(records), attempts)
        return len(records)

    try:
        # ---- 1. retry pages that failed in a previous run -------------------
        for p in sorted(int(x) for x in list(ckpt["failed_pages"])):
            ingest_page(p)
            save_ckpt()

        # ---- 2. continue paging from the checkpoint -------------------------
        page = ckpt["next_page"]
        while page <= cfg["max_pages"]:
            if ckpt["total_pages"] is not None and page > ckpt["total_pages"]:
                break
            n = ingest_page(page)
            ckpt["next_page"] = page + 1
            save_ckpt()
            if n is not None and n < cfg["page_size"]:
                break  # short page = last page
            if n is None and ckpt["total_pages"] is None:
                # can't know how many pages exist without one success; stop here
                break
            page += 1

        # ---- 3. in-run retry passes after a cooldown -----------------------
        if recover_on_retry:
            forced_fail.clear()  # testing: simulate a transient outage
        for n_pass in range(1, retry_passes + 1):
            if not ckpt["failed_pages"]:
                break
            log.warning("Retry pass %d/%d: %d failed page(s), cooling down %ss",
                        n_pass, retry_passes, len(ckpt["failed_pages"]), cooldown)
            time.sleep(cooldown)
            for p in sorted(int(x) for x in list(ckpt["failed_pages"])):
                ingest_page(p)
                save_ckpt()

        # ---- 4. still failing: PARTIAL (retry next run) or dead-letter -----
        if ckpt["failed_pages"]:
            for p, f in sorted(ckpt["failed_pages"].items(), key=lambda kv: int(kv[0])):
                alerts.add("fetch", f["error"], page=int(p), attempts=f["attempts"])
            run_no = ckpt["resumed_count"] + 1

            if run_no >= max_runs:
                dl_key = f"deadletter/{source}/{run_date}/{batch_id}_failed_pages.json"
                s3.put_json(dl_key, {
                    "source": source, "batch_id": batch_id, "runs": run_no,
                    "raw_prefix": raw_prefix, "dead_lettered_at": now_iso(),
                    "failed_pages": ckpt["failed_pages"],
                    "completed_page_count": len(ckpt["completed_pages"]),
                })
                ckpt["status"] = "FAILED"
                ckpt["dead_letter_key"] = dl_key
                save_ckpt()
                outcome.update(level="DEAD-LETTERED", note=(
                    f"Gave up after {run_no} runs. Batch has NO manifest and will not be retried. "
                    f"Failed pages saved to {dl_key}. Next run starts a new batch. Manual action needed."))
                log.error("Batch %s FAILED after %d runs - dead-lettered to %s",
                          batch_id, run_no, s3.path(dl_key))
                return 3

            ckpt["status"] = "PARTIAL"
            save_ckpt()
            outcome.update(level="PARTIAL", note=(
                f"Run {run_no}/{max_runs}. Failed pages will be retried automatically on the next run."))
            log.error("Batch %s PARTIAL - %d page(s) failed (run %d/%d). Re-run to retry them.",
                      batch_id, len(ckpt["failed_pages"]), run_no, max_runs)
            return 1

        # ---- 5. finalize: manifest only if fully complete ------------------

        pages = [ckpt["completed_pages"][k] for k in sorted(ckpt["completed_pages"], key=int)]
        total_records = sum(p["record_count"] for p in pages)
        expected = ckpt["total_records_expected"]
        if expected is not None and total_records != expected:
            # every page succeeded but totals disagree (source changed mid-batch?);
            # retrying won't help, so make it terminal instead of looping forever
            alerts.add("validate", f"record count {total_records} != expected {expected}")
            ckpt["status"] = "FAILED"
            save_ckpt()
            outcome.update(level="FAILED", note="All pages fetched but record count mismatch. "
                                                "No manifest written; consider a --fresh run.")
            return 1

        manifest = {
            "source": source,
            "batch_id": batch_id,
            "run_date": run_date,
            "status": "COMPLETE",
            "started_at": ckpt["started_at"],
            "completed_at": now_iso(),
            "resumed_count": ckpt["resumed_count"],
            "page_count": len(pages),
            "record_count": total_records,
            "expected_record_count": expected,
            "files": pages,
        }
        s3.put_json(f"{raw_prefix}/_manifest.json", manifest)
        s3.put_text(f"{raw_prefix}/_SUCCESS", "")
        ckpt["status"] = "COMPLETE"
        save_ckpt()
        log.info("Batch %s COMPLETE: %d pages, %d records -> %s",
                 batch_id, len(pages), total_records, s3.path(raw_prefix))
        return 0

    except Exception as e:  # anything unexpected still produces an alert
        log.exception("Unexpected error")
        alerts.add("pipeline", f"{type(e).__name__}: {e}")
        ckpt["status"] = "CRASHED"  # resumable: next run continues from the checkpoint
        save_ckpt()
        outcome.update(level="CRASHED", note="Unexpected error; next run resumes from the checkpoint.")
        return 2
    finally:
        alerts.flush(batch_id, run_date, outcome["level"], outcome["note"])


def main() -> int:
    ap = argparse.ArgumentParser(description="API -> local S3 ingestion")
    config_loader.add_args(ap)
    ap.add_argument("--fresh", action="store_true", help="start a new batch even if one is unfinished")
    ap.add_argument("--fail-pages", default="", help="testing: comma list of pages to force-fail")
    ap.add_argument("--recover-on-retry", action="store_true",
                    help="testing: --fail-pages only fail in the main pass, then succeed on the retry pass")
    ap.add_argument("--replay", metavar="BATCH_ID",
                    help="re-fetch the failed pages of a dead-lettered batch, e.g. B130351")
    ap.add_argument("--cooldown", type=float, default=None,
                    help="override failure_handling.end_of_run_cooldown_sec")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s",
                        datefmt="%H:%M:%S")
    cfg = config_loader.from_args(args)
    if args.cooldown is not None:
        cfg.setdefault("failure_handling", {})["end_of_run_cooldown_sec"] = args.cooldown
    forced = {int(x) for x in args.fail_pages.split(",") if x.strip()}
    if args.replay:
        return replay(cfg, args.replay, forced)
    return run(cfg, args.fresh, forced, args.recover_on_retry)


if __name__ == "__main__":
    sys.exit(main())
