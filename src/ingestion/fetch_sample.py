"""
Checkpoint 1: fetch a small sample from a Socrata (SODA 2.1) API and save it as JSON.

This is a temporary learning script. In Stage 2 it will be split into
api_client.py / extractor.py / pagination.py, and its settings will move
into config/*.yaml. It uses only the Python standard library, so it needs
no `pip install`.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("fetch_sample")

MAX_SAMPLE_LIMIT = 1000  # this script is for samples only, never full loads


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Fetch a small sample from a Socrata API endpoint.")
    p.add_argument("--base-url", required=True,
                   help="Socrata resource endpoint, e.g. https://data.cityofnewyork.us/resource/erm2-nwe9.json")
    p.add_argument("--limit", type=int, default=10,
                   help=f"Number of records to fetch (1-{MAX_SAMPLE_LIMIT}).")
    p.add_argument("--order", default=":updated_at DESC, :id",
                   help="SoQL $order clause. Must be deterministic (end with a unique field).")
    p.add_argument("--primary-key", default="unique_key",
                   help="Field that uniquely identifies a record.")
    p.add_argument("--output-dir", default="output",
                   help="Folder to write the JSON files into.")
    p.add_argument("--timeout", type=float, default=60,
                   help="HTTP timeout in seconds.")
    return p.parse_args()


def setup_logging() -> None:
    logging.Formatter.converter = time.gmtime  # log timestamps in UTC
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)sZ %(levelname)-7s %(name)s - %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def build_url(base_url: str, limit: int, order: str) -> str:
    params = {
        "$select": ":*, *",   # include hidden system fields (:id, :created_at, :updated_at)
        "$order": order,      # stable order so results are repeatable
        "$limit": str(limit),
    }
    # quote_via=quote encodes spaces as %20 (safer than '+')
    return f"{base_url}?{urllib.parse.urlencode(params, quote_via=urllib.parse.quote)}"


def build_headers() -> dict[str, str]:
    headers = {
        "Accept": "application/json",
        "User-Agent": "api-medallion-pipeline/0.1 (learning project)",
    }
    token = os.environ.get("SOCRATA_APP_TOKEN", "").strip()
    if token:
        headers["X-App-Token"] = token  # sent as a header so it never appears in URLs or logs
        log.info("Using app token from SOCRATA_APP_TOKEN (value hidden)")
    else:
        log.info("No app token set: anonymous request (lower, IP-based throttling)")
    return headers


def profile_records(records: list[dict], primary_key: str) -> dict:
    """Simple data checks we log and save alongside the data."""
    keys = [r.get(primary_key) for r in records]
    present = [k for k in keys if k not in (None, "")]
    fields_seen = sorted({field for r in records for field in r})
    updated = sorted(r[":updated_at"] for r in records if ":updated_at" in r)
    created = sorted(r["created_date"] for r in records if "created_date" in r)
    return {
        "record_count": len(records),
        "missing_primary_key": len(keys) - len(present),
        "duplicate_primary_key": len(present) - len(set(present)),
        "fields_seen_count": len(fields_seen),
        "fields_seen": fields_seen,
        "min_updated_at": updated[0] if updated else None,
        "max_updated_at": updated[-1] if updated else None,
        "min_created_date": created[0] if created else None,
        "max_created_date": created[-1] if created else None,
    }


def write_step_summary(meta: dict) -> None:
    """Show a small table on the GitHub Actions run page (only when running in Actions)."""
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    p = meta["profile"]
    lines = [
        "## API sample fetched",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Run ID | `{meta['run_id']}` |",
        f"| HTTP status | {meta['http_status']} |",
        f"| Duration (s) | {meta['duration_seconds']} |",
        f"| Records | {p['record_count']} |",
        f"| Bytes | {meta['response_bytes']} |",
        f"| Missing primary key | {p['missing_primary_key']} |",
        f"| Duplicate primary key | {p['duplicate_primary_key']} |",
        f"| Distinct fields seen | {p['fields_seen_count']} |",
        f"| `:updated_at` range (UTC) | {p['min_updated_at']} → {p['max_updated_at']} |",
        f"| `created_date` range (floating) | {p['min_created_date']} → {p['max_created_date']} |",
        "",
    ]
    with open(summary_path, "a", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def main() -> int:
    setup_logging()
    args = parse_args()

    if not 1 <= args.limit <= MAX_SAMPLE_LIMIT:
        log.error("--limit must be between 1 and %s, got %s", MAX_SAMPLE_LIMIT, args.limit)
        return 2

    extracted_at = datetime.now(timezone.utc)
    run_id = extracted_at.strftime("%Y%m%dT%H%M%SZ")
    url = build_url(args.base_url, args.limit, args.order)
    headers = build_headers()

    log.info("Run %s: requesting %s record(s)", run_id, args.limit)
    log.info("GET %s", url)

    started = time.monotonic()
    try:
        req = urllib.request.Request(url, headers=headers, method="GET")
        with urllib.request.urlopen(req, timeout=args.timeout) as resp:
            status = resp.status
            body = resp.read()
            request_id = resp.headers.get("X-Socrata-RequestId")
    except urllib.error.HTTPError as e:
        detail = e.read(1000).decode("utf-8", errors="replace")
        log.error("API returned HTTP %s: %s", e.code, detail)
        if e.code == 429:
            log.error("429 = throttled. Wait and retry, or add an app token.")
        return 1
    except urllib.error.URLError as e:
        log.error("Could not reach the API: %s", e.reason)
        return 1
    duration = round(time.monotonic() - started, 3)
    log.info("HTTP %s in %.3fs, %s bytes (request id: %s)", status, duration, len(body), request_id)

    try:
        records = json.loads(body)
    except json.JSONDecodeError as e:
        log.error("Response is not valid JSON: %s", e)
        return 1
    if not isinstance(records, list):
        log.error("Expected a JSON array of records, got %s", type(records).__name__)
        return 1

    profile = profile_records(records, args.primary_key)
    log.info("Records: %s | distinct fields seen: %s", profile["record_count"], profile["fields_seen_count"])
    log.info(":updated_at range (UTC): %s -> %s", profile["min_updated_at"], profile["max_updated_at"])
    log.info("created_date range (floating local time): %s -> %s",
             profile["min_created_date"], profile["max_created_date"])
    log.debug("Fields seen: %s", ", ".join(profile["fields_seen"]))

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    records_path = out_dir / f"records_{run_id}.json"
    meta_path = out_dir / f"run_metadata_{run_id}.json"

    # Save the response body exactly as received (raw-data habit we keep in Bronze).
    records_path.write_bytes(body)

    meta = {
        "run_id": run_id,
        "extracted_at_utc": extracted_at.isoformat(),
        "request_url": url,
        "http_status": status,
        "socrata_request_id": request_id,
        "duration_seconds": duration,
        "response_bytes": len(body),
        "primary_key": args.primary_key,
        "records_file": records_path.name,
        "profile": profile,
        "github": {  # empty when run outside GitHub Actions
            "workflow": os.environ.get("GITHUB_WORKFLOW"),
            "run_id": os.environ.get("GITHUB_RUN_ID"),
            "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
            "event": os.environ.get("GITHUB_EVENT_NAME"),
            "ref": os.environ.get("GITHUB_REF_NAME"),
            "sha": os.environ.get("GITHUB_SHA"),
        },
    }
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    log.info("Wrote %s and %s", records_path, meta_path)
    write_step_summary(meta)

    # Data quality gate: fail loudly instead of passing bad data along.
    problems = []
    if profile["record_count"] == 0:
        problems.append("API returned 0 records")
    if profile["missing_primary_key"]:
        problems.append(f"{profile['missing_primary_key']} record(s) missing '{args.primary_key}'")
    if profile["duplicate_primary_key"]:
        problems.append(f"{profile['duplicate_primary_key']} duplicate '{args.primary_key}' value(s)")
    if records and ":updated_at" not in records[0]:
        problems.append("system field ':updated_at' missing - check the $select parameter")
    if problems:
        for msg in problems:
            log.error("Quality check failed: %s", msg)
        return 1

    log.info("All checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
