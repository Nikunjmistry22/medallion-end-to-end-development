"""
Checkpoint 2: fetch a small sample from any configured Socrata source.

Everything source-specific (URL, primary key, watermark, ordering, token name)
now comes from config/sources/<name>.yaml, and limits come from
config/environments/<env>.yaml. Adding a new Socrata dataset = adding a YAML file.

Run from the repository root:
    python -m medallion.ingestion.fetch_sample --env dev --source nyc_311 --limit 10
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

from medallion.common.config import ConfigError, EnvironmentConfig, SourceConfig, load_run_config

log = logging.getLogger("fetch_sample")

MAX_SAMPLE_LIMIT = 1000  # this script is for samples only, never full loads


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Fetch a small sample from a configured source.")
    p.add_argument("--env", required=True, help="Environment name, e.g. dev")
    p.add_argument("--source", required=True, help="Source name, e.g. nyc_311")
    p.add_argument("--limit", type=int, default=10, help="Number of records to fetch.")
    p.add_argument("--config-dir", type=Path, default=Path("config"), help="Folder holding the YAML config.")
    p.add_argument("--output-dir", type=Path, default=Path("output"), help="Folder to write the JSON files into.")
    p.add_argument("--timeout", type=float, default=60, help="HTTP timeout in seconds.")
    return p.parse_args()


def setup_logging(level: str = "INFO") -> None:
    logging.Formatter.converter = time.gmtime  # log timestamps in UTC
    logging.basicConfig(
        level=level,
        format="%(asctime)sZ %(levelname)-7s %(name)s - %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        force=True,  # allow re-configuring once the environment's log level is known
    )


def sample_order(source: SourceConfig) -> str:
    """Newest first for samples: first order column descending, tie-breakers ascending."""
    first, *rest = source.extraction.order_by
    return ", ".join([f"{first} DESC", *rest])


def build_url(source: SourceConfig, limit: int) -> str:
    params = {
        "$order": sample_order(source),
        "$limit": str(limit),
    }
    if source.include_system_fields:
        params = {"$select": ":*, *", **params}  # include hidden system fields
    query = urllib.parse.urlencode(params, quote_via=urllib.parse.quote)
    return f"{source.base_url}?{query}"


def build_headers(source: SourceConfig) -> dict[str, str]:
    headers = {
        "Accept": "application/json",
        "User-Agent": "medallion-pipeline/0.1 (learning project)",
    }
    token_env = source.auth.app_token_env
    token = os.environ.get(token_env, "").strip() if token_env else ""
    if token:
        headers["X-App-Token"] = token  # header only: never in URLs, logs or files
        log.info("Using app token from %s (value hidden)", token_env)
    else:
        log.info("No app token set: anonymous request (lower, IP-based throttling)")
    return headers


def profile_records(records: list[dict], source: SourceConfig) -> dict:
    """Simple data checks we log and save alongside the data."""
    pk = source.primary_key
    keys = [tuple(r.get(f) for f in pk) for r in records]
    complete = [k for k in keys if all(v not in (None, "") for v in k)]
    wm = source.extraction.watermark_column
    wm_values = sorted(r[wm] for r in records if wm and wm in r)
    fields_seen = sorted({field for r in records for field in r})
    return {
        "record_count": len(records),
        "missing_primary_key": len(keys) - len(complete),
        "duplicate_primary_key": len(complete) - len(set(complete)),
        "fields_seen_count": len(fields_seen),
        "fields_seen": fields_seen,
        "watermark_column": wm,
        "min_watermark": wm_values[0] if wm_values else None,
        "max_watermark": wm_values[-1] if wm_values else None,
    }


def write_step_summary(meta: dict) -> None:
    """Show a small table on the GitHub Actions run page (only when running in Actions)."""
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    p = meta["profile"]
    lines = [
        f"## Sample: `{meta['source']}` ({meta['environment']})",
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
        f"| Watermark `{p['watermark_column']}` range | {p['min_watermark']} → {p['max_watermark']} |",
        "",
    ]
    with open(summary_path, "a", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def quality_problems(records: list[dict], profile: dict, source: SourceConfig) -> list[str]:
    problems = []
    pk = ", ".join(source.primary_key)
    if profile["record_count"] == 0:
        problems.append("API returned 0 records")
    if profile["missing_primary_key"]:
        problems.append(f"{profile['missing_primary_key']} record(s) missing primary key ({pk})")
    if profile["duplicate_primary_key"]:
        problems.append(f"{profile['duplicate_primary_key']} duplicate primary key value(s) ({pk})")
    wm = source.extraction.watermark_column
    if records and wm and wm not in records[0]:
        problems.append(f"watermark column '{wm}' missing from records")
    return problems


def effective_limit(requested: int, env_cfg: EnvironmentConfig) -> int:
    caps = [MAX_SAMPLE_LIMIT]
    if env_cfg.max_records_per_run is not None:
        caps.append(env_cfg.max_records_per_run)
    return min(requested, *caps)


def main() -> int:
    setup_logging()
    args = parse_args()

    try:
        env_cfg, source = load_run_config(args.env, args.source, args.config_dir)
    except ConfigError as e:
        log.error("%s", e)
        return 2
    setup_logging(env_cfg.log_level)

    if args.limit < 1:
        log.error("--limit must be at least 1, got %s", args.limit)
        return 2
    limit = effective_limit(args.limit, env_cfg)
    if limit < args.limit:
        log.warning("Requested %s records, capped to %s by safety limits", args.limit, limit)

    extracted_at = datetime.now(timezone.utc)
    run_id = extracted_at.strftime("%Y%m%dT%H%M%SZ")
    url = build_url(source, limit)
    headers = build_headers(source)

    log.info("Run %s | env=%s | source=%s (%s mode) | limit=%s",
             run_id, env_cfg.environment, source.name, source.extraction.mode, limit)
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
            log.error("429 = throttled. Wait and retry, or check the app token.")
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

    profile = profile_records(records, source)
    log.info("Records: %s | distinct fields seen: %s", profile["record_count"], profile["fields_seen_count"])
    if profile["watermark_column"]:
        log.info("Watermark %s range: %s -> %s",
                 profile["watermark_column"], profile["min_watermark"], profile["max_watermark"])
    log.debug("Fields seen: %s", ", ".join(profile["fields_seen"]))

    out_dir = args.output_dir / source.name
    out_dir.mkdir(parents=True, exist_ok=True)
    records_path = out_dir / f"records_{run_id}.json"
    meta_path = out_dir / f"run_metadata_{run_id}.json"

    records_path.write_bytes(body)  # raw response, exactly as received

    meta = {
        "run_id": run_id,
        "environment": env_cfg.environment,
        "source": source.name,
        "extraction_mode": source.extraction.mode,
        "extracted_at_utc": extracted_at.isoformat(),
        "request_url": url,
        "http_status": status,
        "socrata_request_id": request_id,
        "duration_seconds": duration,
        "response_bytes": len(body),
        "primary_key": source.primary_key,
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

    problems = quality_problems(records, profile, source)
    if problems:
        for msg in problems:
            log.error("Quality check failed: %s", msg)
        return 1

    log.info("All checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
