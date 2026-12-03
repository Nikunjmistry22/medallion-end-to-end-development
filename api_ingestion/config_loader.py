"""
Builds the run config from two template layers:

    config/env/<env>.json          WHERE  (lake + warehouse locations, alert/PII secrets)
    config/sources/<source>.json   WHAT   (API, pagination, schema/mapping file, SCD2)

    final = DEFAULTS  <-  source  <-  env.overrides      (right side wins)

* ${ENV:VAR} anywhere is replaced from environment variables; missing -> clear error.
* Relative paths: lake/warehouse -> project root, schema_file -> api_ingestion/.
* Keys starting with "_" are documentation and are dropped.
* Returns the flat dict every pipeline module already uses.

Every script accepts:  --env dev|prod|...   --source products|recipes|...
(or --config <flat.json> for tests). Default env: $PIPELINE_ENV, else "dev".
"""

from __future__ import annotations

import copy
import json
import os
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT_ROOT = HERE.parent
CONFIG_DIR = HERE / "config"

DEFAULTS = {
    "api": {"headers": {}, "timeout_sec": 20,
            "pagination": {"type": "offset", "page_size": 100, "limit_param": "limit",
                           "offset_param": "skip", "page_param": "page", "page_start": 1,
                           "max_pages": 1000},
            "total_key": None},
    "retry": {"max_attempts": 4, "base_delay_sec": 1, "max_delay_sec": 30,
              "retry_on_status": [408, 429, 500, 502, 503, 504]},
    "failure_handling": {"end_of_run_retry_passes": 1, "end_of_run_cooldown_sec": 60,
                         "max_runs_per_batch": 3},
    "silver": {"max_reject_pct": 5, "max_attempts_per_batch": 3,
               "schema_evolution": {"mode": "auto_add",
                                    "pii_name_patterns": ["email", "phone", "mobile", "name", "address",
                                                          "ssn", "dob", "birth", "passport", "card",
                                                          "iban", "ip", "password", "token"]}},
    "scd2": {"enabled": False},
}

_ENV_RE = re.compile(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")


class ConfigError(Exception):
    pass


def deep_merge(base: dict, over: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def strip_doc(obj):
    if isinstance(obj, dict):
        return {k: strip_doc(v) for k, v in obj.items() if not k.startswith("_")}
    if isinstance(obj, list):
        return [strip_doc(v) for v in obj]
    return obj


def resolve_env(obj, where: str, missing: list[str]):
    if isinstance(obj, dict):
        return {k: resolve_env(v, f"{where}.{k}", missing) for k, v in obj.items()}
    if isinstance(obj, list):
        return [resolve_env(v, f"{where}[{i}]", missing) for i, v in enumerate(obj)]
    if isinstance(obj, str):
        def sub(m):
            val = os.environ.get(m.group(1))
            if val is None:
                missing.append(f"{m.group(1)} (used in {where})")
                return m.group(0)
            return val
        return _ENV_RE.sub(sub, obj)
    return obj


def read_json(path: Path, what: str) -> dict:
    if not path.exists():
        raise ConfigError(f"{what} not found: {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        raise ConfigError(f"{what} is not valid JSON: {path}: {e}")


def abs_path(p: str, base: Path) -> str:
    path = Path(p)
    return str(path if path.is_absolute() else (base / path).resolve())


def list_sources(enabled_only: bool = True) -> list[str]:
    out = []
    for p in sorted((CONFIG_DIR / "sources").glob("*.json")):
        if p.stem.startswith("_"):
            continue
        if enabled_only and not json.loads(p.read_text(encoding="utf-8")).get("enabled", True):
            continue
        out.append(p.stem)
    return out


def load_dotenv(path: Path = PROJECT_ROOT / ".env") -> None:
    """KEY=VALUE lines from the local, git-ignored .env. Real environment variables always win."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


def load(env: str, source: str) -> dict:
    load_dotenv()
    envc = strip_doc(read_json(CONFIG_DIR / "env" / f"{env}.json", f"environment '{env}'"))
    srcc = strip_doc(read_json(CONFIG_DIR / "sources" / f"{source}.json", f"source '{source}'"))

    merged = deep_merge(DEFAULTS, srcc)
    merged = deep_merge(merged, envc.get("overrides", {}))

    # Snowflake settings are resolved separately: ingest/silver must run without Snowflake secrets.
    sf_raw, sf_missing = envc.pop("snowflake", None), []
    snowflake = resolve_env(sf_raw, f"env/{env}.json", sf_missing) if sf_raw else None
    if snowflake and not sf_missing:
        snowflake["private_key_file"] = str(Path(snowflake["private_key_file"]).expanduser())
    snowflake_error = (f"environment '{env}' needs these environment variables for Snowflake:\n  "
                       + "\n  ".join(sf_missing)) if sf_missing else None

    missing: list[str] = []
    envc = resolve_env(envc, f"env/{env}.json", missing)
    merged = resolve_env(merged, f"sources/{source}.json", missing)
    if missing:
        raise ConfigError(f"environment '{env}' / source '{source}' needs these environment variables:\n  "
                          + "\n  ".join(missing))

    name = merged.get("source_name")
    if name != source:
        raise ConfigError(f"sources/{source}.json has source_name={name!r}; it must match the file name")
    api, pg = merged["api"], merged["api"]["pagination"]
    for key in ("base_url", "records_key"):
        if not api.get(key):
            raise ConfigError(f"sources/{source}.json: api.{key} is required")
    if pg["type"] not in ("offset", "page"):
        raise ConfigError(f"sources/{source}.json: pagination.type must be 'offset' or 'page' "
                          f"(cursor pagination is not supported yet)")
    if not merged.get("silver", {}).get("schema_file"):
        raise ConfigError(f"sources/{source}.json: silver.schema_file is required")

    schema_file = abs_path(merged["silver"]["schema_file"], HERE)
    schema = read_json(Path(schema_file), "schema file")
    scd = merged.get("scd2", {})
    if scd.get("enabled"):
        for key in ("table", "source_table", "business_key", "surrogate_key", "tracked_columns"):
            if not scd.get(key):
                raise ConfigError(f"sources/{source}.json: scd2.{key} is required when scd2 is enabled")
        if scd["source_table"] not in schema.get("tables", {}):
            raise ConfigError(f"scd2.source_table '{scd['source_table']}' is not a table in {schema_file}")

    wh, pii = envc["warehouse"], envc.get("pii", {})
    return {
        "env": envc["env"],
        "source_name": source,
        # api
        "base_url": api["base_url"],
        "headers": api.get("headers", {}),
        "timeout_sec": api["timeout_sec"],
        "pagination_type": pg["type"],
        "page_size": pg["page_size"],
        "limit_param": pg["limit_param"],
        "offset_param": pg["offset_param"],
        "page_param": pg["page_param"],
        "page_start": pg["page_start"],
        "max_pages": pg["max_pages"],
        "records_key": api["records_key"],
        "total_key": api.get("total_key"),
        # lake
        "s3_root": abs_path(envc["lake"]["root"], PROJECT_ROOT),
        "bucket": envc["lake"]["bucket"],
        # behaviour
        "retry": merged["retry"],
        "failure_handling": merged["failure_handling"],
        "silver": {
            "schema_file": schema_file,
            "max_reject_pct": merged["silver"]["max_reject_pct"],
            "max_attempts_per_batch": merged["silver"]["max_attempts_per_batch"],
            "schema_evolution": merged["silver"]["schema_evolution"],
            "pii_salt_env": pii.get("salt_env", "PII_SALT"),
            "require_pii_salt": pii.get("require_salt", True),
        },
        "warehouse": {
            "engine": wh.get("engine", "duckdb"),
            "path": abs_path(wh["path"], PROJECT_ROOT),
            "schema": wh.get("silver_schema", "silver"),
            "scd2": ({**{k: v for k, v in scd.items() if k != "enabled"},
                      "schema": wh.get("gold_schema", "gold")} if scd.get("enabled") else None),
        },
        "alert_webhook_env": envc.get("alerts", {}).get("webhook_env"),
        "snowflake": None if snowflake_error else snowflake,
        "snowflake_error": snowflake_error,
    }


# ---- shared CLI helpers -----------------------------------------------------
def add_args(ap) -> None:
    ap.add_argument("--env", default=os.environ.get("PIPELINE_ENV", "dev"),
                    help="environment: config/env/<env>.json (default $PIPELINE_ENV or dev)")
    ap.add_argument("--source", default="products", help="source: config/sources/<source>.json")
    ap.add_argument("--config", help="(tests) a flat, already-merged config JSON instead of --env/--source")


def from_args(args) -> dict:
    if args.config:
        return json.loads(Path(args.config).read_text(encoding="utf-8"))
    return load(args.env, args.source)
