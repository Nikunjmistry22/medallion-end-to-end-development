"""
Silver layer: raw (bronze) JSON batches -> normalized, cleaned, PII-safe Parquet.
Generic: everything source-specific lives in config/schemas/<source>.schema.json.

For every raw batch that has a _manifest.json and has not been processed yet:

  1. VERIFY      read only the files listed in the raw manifest; check size + md5
  2. EVOLVE      compare raw fields with the schema registry (additive only):
                   new simple field        -> NEW nullable root column, type inferred,
                                              new schema version   (SCHEMA-EVOLVED)
                   new nested field        -> kept as JSON in _extra (SCHEMA-EVOLVED)
                   new PII-looking field   -> NOT loaded, stays only in raw (DEVELOPER CHECK)
                   field disappeared       -> column KEPT, values null    (DEVELOPER CHECK)
                   values don't fit type   -> rows quarantined, type NOT changed (DEVELOPER CHECK)
                 Columns are NEVER dropped, renamed or retyped automatically.
  3. NORMALIZE   one nested record -> root table row + child table rows, per the
                 mapping (source path / transform / pii / from_array / parent_key ...)
  4. CLEAN       trim/collapse whitespace, "" -> null, transforms, decimals,
                 ISO strings -> UTC timestamps, dedupe root by business key (keep last)
  5. PII         per column: hash (salted HMAC-SHA256) | mask | scrub
  6. SCHEMA      every row conformed (type, nullable, min/max). Bad rows -> quarantine
                 (pointer to raw file + reasons, no PII copy). > max_reject_pct -> batch fails.
  7. WRITE       Parquet per table into a temp folder, then ONE atomic rename:
                   silver/<source>/run_date=YYYY-MM-DD/batch_id=Bhhmmss/<table>.parquet
                   + _manifest.json + _SUCCESS
                 silver/<source>/_latest.json -> newest complete snapshot
  8. STATE       checkpoints/silver/<source>/state.json (attempts per batch)
  9. ALERT       one alert per run covering every batch.

Schema registry (runtime state, versioned):
  _schemas/silver/<source>/v1.json, v2.json, ...  + current.json
  Seeded from the schema file. A developer takes control by editing the schema file and
  bumping schema_version above the registry's; auto-added columns are carried over.

Usage
  python silver.py --env dev --source products
  python silver.py --env dev --source products --reprocess B130449
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import hmac
import json
import logging
import os
import re
import shutil
import sys
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import config_loader
from ingest import HERE, AlertCollector, LocalS3, now_iso

log = logging.getLogger("silver")

DEV_SALT = "dev-only-salt-change-me"
EVOLVED = "SCHEMA-EVOLVED"
DEV_CHECK = "DEVELOPER CHECK"


class BatchError(Exception):
    """The whole batch cannot be published to silver."""


# --------------------------------------------------------------------------- #
# Schema registry
# --------------------------------------------------------------------------- #
def registry_prefix(source: str) -> str:
    return f"_schemas/silver/{source}"


def load_schema(s3: LocalS3, cfg: dict, events: list[str]) -> dict:
    """Registry wins, unless the developer's schema file has a HIGHER version.
    On a developer override, root columns the pipeline auto-added (and captured /
    excluded field decisions) are carried over - an override never drops a column."""
    source = cfg["source_name"]
    path = Path(cfg["silver"]["schema_file"])
    base = {k: v for k, v in json.loads(path.read_text(encoding="utf-8")).items() if not k.startswith("_")}
    current = s3.get_json(f"{registry_prefix(source)}/current.json")
    legacy = current is not None and "root_table" not in current   # written before config-driven mapping
    if current is not None and not legacy and base["schema_version"] <= current["schema_version"]:
        return current
    if legacy and base["schema_version"] <= current["schema_version"]:
        base["schema_version"] = current["schema_version"] + 1
        base.setdefault("changelog", {})[str(base["schema_version"])] = \
            "migrated legacy registry (no mapping) to config-driven schema file"

    if current is not None:
        root = base["root_table"]
        have = {c["name"] for c in base["tables"][root]["columns"]}
        old_root = current["tables"].get(current.get("root_table", root), {}).get("columns", [])
        carried = []
        for c in old_root:
            if c["name"] not in have:
                c = dict(c)
                if "source_field" in c:                       # older registry format
                    c["source"] = c.pop("source_field")
                if "source" not in c and c["name"] != "_extra":
                    continue                                  # v1-style hard-coded column, mapped in file
                base["tables"][root]["columns"].append(c)
                carried.append(c["name"])
        for k in ("captured_fields", "excluded_fields"):
            base[k] = sorted(set(base.get(k, [])) | set(current.get(k, [])))
        if carried:
            events.append(f"{DEV_CHECK}: schema file v{base['schema_version']} overrides registry "
                          f"v{current['schema_version']}; auto-added column(s) {carried} were not in the file "
                          f"and were CARRIED OVER (never dropped). Add them to {path.name}.")
    why = "seeded" if current is None else "developer override (schema file version is newer)"
    log.info("Schema registry %s from %s v%d", why, path.name, base["schema_version"])
    save_schema(s3, source, base)
    return base


def expected_raw_fields(schema: dict) -> set[str]:
    """Top-level raw fields the mapping knows about (derived, not hand-maintained)."""
    root = schema["tables"][schema["root_table"]]
    fields = {c["source"].split(".")[0] for c in root["columns"] if c.get("source")}
    for name, t in schema["tables"].items():
        if name != schema["root_table"] and t.get("from_array"):
            fields.add(t["from_array"].split(".")[0])
    for t in schema["tables"].values():
        fields.update(v.split(".")[0] for v in t.get("parent_key", {}).values())
    return fields


def save_schema(s3: LocalS3, source: str, schema: dict) -> None:
    s3.put_json(f"{registry_prefix(source)}/v{schema['schema_version']}.json", schema)
    s3.put_json(f"{registry_prefix(source)}/current.json", schema)


def arrow_type(t: str) -> pa.DataType:
    if t.startswith("decimal("):
        p, s = (int(x) for x in t[8:-1].split(","))
        return pa.decimal128(p, s)
    return {
        "int64": pa.int64(), "int32": pa.int32(), "float64": pa.float64(), "bool": pa.bool_(),
        "string": pa.string(), "timestamp": pa.timestamp("ms", tz="UTC"),
    }[t]


def arrow_schema(cols: list[dict]) -> pa.Schema:
    return pa.schema([pa.field(c["name"], arrow_type(c["type"]), nullable=c["nullable"]) for c in cols])


def snake(name: str) -> str:
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    return re.sub(r"[^a-zA-Z0-9]+", "_", s).strip("_").lower()


def infer_type(values: list) -> str:
    vals = [v for v in values if v is not None]
    if not vals:
        return "string"
    if all(isinstance(v, bool) for v in vals):
        return "bool"
    if all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
        return "int64"
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
        return "float64"
    return "string"            # mixed / text -> string is always safe


def evolve_schema(schema: dict, records: list[dict], batch_id: str, scfg: dict,
                  events: list[str]) -> tuple[dict, bool]:
    """Additive-only schema evolution. Returns (schema, changed)."""
    evo = scfg.get("schema_evolution", {})
    mode = evo.get("mode", "warn")
    pii_patterns = [p.lower() for p in evo.get("pii_name_patterns", [])]

    known = (expected_raw_fields(schema) | set(schema.get("captured_fields", []))
             | set(schema.get("excluded_fields", [])))
    new_values: dict[str, list] = {}
    for rec in records:
        for k, v in rec.items():
            if k not in known:
                new_values.setdefault(k, []).append(v)
    if not new_values:
        return schema, False

    schema = copy.deepcopy(schema)
    root = schema["root_table"]
    prod_cols = schema["tables"][root]["columns"]
    existing = {c["name"] for c in prod_cols}
    next_version = schema["schema_version"] + 1
    changes = []

    for field, values in sorted(new_values.items()):
        col = snake(field)
        # whole-word match on the snake_case tokens: customer_email / ip_address match,
        # recipe_id / shipment_date do not
        if set(col.split("_")) & set(pii_patterns):
            schema.setdefault("excluded_fields", []).append(field)
            changes.append(f"excluded possible PII field '{field}'")
            events.append(f"{DEV_CHECK}: {batch_id}: new field '{field}' looks like PII - NOT loaded "
                          f"to silver (still in raw). Decide hash/mask/drop in the source schema file (config/schemas/).")
        elif mode == "warn":
            events.append(f"{DEV_CHECK}: {batch_id}: new field '{field}' ignored (schema_evolution.mode=warn)")
            continue   # no registry change: alert again next batch
        elif mode == "capture" or any(isinstance(v, (dict, list)) for v in values):
            schema.setdefault("captured_fields", []).append(field)
            changes.append(f"captured '{field}' into _extra")
            events.append(f"{EVOLVED}: {batch_id}: new nested/complex field '{field}' kept as JSON in _extra "
                          f"(promote to a column/child table by hand if needed)")
        elif col in existing:
            schema.setdefault("captured_fields", []).append(field)
            changes.append(f"captured '{field}' into _extra (name clash with column '{col}')")
            events.append(f"{DEV_CHECK}: {batch_id}: new field '{field}' maps to existing column '{col}' - "
                          f"kept in _extra, not merged")
        else:
            typ = infer_type(values)
            prod_cols.append({"name": col, "type": typ, "nullable": True, "source": field,
                              "added_in_version": next_version, "added_from_batch": batch_id})
            existing.add(col)
            changes.append(f"added column {col} {typ}")
            events.append(f"{EVOLVED}: {batch_id}: new column {root}.{col} ({typ}, nullable) "
                          f"from raw field '{field}'")

    if not changes:
        return schema, False
    schema["schema_version"] = next_version
    schema.setdefault("changelog", {})[str(next_version)] = (
        f"auto ({batch_id}, {now_iso()}): " + "; ".join(changes))
    return schema, True


# --------------------------------------------------------------------------- #
# Cleaning + casting
# --------------------------------------------------------------------------- #
_WS = re.compile(r"\s+")


def clean_str(v):
    if v is None:
        return None
    s = _WS.sub(" ", str(v)).strip()
    return s or None


def cast(value, typ: str):
    """Cast a raw value to the schema type. Raises ValueError on bad input."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    if typ == "string":
        return clean_str(value) if not isinstance(value, (dict, list)) else json.dumps(value)
    if typ == "bool":
        if isinstance(value, bool):
            return value
        if str(value).strip().lower() in ("true", "false"):
            return str(value).strip().lower() == "true"
        raise ValueError(f"{value!r} is not a boolean")
    if isinstance(value, bool):
        raise ValueError(f"boolean {value!r} where {typ} expected")
    if typ in ("int64", "int32"):
        f = float(value)
        if not f.is_integer():
            raise ValueError(f"{value!r} is not a whole number")
        i = int(f)
        if typ == "int32" and not -2**31 <= i < 2**31:
            raise ValueError(f"{i} out of int32 range")
        return i
    if typ == "float64":
        return float(value)
    if typ.startswith("decimal("):
        scale = int(typ[8:-1].split(",")[1])
        try:
            return Decimal(str(value)).quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
        except InvalidOperation:
            raise ValueError(f"{value!r} is not a number")
    if typ == "timestamp":
        dt = value if isinstance(value, datetime) else \
            datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    raise ValueError(f"unknown type {typ}")


def conform(row: dict, cols: list[dict], type_errors: dict) -> tuple[dict, list[str]]:
    """Cast + validate a row. Returns (typed_row, errors). Counts type errors per column."""
    out, errors = {}, []
    for c in cols:
        name = c["name"]
        try:
            v = cast(row.get(name), c["type"])
        except (ValueError, TypeError) as e:
            errors.append(f"{name}: type {c['type']}: {e}")
            type_errors[name] = type_errors.get(name, 0) + 1
            continue
        if v is None and not c["nullable"]:
            errors.append(f"{name}: required but missing")
        if v is not None and "min" in c and v < c["min"]:
            errors.append(f"{name}: {v} < min {c['min']}")
        if v is not None and "max" in c and v > c["max"]:
            errors.append(f"{name}: {v} > max {c['max']}")
        out[name] = v
    return out, errors


# --------------------------------------------------------------------------- #
# PII
# --------------------------------------------------------------------------- #
_EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
_PHONE = re.compile(r"\+?\d[\d\s().-]{7,}\d")


class PII:
    def __init__(self, salt: str):
        self.salt = salt.encode("utf-8")

    def hash(self, v):
        v = clean_str(v)
        if v is None:
            return None
        return hmac.new(self.salt, v.lower().encode("utf-8"), hashlib.sha256).hexdigest()

    @staticmethod
    def mask(v):
        v = clean_str(v)
        if v is None:
            return None
        return " ".join(w[0] + "*" * (len(w) - 1) for w in v.split(" "))

    @staticmethod
    def scrub(v):
        v = clean_str(v)
        if v is None:
            return None
        return _PHONE.sub("[PHONE]", _EMAIL.sub("[EMAIL]", v))

    def apply(self, action: str, v):
        return {"hash": self.hash, "mask": self.mask, "scrub": self.scrub}[action](v)


# --------------------------------------------------------------------------- #
# Normalize: one raw record -> rows for the root + child tables, driven by the
# mapping in the schema file (source / transform / pii / from_array / ...)
# --------------------------------------------------------------------------- #
def get_path(obj, path: str):
    """'meta.createdAt' -> obj['meta']['createdAt']; None if any step is missing."""
    for part in path.split("."):
        if not isinstance(obj, dict):
            return None
        obj = obj.get(part)
    return obj


def map_value(col: dict, raw, pii: PII):
    if col.get("pii"):
        return pii.apply(col["pii"], raw)
    t = col.get("transform")
    if t in ("lower", "upper"):
        s = clean_str(raw)
        return None if s is None else (s.lower() if t == "lower" else s.upper())
    return raw


def normalize(rec: dict, pii: PII, schema: dict):
    root_name = schema["root_table"]
    root = schema["tables"][root_name]

    row = {c["name"]: map_value(c, get_path(rec, c["source"]), pii)
           for c in root["columns"] if c.get("source")}
    if any(c["name"] == "_extra" for c in root["columns"]):
        # nested / unmapped new fields -> JSON catch-all (PII-excluded fields never go here)
        extra = {k: rec[k] for k in schema.get("captured_fields", []) if k in rec}
        row["_extra"] = json.dumps(extra, ensure_ascii=False, sort_keys=True) if extra else None

    children = {}
    for tname, t in schema["tables"].items():
        if tname == root_name:
            continue
        arr = get_path(rec, t["from_array"])
        arr = arr if isinstance(arr, list) else []
        parent = {k: get_path(rec, v) for k, v in t.get("parent_key", {}).items()}
        scalar = t.get("scalar_column")
        scalar_col = next((c for c in t["columns"] if c["name"] == scalar), {}) if scalar else None
        rows, seen = [], set()
        for i, item in enumerate(arr, start=1):
            if scalar:
                v = map_value(scalar_col, item, pii)
                if t.get("dedupe"):
                    if v is None or (isinstance(v, str) and not v.strip()) or v in seen:
                        continue
                    seen.add(v)
                r = {**parent, scalar: v}
            else:
                r = dict(parent)
                for c in t["columns"]:
                    if c.get("source"):
                        r[c["name"]] = map_value(c, get_path(item, c["source"]), pii)
            if t.get("seq_column"):
                r[t["seq_column"]] = i
            rows.append(r)
        children[tname] = rows
    return row, children


# --------------------------------------------------------------------------- #
# One batch
# --------------------------------------------------------------------------- #
def file_md5(path: Path) -> tuple[int, str]:
    body = path.read_bytes()
    return len(body), hashlib.md5(body).hexdigest()


def process_batch(s3: LocalS3, cfg: dict, schema: dict, pii: PII,
                  run_date: str, batch_id: str, warnings: list[str]) -> tuple[dict, dict, bool]:
    """Returns (silver_manifest, schema_used, schema_changed)."""
    source = cfg["source_name"]
    scfg = cfg["silver"]
    raw_prefix = f"raw/{source}/{run_date}/{batch_id}"
    raw_manifest = s3.get_json(f"{raw_prefix}/_manifest.json")
    if not raw_manifest or raw_manifest.get("status") != "COMPLETE":
        raise BatchError("raw manifest missing or not COMPLETE")

    # ---- 1. VERIFY + read every page (only files listed in the manifest) ----
    pages = []
    for f in raw_manifest["files"]:
        p = s3.path(f["key"])
        if not p.exists():
            raise BatchError(f"raw file missing: {f['key']}")
        size, md5 = file_md5(p)
        if md5 != f["md5"] or size != f["size_bytes"]:
            raise BatchError(f"checksum mismatch: {f['key']} (raw data changed after manifest)")
        pages.append((f["key"], json.loads(p.read_text(encoding="utf-8"))))

    all_records = [r for _, po in pages for r in po["data"].get(cfg["records_key"], []) if isinstance(r, dict)]

    # ---- 2. EVOLVE (additive only) ------------------------------------------
    events: list[str] = []
    schema, changed = evolve_schema(schema, all_records, batch_id, scfg, events)

    tables = schema["tables"]
    root_name = schema["root_table"]
    bk = tables[root_name]["business_key"]
    lineage_cols = schema["lineage_columns"]
    processed_at = datetime.now(timezone.utc)

    records: dict = {}           # business key -> (root_row, children)
    quarantine: list[dict] = []
    seen_fields: set[str] = set()
    type_errors: dict[str, int] = {}
    total_in = duplicates = child_rejects = 0

    # ---- 3-6. NORMALIZE, CLEAN, PII, SCHEMA ---------------------------------
    for key, page_obj in pages:
        meta = page_obj["_meta"]
        lineage = {"_batch_id": batch_id, "_run_date": run_date, "_source_page": meta["page"],
                   "_ingested_at": meta["fetched_at"], "_processed_at": processed_at}

        for idx, rec in enumerate(page_obj["data"].get(cfg["records_key"], [])):
            total_in += 1
            if not isinstance(rec, dict):
                quarantine.append({"raw_key": key, "record_index": idx, "table": root_name,
                                   "reasons": ["record is not an object"]})
                continue
            seen_fields.update(rec.keys())

            root_raw, children_raw = normalize(rec, pii, schema)
            prod, errs = conform({**root_raw, **lineage},
                                 tables[root_name]["columns"] + lineage_cols, type_errors)
            if errs:
                quarantine.append({"raw_key": key, "record_index": idx, "table": root_name,
                                   bk: root_raw.get(bk), "reasons": errs})
                continue

            children = {}
            for tname, rows in children_raw.items():
                good = []
                for r in rows:
                    typed, cerrs = conform({**r, **lineage}, tables[tname]["columns"] + lineage_cols,
                                           type_errors)
                    if cerrs:
                        child_rejects += 1
                        quarantine.append({"raw_key": key, "record_index": idx, "table": tname,
                                           bk: root_raw.get(bk), "reasons": cerrs})
                    else:
                        good.append(typed)
                children[tname] = good

            if prod[bk] in records:
                duplicates += 1          # keep the last occurrence
            records[prod[bk]] = (prod, children)

    rejected_products = sum(1 for q in quarantine if q["table"] == root_name)
    reject_pct = 100.0 * rejected_products / total_in if total_in else 0.0

    # ---- developer checks: never auto-drop, never auto-retype ---------------
    gone = sorted(expected_raw_fields(schema) - seen_fields) if total_in else []
    if gone:
        events.append(f"{DEV_CHECK}: {batch_id}: raw field(s) {gone} missing from the whole batch - "
                      f"columns KEPT (null). Confirm with the source before removing anything.")
    for col, n in sorted(type_errors.items()):
        events.append(f"{DEV_CHECK}: {batch_id}: {n} value(s) in column '{col}' don't fit its type - "
                      f"rows quarantined, column type NOT changed. Possible source type change.")
    warnings.extend(events)
    if quarantine:
        warnings.append(f"{batch_id}: {rejected_products} {root_name} row(s) and {child_rejects} "
                        f"child row(s) quarantined")

    q_key = None
    if quarantine:   # written even if the batch fails, so you can see WHY
        q_key = f"quarantine/{source}/run_date={run_date}/batch_id={batch_id}/rejected.json"
        s3.put_json(q_key, {"batch_id": batch_id, "count": len(quarantine), "rows": quarantine})

    if reject_pct > scfg["max_reject_pct"]:
        raise BatchError(f"{rejected_products}/{total_in} {root_name} rows rejected ({reject_pct:.1f}%) "
                         f"> max_reject_pct {scfg['max_reject_pct']}% - see {q_key}")

    # ---- 7. WRITE: temp folder -> atomic rename -----------------------------
    out_prefix = f"silver/{source}/run_date={run_date}/batch_id={batch_id}"
    final_dir = s3.path(out_prefix)
    tmp_dir = final_dir.with_name(final_dir.name + ".__tmp__")
    shutil.rmtree(tmp_dir, ignore_errors=True)
    tmp_dir.mkdir(parents=True)

    rows_by_table = {root_name: [p for p, _ in records.values()]}
    for tname in tables:
        if tname != root_name:
            rows_by_table[tname] = [r for _, ch in records.values() for r in ch[tname]]

    table_info = {}
    for tname, rows in rows_by_table.items():
        sch = arrow_schema(tables[tname]["columns"] + lineage_cols)
        table = pa.Table.from_pylist(rows, schema=sch)
        table.validate(full=True)
        path = tmp_dir / f"{tname}.parquet"
        pq.write_table(table, path, compression="snappy")
        size, md5 = file_md5(path)
        table_info[tname] = {
            "file": f"{out_prefix}/{tname}.parquet", "rows": table.num_rows,
            "size_bytes": size, "md5": md5,
            "primary_key": tables[tname]["primary_key"],
            "columns": [f.name for f in sch],
            "schema_fingerprint": hashlib.sha256(str(sch).encode()).hexdigest()[:16],
        }

    manifest = {
        "layer": "silver",
        "source": source,
        "batch_id": batch_id,
        "run_date": run_date,
        "status": "COMPLETE",
        "load_type": "full_snapshot",
        "schema_version": schema["schema_version"],
        "schema_changed_by_this_batch": changed,
        "processed_at": now_iso(),
        "raw_manifest": {"key": f"{raw_prefix}/_manifest.json",
                         "record_count": raw_manifest["record_count"]},
        "counts": {
            "raw_records": total_in,
            "root_table": root_name,
            "records_written": len(records),
            "records_rejected": rejected_products,
            "child_rows_rejected": child_rejects,
            "duplicates_dropped": duplicates,
            "reject_pct": round(reject_pct, 2),
        },
        "reconciliation_ok": total_in == len(records) + rejected_products + duplicates,
        "schema_events": events,
        "pii": {f"{t}.{c['name']}": c["pii"] for t, tb in tables.items()
                for c in tb["columns"] if c.get("pii")},
        "quarantine_key": q_key,
        "tables": table_info,
    }
    if not manifest["reconciliation_ok"]:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise BatchError(f"row reconciliation failed: {manifest['counts']}")

    (tmp_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (tmp_dir / "_SUCCESS").write_text("", encoding="utf-8")
    if final_dir.exists():                       # --reprocess
        shutil.rmtree(final_dir)
    os.rename(tmp_dir, final_dir)                # readers see all files or none
    return manifest, schema, changed


# --------------------------------------------------------------------------- #
# Run: discover pending batches, process, track state, one alert
# --------------------------------------------------------------------------- #
def update_latest_pointer(s3: LocalS3, source: str) -> str | None:
    """For full-snapshot data the newest complete batch IS the current truth."""
    done = sorted(s3.path(f"silver/{source}").glob("run_date=*/batch_id=*/_manifest.json"),
                  key=lambda p: (p.parent.parent.name, p.parent.name))
    done = [p for p in done if not p.parent.name.endswith(".__tmp__")]
    if not done:
        return None
    m = json.loads(done[-1].read_text(encoding="utf-8"))
    s3.put_json(f"silver/{source}/_latest.json", {
        "batch_id": m["batch_id"], "run_date": m["run_date"],
        "path": done[-1].parent.relative_to(s3.base).as_posix(),
        "schema_version": m.get("schema_version"),
        "tables": {k: v["file"] for k, v in m["tables"].items()},
        "updated_at": now_iso(),
    })
    return m["batch_id"]


def run_silver(cfg: dict, reprocess: str | None = None) -> int:
    source = cfg["source_name"]
    scfg = cfg["silver"]
    s3 = LocalS3(HERE / cfg["s3_root"], cfg["bucket"])
    warnings: list[str] = []
    schema = load_schema(s3, cfg, warnings)
    alerts = AlertCollector(s3, f"silver_{source}", cfg.get("alert_webhook_env"), prefix="SILVER")

    salt = os.environ.get(scfg.get("pii_salt_env", ""), "")
    if not salt:
        if scfg.get("require_pii_salt", True):
            log.error("%s is not set and this environment requires a PII salt - refusing to run",
                      scfg.get("pii_salt_env"))
            return 5
        log.warning("%s not set - using a DEV salt for PII hashing (allowed in env '%s' only).",
                    scfg.get("pii_salt_env"), cfg.get("env", "?"))
        salt = DEV_SALT
    pii = PII(salt)

    state_key = f"checkpoints/silver/{source}/state.json"
    state = s3.get_json(state_key) or {"batches": {}}

    raw_batches = sorted(
        (p.parent.parent.name, p.parent.name)
        for p in s3.path(f"raw/{source}").glob("*/*/_manifest.json"))

    todo = []
    for run_date, batch_id in raw_batches:
        key = f"{run_date}/{batch_id}"
        if reprocess:
            if batch_id == reprocess:
                todo.append((run_date, batch_id))
            continue
        if s3.exists(f"silver/{source}/run_date={run_date}/batch_id={batch_id}/_manifest.json"):
            continue                                          # already done -> idempotent skip
        if state["batches"].get(key, {}).get("status") == "GAVE_UP":
            continue                                          # needs --reprocess
        todo.append((run_date, batch_id))

    if reprocess and not todo:
        log.error("No raw batch with a manifest named %s", reprocess)
        return 4
    log.info("Silver: %d raw batch(es) with manifest, %d to process (schema v%d)",
             len(raw_batches), len(todo), schema["schema_version"])

    failed = gave_up = 0
    for run_date, batch_id in todo:
        key = f"{run_date}/{batch_id}"
        st = state["batches"].setdefault(key, {"attempts": 0})
        if reprocess:
            st["attempts"] = 0
        st["attempts"] += 1
        try:
            m, new_schema, changed = process_batch(s3, cfg, schema, pii, run_date, batch_id, warnings)
            if changed:   # persist the evolved schema only once the batch is published
                save_schema(s3, source, new_schema)
                schema = new_schema
                log.info("Schema registry -> v%d", schema["schema_version"])
            st.update(status="DONE", last_error=None, counts=m["counts"],
                      schema_version=m["schema_version"], updated_at=now_iso())
            c = m["counts"]
            log.info("%s -> silver v%d: %s (rejected %d, dupes %d)", batch_id, m["schema_version"],
                     ", ".join(f"{t}={i['rows']}" for t, i in m["tables"].items()),
                     c["records_rejected"], c["duplicates_dropped"])
        except Exception as e:
            failed += 1
            msg = str(e) if isinstance(e, BatchError) else f"{type(e).__name__}: {e}"
            if st["attempts"] >= scfg["max_attempts_per_batch"]:
                st["status"] = "GAVE_UP"
                gave_up += 1
                msg += f" (gave up after {st['attempts']} attempts; use --reprocess {batch_id})"
            else:
                st["status"] = "FAILED"
            st.update(last_error=msg, updated_at=now_iso())
            alerts.add(batch_id, msg, attempts=st["attempts"])
            log.error("%s FAILED: %s", batch_id, msg)
        s3.put_json(state_key, state)

    latest = update_latest_pointer(s3, source)
    if latest:
        log.info("Latest complete snapshot: %s", latest)

    for w in warnings:
        log.warning(w)
        kind = "developer-check" if w.startswith(DEV_CHECK) else \
               "schema-evolved" if w.startswith(EVOLVED) else "warning"
        alerts.add(kind, w)
    run_id = datetime.now().strftime("RUN%H%M%S")
    today = datetime.now().strftime("%Y-%m-%d")
    if failed:
        note = f"{failed} batch(es) failed; no silver manifest was written for them. "
        if failed - gave_up:
            note += f"{failed - gave_up} will be retried on the next run. "
        if gave_up:
            note += f"{gave_up} gave up and need a person: fix the cause, then --reprocess <batch>."
        alerts.flush(run_id, today, "FAILED", note.strip())
        return 1
    if any(w.startswith(DEV_CHECK) for w in warnings):
        alerts.flush(run_id, today, "DEVELOPER-CHECK",
                     "Published, but something needs a developer to look. Nothing was dropped or retyped.")
    elif any(w.startswith(EVOLVED) for w in warnings):
        alerts.flush(run_id, today, "SCHEMA-EVOLVED", "Published; new columns were added (additive only).")
    else:
        alerts.flush(run_id, today, "WARNING", "All batches published; review the warnings.")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="raw -> silver parquet")
    config_loader.add_args(ap)
    ap.add_argument("--reprocess", metavar="BATCH_ID", help="rebuild one batch even if already done")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s",
                        datefmt="%H:%M:%S")
    return run_silver(config_loader.from_args(args), args.reprocess)


if __name__ == "__main__":
    sys.exit(main())
