# DE Learning: what we built

An end-to-end data pipeline: **API → raw lake → silver → warehouse → SCD2 → Snowflake + dbt**.
Sources: `products` and `recipes` from dummyjson.com. Environment: **dev** (prod and CI/CD come next).

```
                ┌──────────────── local lake (free storage, acts like S3) ────────────────┐
  API  ──►  ingest.py  ──►  raw/<source>/<date>/<Bhhmmss>/page_*.json + _manifest.json
                                     │                                   │
                          silver.py  ▼                                   ▼  load_snowflake.py
                  silver/ Parquet (clean, typed, PII-safe)       Snowflake DE_DEV.RAW.API_PAGES
                                     │                                   │
                       warehouse.py  ▼                                   ▼  dbt build
                  DuckDB: silver.* + gold.dim_* (SCD2)         STAGING → SNAPSHOTS (SCD2) → MARTS
```

---

## 1. Ingestion (bronze / raw): `api_ingestion/ingest.py`

| Feature | How it works |
|---|---|
| Local "S3" | `LocalS3` wraps a folder as bucket + key. Writes are atomic (write to a temp file, then rename). |
| Batch ID | `Bhhmmss`, for example `B143335`. Path: `raw/<source>/<run_date>/<batch_id>/` |
| One file per page | `page_00001.json` = `{_meta: {source, batch_id, page, url, fetched_at, attempts, record_count}, data: <API response>}` |
| Checkpoints | Saved after every page, so a crashed run resumes where it stopped. |
| Manifest | `_manifest.json` (files, md5, record counts) and `_SUCCESS` are written **only when the batch is COMPLETE**. Later steps read only COMPLETE batches. |
| Retries | Exponential backoff with jitter on 408/429/5xx and timeouts. |
| Cooldown pass | Failed pages get one more try at the end of the run, after a cooldown. |
| Dead-letter | Pages that still fail go to `deadletter/`. The batch stays PARTIAL. `--replay <batch>` fetches only those pages again. After `max_runs_per_batch` tries, the batch is marked DEAD-LETTERED. |
| Alerts | **One combined alert per run**, never one per failure. Levels: PARTIAL, DEAD-LETTERED, CRASHED, FAILED, REPLAY-FAILED, SCHEMA-EVOLVED, DEVELOPER-CHECK. Saved to `alerts/` and sent to a webhook if one is set. |
| Exit codes | 0 ok, 1 partial, 2 crashed, 3 dead-lettered, 4 nothing to replay |

**Answers to questions you asked along the way**
- *If a dead-letter page is still there, does the next step run?* No. The manifest is only COMPLETE when every page exists, so silver never reads a half batch.
- *Idempotent?* Yes. Rerunning or replaying never duplicates pages, and every later step skips work it has already done.

## 2. Silver: `api_ingestion/silver.py`

Runs automatically for each COMPLETE batch:
1. **Verify**: check every page's md5 against the manifest.
2. **Normalize**: map fields using the schema file (`source` path, `transform`). Arrays become child tables (`from_array`, `parent_key`, `seq_column`, `scalar_column`, `dedupe`).
3. **Clean / conform**: cast types, check nullable and min/max. Bad rows go to `quarantine/`, which keeps a pointer to the bad row, not a copy of the PII. If more than `max_reject_pct` of rows are bad, the batch stops.
4. **PII**: `hash` (salted HMAC-SHA256), `mask` (`E**** J******`), `scrub` (emails and phones inside text).
5. **Parquet**: one folder per batch, written atomically, plus its own manifest and a `_latest.json` pointer.

**Schema evolution (additive only)**
- New API field → a column is added automatically and the schema version goes up (`_schemas/silver/<source>/vN.json`). An alert says SCHEMA-EVOLVED.
- A new field whose name looks like PII (email, phone, name …) is **not** added. A developer has to decide.
- New fields inside nested objects go to `_extra` (JSON), so nothing is lost.
- Columns are **never dropped or retyped**. That always needs a developer to check (DEVELOPER-CHECK).

## 3. Warehouse (DuckDB): `api_ingestion/warehouse.py`

- Loads silver Parquet into `silver.*` in **one transaction**, after checking md5s.
- Schema changes: only `ALTER TABLE ADD COLUMN`. A type mismatch rolls the load back and raises a DEVELOPER CHECK alert.
- `DELETE` + `INSERT BY NAME` for each batch, so loads are idempotent. Counts are checked against the manifest, and every load is written to `etl_load_log`.
- UI: `python api_ingestion/open_ui.py --env dev` opens the DuckDB UI read-only.

## 4. SCD Type 2: `api_ingestion/scd2.py`

- **Tracked columns** = Type 2: a change closes the old row and opens a new version.
- **Other columns** = Type 1: overwritten on every version.
- **Soft delete**: a product missing from the API gets a deleted version. If it comes back, a new active version starts.
- Surrogate keys (`product_sk`, `recipe_sk`). Old snapshots that arrive out of order are skipped. Running again changes nothing.
- `--backfill` rebuilds history from every stored batch (only into an empty dimension).
- Result: `gold.dim_product` (194 rows) and `gold.dim_recipe` (50 rows).

## 5. Templates and environments

The data was moved to `envs/dev/`. Config has two layers:

| Layer | Files | Says |
|---|---|---|
| Environment (WHERE) | `config/env/_template.json`, `dev.json`, `prod.json` | lake path, warehouse path, Snowflake, alert webhook, PII salt, overrides |
| Source (WHAT) | `config/sources/_template.json`, `products.json`, `recipes.json` + `config/schemas/*.schema.json` | API, pagination, column mapping, PII rules, SCD2 |

- `${ENV:VAR}` is filled from environment variables. **Prod refuses to start** if one is missing or there is no PII salt.
- **Adding a new API takes config files only.** `recipes` was added this way, with no code changes.
- Run everything: `python api_ingestion/run_pipeline.py --env dev --all-sources`

## 6. Snowflake (dev)

**Setup (CLI, key-pair auth)**: `snowflake/setup/01_dev_platform.sql`, safe to run again:
- Role `DE_DEV_ROLE` owns database `DE_DEV`, with schemas `RAW`, `STAGING`, `SNAPSHOTS`, `MARTS`.
- Warehouse `WH_DE_DEV`: STANDARD, X-Small, suspends after 60 s. Resource monitor `RM_DE_DEV`: 10 credits a month.
- Stage `RAW.LAKE_STAGE`, file format `RAW.JSON_FF`, tables `RAW.API_PAGES` (VARIANT payload) and `RAW.LOAD_LOG`.
- The private key stays in `%USERPROFILE%\.snowflake\keys\`, never in the repo.

**Loader: `api_ingestion/load_snowflake.py`**
- Loads only COMPLETE batches that `LOAD_LOG` does not already mark SUCCESS.
- Checks md5 → `PUT` to the stage → one transaction: `DELETE` the batch, `COPY INTO`, check page and record counts, write `LOAD_LOG`.
- Any mismatch → `ROLLBACK`, a FAILED row in the log, and one alert. `--reload` and `--batch` are available.

## 7. dbt project: `dbt/` (see `dbt/README.md`)

| Layer | Models |
|---|---|
| Staging (incremental `merge`, `append_new_columns`) | `stg_products__products / reviews / tags / images`, `stg_recipes__recipes / ingredients / instructions / tags / meal_types` |
| Intermediate | `int_products__latest`, `int_recipes__latest` (latest batch only) |
| Snapshots (SCD2) | `snap_products`, `snap_recipes`: check strategy, `hard_deletes: new_record` |
| Marts | `dim_product`, `dim_recipe`, `fct_product_reviews` |

- **PII**: `macros/pii.sql`. The salt (`DBT_PII_SALT`) lives only inside a secure function, never in model SQL.
- **New API fields**: they land in `_extra` and the `no_unmapped_fields` test warns.
- **Tests**: not_null, range (`between`), uniqueness per batch, one current row per product, relationships, `assert_staging_matches_load_log` (completeness), and source freshness.

## 8. Verified results (dev)

| Check | Result |
|---|---|
| dbt build | 67 / 67 passed, no warnings |
| Snowflake vs DuckDB `dim_product` | 194 rows, price sum 304,599.96, stock 9,779, average rating 3.7957: **identical** |
| `dim_recipe` | 50 rows in both |
| PII leaks in marts | 0 |
| Loader rerun / `--reload` | nothing new loaded / no duplicates |
| SCD2 test (price change + deleted product) | new version + deleted version created; a rerun changed nothing; test data removed afterwards |

## 9. Problems we hit (and fixes)

| Problem | Fix |
|---|---|
| DuckDB UI `_duckdb_ui` error when opened read-only | in-memory connection + `ATTACH ... READ_ONLY` |
| Parquet read added extra Hive partition columns | `partitioning=None` |
| Snowflake user name is lowercase and needs quotes | `IDENTIFIER($me)` with `CURRENT_USER()` |
| snow CLI: "config file corrupted" | PowerShell added a BOM; rewrote the file as UTF-8 without BOM |
| Warehouse created as ADAPTIVE (ignored size and auto-suspend) | `WAREHOUSE_TYPE = 'STANDARD'` in the setup script |
| Two loader runs at the same time doubled one batch | the count check rolled it back; don't run two loaders at once |

## 10. Next steps

1. **Prod**: `DE_PROD` database, role, warehouse, and a service user with its own key.
2. **CI/CD**: a new folder with GitHub Actions (dbt build on pull requests and on a schedule). Before pushing, move the account and email from `dev.json` and `profiles.yml` into environment variables and secrets.
3. **Free storage for prod**: for example Cloudflare R2's free tier, or Snowflake's internal stage.
4. **Git**: a separate repo for DE Learning only. Never push the Desktop-level repo, because it holds personal files.
