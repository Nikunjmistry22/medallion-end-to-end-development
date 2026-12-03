# dbt project: `de_pipeline` (Snowflake)

```
local lake (free storage)          Snowflake DE_DEV
raw/<source>/<date>/<batch>/  --->  RAW.API_PAGES        bronze  (load_snowflake.py, manifest-gated)
  page_*.json + _manifest.json      STAGING.stg_*        silver  (incremental, typed, PII-safe, history per batch)
                                    STAGING.int_*_latest         latest batch only (snapshot input)
                                    SNAPSHOTS.snap_*     SCD2    (check strategy, hard_deletes = new_record)
                                    MARTS.dim_* / fct_*  gold
```

## Run (dev)
From the project root (`DE Learning`):

```powershell
.\.venv\Scripts\python.exe api_ingestion\run_pipeline.py --env dev --all-sources      # API -> lake (+ DuckDB path)
.\.venv\Scripts\python.exe api_ingestion\load_snowflake.py --env dev --all-sources    # lake -> RAW (only new COMPLETE batches)
cd dbt; ..\.venv\Scripts\dbt.exe build                                                # staging -> snapshots -> marts + tests
```

`dbt source freshness` warns when nothing has been loaded for 2 days (error after 7).

## Rules built in
| Concern | Where |
|---|---|
| Completeness | loader only loads COMPLETE manifests, checks md5 + page + record counts in one transaction; test `assert_staging_matches_load_log` |
| Idempotency | loader: LOAD_LOG + DELETE/COPY in one transaction. dbt: `merge` on `(_batch_id, key)`; snapshots change nothing on a rerun |
| Schema evolution | unmapped API fields go to `_extra` and test `no_unmapped_fields` warns; add a column and `on_schema_change: append_new_columns` adds it. Nothing is dropped or retyped |
| PII | `macros/pii.sql`: hash (secure UDF, salt from `DBT_PII_SALT`), mask, scrub. Raw PII stays only in RAW |
| SCD2 | `snapshots/snapshots.yml`: tracked columns = Type 2; the marts show the latest value of other columns (Type 1) |

## Env vars
| Var | dev | prod |
|---|---|---|
| `DBT_TARGET` | `dev` (default) | `prod` |
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_PATH` | defaults in `profiles.yml` | required |
| `DBT_PII_SALT` | optional (dev salt) | required, never change it |

Note: dbt hashes are salted SHA-256, while the DuckDB path uses HMAC, so the two systems give different hash values (each one stays consistent with itself).
