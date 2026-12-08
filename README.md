# medallion-end-to-end-development

An end-to-end medallion pipeline: **API → raw lake (bronze) → Snowflake → dbt (silver, SCD2, gold)**, run by GitHub Actions.
Sources: `products` and `recipes` from dummyjson.com. Adding a source takes config files only.

## Architecture

```mermaid
flowchart LR
    API["dummyjson API<br/>products, recipes"]
    RAW[("Raw lake (Bronze)<br/>page JSON + _manifest.json")]
    SFRAW[("Snowflake RAW.API_PAGES<br/>VARIANT, one row per page")]
    STG["STAGING (Silver)<br/>typed, incremental merge,<br/>PII hashed"]
    SNAP["SNAPSHOTS<br/>SCD Type 2"]
    MARTS["MARTS (Gold)<br/>dim_product, dim_recipe,<br/>fct_product_reviews"]
    GHA{{"GitHub Actions<br/>daily run + PR checks"}}

    API -->|"ingest.py<br/>retries, checkpoints,<br/>dead-letter replay"| RAW
    RAW -->|"load_snowflake.py<br/>COMPLETE batches only,<br/>md5 + count checks"| SFRAW
    SFRAW -->|"dbt build"| STG
    STG --> SNAP --> MARTS
    GHA -.->|orchestrates| API
    GHA -.-> SFRAW
    GHA -.-> STG
```

Raw batches are committed to this repo for now (`envs/dev/lake/data-lake/raw/<source>/<date>/<Bhhmmss>/`). Every run sends at most one combined alert.

Full write-up: [docs/PROJECT_SUMMARY.md](docs/PROJECT_SUMMARY.md) · dbt details: [dbt/README.md](dbt/README.md)

## Repo layout
| Path | What |
|---|---|
| `api_ingestion/` | Python: `ingest.py` (API → raw), `load_snowflake.py` (raw → Snowflake), plus a local-only path: `silver.py` → Parquet, `warehouse.py` → DuckDB, `scd2.py` |
| `api_ingestion/config/env/` | WHERE things run: `dev.json`, `prod.json`, `_template.json` (secrets come from env vars `${ENV:VAR}`) |
| `api_ingestion/config/sources/` + `config/schemas/` | WHAT is ingested: API, pagination, column mapping, PII rules, SCD2 |
| `dbt/` | dbt project for Snowflake (staging, snapshots, marts, tests) |
| `snowflake/setup/` | one-time platform SQL (role, warehouse, resource monitor, database, stage, raw tables) |
| `envs/dev/lake/data-lake/` | **raw storage**: `raw/` pages + manifests, `alerts/`, `checkpoints/`, `deadletter/` |
| `.github/workflows/` | `pipeline.yml` (daily run), `ci.yml` (checks on every PR, no secrets) |

## GitHub Actions setup (one time)
Settings → Secrets and variables → Actions (or the **dev** environment) → add:

| Secret | Value |
|---|---|
| `SNOWFLAKE_ACCOUNT` | `<orgname>-<accountname>` |
| `SNOWFLAKE_USER` | Snowflake login name of the user that owns the key |
| `SNOWFLAKE_PRIVATE_KEY` | full contents of the private key `.p8` file (including the BEGIN/END lines) |
| `DBT_PII_SALT`, `DEV_PII_SALT` | optional in dev; choose once and never change |
| `DEV_ALERT_WEBHOOK` | optional webhook for the one-per-run alert |

Then: Actions → **Medallion pipeline (dev)** → Run workflow. It also runs daily at 02:30 UTC.
A run commits new raw batches as `github-actions[bot]` with `[skip ci]`.

## Run locally (Windows)
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-local.txt
copy .env.example .env        # fill in Snowflake account, user, key path
```
```powershell
.\.venv\Scripts\python.exe api_ingestion\ingest.py --env dev --source products
.\.venv\Scripts\python.exe api_ingestion\load_snowflake.py --env dev --all-sources
. .\scripts\load_env.ps1; cd dbt; ..\.venv\Scripts\dbt.exe build
```
The Python scripts read `.env` themselves. For dbt, `load_env.ps1` loads it into the PowerShell session first.

## Storage note
Raw JSON lives in git for now (each products batch is about 0.5 MB, so daily runs stay small for a long time).
When it grows, move `envs/<env>/lake` to object storage (for example Cloudflare R2's free tier or an S3 bucket): only `lake.root` in `config/env/*.json` and the `PUT` source change.
