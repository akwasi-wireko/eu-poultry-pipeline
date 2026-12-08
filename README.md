# EU Poultry Price Pipeline

An idempotent batch ETL pipeline that extracts weekly poultry prices from the European Commission Agri-food Data Portal API, validates them against a strict Silver data contract with schema-drift detection, computes Gold forecasting and EU benchmark features with Polars, and loads both layers transactionally into SQLite (locally) or Supabase PostgreSQL (in production), orchestrated by Prefect 3 and deployed via GitHub Actions.

## Data Source

- **What it collects:** Weekly poultry prices (such as `Whole broiler (65%)`, `Breast Fillet`, and `Legs`) reported across EU Member States.
- **Provider:** European Commission (DG AGRI) Agri-food Data Portal API (`https://api.tech.ec.europa.eu/agrifood/api/poultry/prices`).
- **Access & terms:** Public REST JSON API, no API key required; free for commercial and non-commercial use under European Commission open data terms.
- **Cadence:** Weekly reporting with occasional revisions to recent weeks; the pipeline re-reads a 21-day overlap before the stored watermark on every incremental run (`365` days on the initial load).

## Architecture & Medallion Layers

```text
EU Agri-food API ──► Bronze (Raw JSON) ──► Silver (Validated Table) ──► Gold (Feature Table)
                      data/bronze/          poultry_prices               poultry_features
```

| Layer | Module | Storage | Responsibility |
| --- | --- | --- | --- |
| **Bronze** | `extract.py` | `data/bronze/poultry_prices/ingest_date=YYYY-MM-DD/member_state=<SCOPE>/<uuid>.json` | Saves the untouched JSON response alongside `_source`, `_member_state`, `_record_count`, and UTC `_ingested_at`. Retries transient network, `429`, and `5xx` errors (`TemporarySourceError`) 3 times with `[5, 30, 60]`s delays; treats `404` (empty filter match) as `[]`. |
| **Silver** | `validate.py` | `poultry_prices` (SQLite / PostgreSQL) | Maps and casts raw fields with Polars, logs warnings on unexpected upstream fields (`unexpected_fields`), collapses duplicate cross-year boundary week echoes (week `52`/`53` vs. ISO week `1`) to week `1`, and rejects the entire batch if any row fails a contract rule. |
| **Gold** | `transform.py` & `load.py` | `poultry_features` (SQLite / PostgreSQL) | Rebuilds time-series lags, rolling averages, and cross-EU weekly price spreads from the full stored Silver history, committing Silver and Gold upserts together in a single database transaction. |

### Data Contract & Tables

Both `poultry_prices` (Silver) and `poultry_features` (Gold) enforce the same 5-column composite primary key:
`(member_state_code, product_name, price_type, begin_date, end_date)`

**Silver (`poultry_prices`) columns & rules:**
- Columns: `member_state_code` (`TEXT`), `member_state_name` (`TEXT`), `begin_date` (`DATE`), `end_date` (`DATE`), `price_eur` (`DOUBLE PRECISION`), `unit` (`TEXT`), `week_number` (`BIGINT`), `product_name` (`TEXT`), `price_type` (`TEXT`), `loaded_at` (`TIMESTAMP`).
- Contract rules: no `NULL` or unparseable values; 2-letter uppercase ISO `member_state_code`; `begin_date <= end_date`; `price_eur > 0`; `week_number` between `1` and `53`; non-empty `product_name`; `price_type` in `Selling price`, `Retail buying prices`, or `Non-retail buying prices`; no duplicate composite keys.

**Gold (`poultry_features`) computed features:**
- `price_lag_1w_eur`: Previous reported row's price within each `(member_state_code, product_name, price_type)` series.
- `price_change_1w_eur`: Week-over-week price difference (`price_eur - price_lag_1w_eur`).
- `price_4w_avg_eur`: 4-week rolling mean price within each `(member_state_code, product_name, price_type)` series.
- `eu_avg_price_eur`: Unweighted weekly mean price across all stored EU Member States for the same product, price type, and dates.
- `eu_price_spread_eur`: Country price minus `eu_avg_price_eur`.
- `eu_price_spread_pct`: Percentage premium or discount versus `eu_avg_price_eur`.

## Project Structure

```text
eu-poultry-pipeline/
├── .env.example                    # Example environment overrides for local runs
├── .github/workflows/ci.yml        # Lint, format, test, dependency audit & Prefect Cloud deploy
├── docs/                           # Pipeline plan (plan.md) & CLI cheat sheet
├── drafts/                         # Initial design notes & exploration notebooks
├── prefect.yaml                    # Prefect Cloud Managed work pool deployment specification
├── pyproject.toml                  # Project metadata, dependencies & `eu-poultry-pipeline` CLI
├── src/eu_poultry_pipeline/
│   ├── config.py                   # Environment-backed settings & safe local defaults
│   ├── extract.py                  # HTTP client, TemporarySourceError & Bronze writer
│   ├── validate.py                 # Silver contract validation & schema-drift detection
│   ├── transform.py                # Polars window features for Gold
│   ├── load.py                     # Transactional SQLite / PostgreSQL upserts & watermarks
│   ├── flow.py                     # Prefect 3 flow, tasks & CLI entrypoint
│   ├── hello.py                    # Lab 3 starter flow
│   └── plan_sketch.py              # Early smoke flow (`eu-poultry-hello` deployment)
└── tests/                          # Offline pytest suite (conftest, extract, validate, transform, load, flow)
```

## Quickstart (Local Setup)

**Prerequisites:** Python 3.12+ and [`uv`](https://docs.astral.sh/uv/). No API key or `.env` file is needed for local SQLite runs.

1. **Clone the repository and install dependencies:**
   ```sh
   git clone [https://github.com/akwasi-wireko/eu-poultry-pipeline.git](https://github.com/akwasi-wireko/eu-poultry-pipeline.git)
   cd eu-poultry-pipeline
   cp .env.example .env
   uv sync
   ```

2. **Start a local Prefect server in Terminal 1:**
   ```sh
   uv run prefect config set PREFECT_API_URL="[http://127.0.0.1:4200/api](http://127.0.0.1:4200/api)"
   uv run prefect server start
   ```
   *(If you already have a `local` Prefect profile configured, run `uv run prefect profile use local` before `uv run prefect server start`.)*

3. **Run the pipeline in Terminal 2:**
   ```sh
   # First load (365 days) or incremental catch-up (21-day overlap) across all Member States
   uv run eu-poultry-pipeline

   # Backfill a specific 1-week range for selected Member States
   uv run eu-poultry-pipeline --start 2025-01-06 --end 2025-01-12 --member-states ES FR IT NL PL
   ```
   Running the same command twice leaves the `poultry_prices` and `poultry_features` row counts unchanged in `data/pipeline.sqlite3`.

4. **Optional environment overrides (`.env`):**
   | Variable | Default | Purpose |
   | --- | --- | --- |
   | `DATABASE_URL` | `data/pipeline.sqlite3` | Local SQLite path or `postgresql://...` URI |
   | `BRONZE_DIR` | `data/bronze` | Directory for raw Bronze JSON files |
   | `POULTRY_API_URL` | `https://api.tech.ec.europa.eu/agrifood/api/poultry/prices` | Upstream API endpoint |
   | `HTTP_TIMEOUT` | `30.0` | HTTP request timeout in seconds |

5. **Run code quality, tests, and security audit (offline):**
   ```sh
   uv run ruff check .
   uv run ruff format --check .
   uv run pytest
   uv audit --locked --preview-features audit
   ```

## Runbook

**What it does:** loads weekly EU poultry selling prices (`ES`, `FR`, `IT`, `NL`, `PL` in production; all Member States by default locally) from the European Commission Agri-food Data Portal API into Supabase (`poultry_prices` for Silver, `poultry_features` for Gold), re-reading a 21-day overlap before the watermark to catch revised reports.
**Schedule:** every day at 06:30 UTC, Prefect Cloud deployment `poultry-pipeline/daily-eu-poultry-prices` on work pool `my-managed-pool`.
**Releases:** open and merge a pull request from `dev` into `main`; GitHub Actions runs checks (`ruff`, `pytest`, `uv audit`) and deploys the tested commit to Prefect Cloud.

| Task | How |
| --- | --- |
| See recent runs and logs | Prefect Cloud → **Runs**, filter by `poultry-pipeline` |
| Run now (cloud) | `uv run prefect profile use cloud` then `uv run prefect deployment run 'poultry-pipeline/daily-eu-poultry-prices'` |
| Backfill a date range (cloud) | `uv run prefect deployment run 'poultry-pipeline/daily-eu-poultry-prices' -p start=YYYY-MM-DD -p end=YYYY-MM-DD` |
| Pause the schedule | Toggle the schedule off on the deployment page in Prefect Cloud, or run `uv run prefect deployment schedule pause 'poultry-pipeline/daily-eu-poultry-prices' SCHEDULE_ID` (find `SCHEDULE_ID` with `uv run prefect deployment schedule ls 'poultry-pipeline/daily-eu-poultry-prices'`) |
| Rotate the database password | Change the password in Supabase, then update the `eu-poultry-pipeline-database` Secret block in Prefect Cloud with the new Session pooler URI (`?sslmode=require`). No code change needed |
| Run locally (SQLite) | `uv sync`, point at a local Prefect server (`uv run prefect profile use local` and `uv run prefect server start`), then run `uv run eu-poultry-pipeline` (or backfill with `uv run eu-poultry-pipeline --start YYYY-MM-DD --end YYYY-MM-DD --member-states ES FR IT NL PL`) |

**Common failures**

| Error in the logs | Meaning | Action |
| --- | --- | --- |
| `TemporarySourceError` after 3 retries | The EU Agri-food API timed out, rate-limited (`429`), or returned `5xx` | Nothing; the next scheduled run catches up automatically from the stored watermark |
| `Schema drift: the source sent new fields …` (warning) | The API added fields not listed in `FIELDS` | Run still succeeds; inspect a local Bronze file or API docs and update `validate.py` in a PR if you want the new field |
| `ValueError: … missing fields: …` or broken contract rule | The source renamed/removed a required field or sent a row that broke a Silver rule | Silver and Gold stay untouched; inspect Bronze/API docs, update the contract in `validate.py`, and release via a PR |
| `password authentication failed` | The Supabase database credential changed or wasn't percent-encoded | Update the `eu-poultry-pipeline-database` Secret block in Prefect Cloud |

**Known limitations:** `price_lag_1w_eur`, `price_change_1w_eur`, and `price_4w_avg_eur` count stored rows rather than calendar weeks, so if a Member State skips a weekly report, lags and 4-week averages span the gap. `eu_avg_price_eur` is an unweighted mean across only the countries stored in `poultry_prices` for that week (`ES`, `FR`, `IT`, `NL`, `PL` in production). Bronze JSON files aren't kept in production (`write_bronze: false`) because Prefect Managed containers use ephemeral disks.