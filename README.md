# CDEBite Unified Data Platform

[![CI](https://github.com/Abduls100/cde_capstone_project/actions/workflows/ci.yml/badge.svg)](https://github.com/Abduls100/cde_capstone_project/actions/workflows/ci.yml)

CDEBite's data sits in a Postgres database, an S3 bucket of telemetry files and several Google Sheets. This project brings them into one tested warehouse so stakeholders can make decisions with the full picture. The primary users of the mart layer are currently **BI developers and data analysts**.

<!-- TODO(your voice): 2-3 sentences. Which design decision are you proudest of, and what would you change? -->

---

## Architecture

> **Architecture figure: placeholder**

<!-- Save the figure as docs/architecture.png, then uncomment the next line and delete the placeholder above.
![CDEBite architecture](docs/architecture.png)
-->

```text
Supabase (Postgres) ─┐
Source S3 telemetry ─┼─► S3 data lake ─► Redshift "raw" ─► dbt: staging ─► intermediate ─► marts
Google Sheets ───────┘    (Parquet)        (COPY)
        orchestrated by Airflow · provisioned by Terraform · checked and shipped by GitHub Actions
```

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 3.3.2 (Docker Compose, CeleryExecutor) |
| Data lake | Amazon S3, Parquet |
| Warehouse | Amazon Redshift Serverless (4 RPU) |
| Transformation and tests | dbt Core 1.12.8, dbt-redshift 1.11.2 |
| Infrastructure | Terraform (AWS provider 6.x), state in S3 |
| Secrets | SSM Parameter Store, Secrets Manager |
| CI/CD | GitHub Actions, GitHub Container Registry |

### Where to find each capability

| Capability | Location |
|---|---|
| Ingestion (database, object storage, spreadsheets) | `airflow/dags/`, `airflow/utilities/` |
| Warehouse loading | `airflow/utilities/redshift/` |
| Modelling and data tests | `cdebite_dbt/` |
| Orchestration, retries, failure alerts | `airflow/dags/`, `airflow/utilities/alerts.py`, `airflow/utilities/assets.py` |
| Infrastructure as code | `infra/platform/` |
| Unit tests, linting | `tests/`, `ruff.toml` |
| CI and CD | `.github/workflows/` |
| Container image | `Dockerfile` |

---

## Pipelines

Two DAGs, written in the classic `with DAG(...)` style with operators. Each DAG file only declares tasks and their order; the work lives in `airflow/utilities/`.

| DAG | Starts | Tasks |
|---|---|---|
| `cdebite_ingestion` | daily, 00:00 UTC | 6 Supabase table exports, 2 telemetry copies, 1 task per spreadsheet, then `all_sources_landed` |
| `s3_to_redshift_raw` | when `cdebite_ingestion` succeeds | Create `raw` schema and load log → load 12 raw tables → `dbt build` |

```text
cdebite_ingestion                                     s3_to_redshift_raw
  supabase/export_<table>       x6 ─┐                   create_raw_schema
  s3_telemetry/copy_<folder>    x2 ─┼─► all_sources ──►   create_load_log
  google_sheets/load_sheet_<n>  x4 ─┘    _landed          load_raw_tables/load_<table> x12
                                   (updates asset)        dbt_build
```

| Source | How each run loads it |
|---|---|
| Supabase | Full copy of each table into `raw/supabase/<table>/dt=YYYY-MM-DD/`; a rerun on the same day overwrites |
| Source S3 | Only files that are new or changed since the last copy (incremental) |
| Google Sheets | One Parquet file per tab, all values kept as text |

**How the two DAGs connect.** The three sources run in parallel, so one failing source does not stop the others. `all_sources_landed` runs only if all of them succeeded; it then updates the Airflow Asset `cdebite_raw_layer`, and that update starts `s3_to_redshift_raw`. A failed source therefore blocks the warehouse load instead of loading a mix of new and stale data.

**Operators used.** `RedshiftDataOperator` (AWS provider) runs the plain SQL setup steps. `PythonOperator` runs the steps that need custom logic: a consistent read of each Postgres table with explicit Parquet types, the incremental telemetry copy, reading Sheets, building raw tables from the Parquet schema, and running dbt with a password fetched at run time. `EmptyOperator` is the join.

**Retries and alerts.** Every task retries 3 times with growing waits (2, 4, 8 minutes; `dbt_build` once). After the last retry, `utilities.alerts.notify_failure` logs the error and emails it if SMTP is configured.

## Data model

| Layer | Schema | Materialisation | Contents |
|---|---|---|---|
| Raw | `"raw"` | tables | Loaded as received, 12 sources |
| Staging | `staging` | views | 12 models: typing, cleaning, deduplication; no business logic |
| Intermediate | `intermediate` | views | Payment deduplication, order timings, contract matching, courier cost |
| Marts | `marts` | tables | The models analysts query |

| Mart | Grain |
|---|---|
| `fct_orders` | one row per order: timings, delay cause, payment, commission, margin |
| `mart_delivery_performance` | order date × city × cuisine × hour |
| `dim_users`, `dim_restaurants`, `dim_couriers` | one row per entity |

Telemetry (`app_events`, `driver_gps_pings`) is loaded and staged but not yet used by any mart.

**Business rules** (configurable in `cdebite_dbt/dbt_project.yml`):

- An order is late when delivery takes more than 45 minutes from placement.
- Peak hours are 12, 13, 19, 20 and 21.
- `contribution_margin = commission + delivery fee − discount − approved refunds − courier cost` (delivered orders only).
- Courier cost is shift pay spread evenly over the orders picked up in that shift.
- `margin_is_complete` is true only when both a commission contract and a courier shift matched. **Filter on it before reporting margin.**

---

## Design choices

| Decision | Why | Trade-off |
|---|---|---|
| **ELT with a raw layer in S3** | Source data is kept as received, so models can be rebuilt without re-extracting | Data is stored twice |
| **Parquet** | Typed, columnar, loads directly with `COPY` | Not human-readable |
| **Redshift Serverless** | Same AWS stack as the lake; I wanted Redshift experience | Cost needs active guarding |
| **Airflow on Docker Compose, locally** | Low cost, and the project allows it | Runs only while the laptop is on |
| **Loader uses the Redshift Data API** | Needs only `boto3`, already in the image | Asynchronous; statements are polled |
| **Snapshot reload for database and sheets** | Small data; `delete` + `COPY` in one transaction is simple and idempotent | Cost grows with table size |
| **Incremental load for telemetry** | A load log (`raw._load_log`: key + ETag) skips loaded files | A changed file is appended again; staging deduplicates by ID |
| **Schema drift fails the load** | Parquet `COPY` maps by position, so silent drift could corrupt data | Needs a manual fix |
| **One repeatable-read snapshot of Postgres** | All six tables reflect the same moment | No history of row changes beyond daily snapshots |
| **dbt in its own virtualenv** | Avoids dependency clashes with Airflow | Larger image |
| **Public Redshift endpoint limited to one IP (`/32`)** | The laptop must reach it without a VPN or NAT | Re-apply Terraform when your IP changes. Not a production pattern |

---

## Repository structure

```text
.
├── airflow/
│   ├── dags/
│   │   ├── ingestion_dag.py      # cdebite_ingestion: all sources -> S3
│   │   └── s3_to_redshift_dag.py # S3 -> Redshift raw -> dbt build
│   └── utilities/            # the logic the tasks call
│       ├── aws.py            # AWS clients via Airflow connections
│       ├── alerts.py         # failure emails
│       ├── assets.py         # the Asset that links the two DAGs
│       ├── supabase/         # config.py + ingestion.py
│       ├── s3/               # config.py + ingestion.py
│       ├── google_sheets/    # config.py + ingestion.py
│       ├── redshift/         # config.py + loader.py
│       └── dbt/              # runner.py
├── cdebite_dbt/              # models/, macros/, tests/, profiles.yml
├── ci/                       # small messy dataset for dbt CI (Postgres)
├── infra/platform/           # Terraform: S3, IAM, Redshift, budget
├── tests/                    # pytest unit tests
├── .github/workflows/        # ci.yml, cd.yml
├── Dockerfile
└── docker-compose.yaml
```

Convention: **DAG files hold no business logic.** Each source has a `config.py` (names, tables, paths) and a module with the functions the tasks call. A DAG file reads top to bottom: settings, then one block per step, then the order of the steps.

---

## Replicating the project

The source systems are private to CDEBite, so you bring your own. Expect AWS charges.

### 1. Prerequisites

- AWS account with admin access for Terraform, and the AWS CLI
- Terraform 1.10 or later
- Docker with Compose, at least 4 GB of memory
- Python 3.12 (for local tests)
- A Google Cloud project with the Sheets API enabled
- A Postgres database (Supabase works) and an S3 bucket holding the telemetry files

```bash
git clone https://github.com/Abduls100/cde_capstone_project.git
cd cde_capstone_project
```

### 2. Point the code at your sources

| Setting | File | What to change |
|---|---|---|
| Database schema, tables, SSM parameter name | `airflow/utilities/supabase/config.py` | `SCHEMA`, `TABLES`, `SSM_PARAMETER` |
| Telemetry bucket and prefixes | `airflow/utilities/s3/config.py` | `SOURCE_BUCKET`, `SOURCE_PREFIXES` |
| Sheet folder names | `airflow/utilities/redshift/config.py` | `SHEET_TABLES`, `SHEET_FOLDERS` |
| Terraform state bucket | `infra/platform/backend.tf` | `bucket` (names are globally unique) |
| Region | `infra/platform/`, `.env` | This guide assumes `eu-central-1` |

**Data contract:** the dbt models expect the tables and columns in `ci/raw_ddl.sql`. If yours differ, change the staging models.

**Sheet IDs:** `GOOGLE_SHEET_IDS` must be set when Airflow reads the DAG file. If it is empty, the Airflow UI shows `ingestion_dag.py` as broken.

**Sheet naming:** a spreadsheet's title, lower-cased with underscores, must equal its raw table name (or be mapped in `SHEET_FOLDERS`). All tabs in a spreadsheet must share the same columns.

### 3. Prepare secrets

**Source AWS account:** store the database credentials in SSM as a `SecureString` with this shape, under the name in `SSM_PARAMETER`:

```json
{"host": "...", "database_name": "...", "username": "...", "password": "..."}
```

Create an IAM user there that can read that parameter and list and read the telemetry bucket.

**Google:** create a service account, download its key, and share each spreadsheet with the service account's email (Viewer). Store the key in your **destination** account, outside Terraform so it never enters state:

```bash
aws ssm put-parameter --region eu-central-1 --type SecureString \
  --name /cdebite/google/service_account --value file://key.json
rm key.json
```

### 4. Provision infrastructure

```bash
aws s3api create-bucket --bucket <your-state-bucket> --region eu-central-1 \
  --create-bucket-configuration LocationConstraint=eu-central-1
aws s3api put-bucket-versioning --bucket <your-state-bucket> \
  --versioning-configuration Status=Enabled

cat > infra/platform/terraform.tfvars <<'VARS'
my_ip             = "<your public IPv4>"   # curl -4 https://checkip.amazonaws.com
alert_email       = "<email for budget alerts>"
cdebite-data-lake = "<your globally unique lake bucket name>"
VARS

terraform -chdir=infra/platform init
terraform -chdir=infra/platform plan -out=tfplan    # read it before applying
terraform -chdir=infra/platform apply tfplan
terraform -chdir=infra/platform output
```

Then create an access key for the IAM user `cde-pipeline-caller` in the AWS console.

Cost guards: a daily limit of 4 RPU-hours (about one active hour at 4 RPU, after which queries stop) and a USD 20 monthly budget alert.

### 5. Create `.env` in the repository root

It is git-ignored. Never commit it. Keep the single quotes around JSON values.

```bash
AIRFLOW_UID=<output of: id -u>
FERNET_KEY=<output of: openssl rand -base64 32 | tr '+/' '-_'>

S3_BUCKET_NAME=<your lake bucket>
AIRFLOW_CONN_AWS_SOURCE='{"conn_type":"aws","login":"<key id>","password":"<secret>","extra":{"region_name":"<source region>"}}'
AIRFLOW_CONN_AWS_DEST='{"conn_type":"aws","login":"<caller key id>","password":"<caller secret>","extra":{"role_arn":"<pipeline_role_arn>","region_name":"eu-central-1"}}'
GOOGLE_SHEET_IDS=<id1>,<id2>,<id3>,<id4>

REDSHIFT_HOST=<terraform output redshift_host>
REDSHIFT_SECRET_ARN=<terraform output redshift_admin_secret_arn>
REDSHIFT_COPY_ROLE_ARN=<terraform output redshift_copy_role_arn>

# Failure emails (optional). For Gmail use an app password.
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=<you@gmail.com>
SMTP_PASSWORD=<16-character app password>
ALERT_EMAIL_TO=<recipient>
```

### 6. Run it

```bash
docker compose up -d --build
docker compose ps        # wait until services are healthy
```

Open <http://localhost:8080> (default login `airflow` / `airflow`, for local use only).

1. Unpause **both** DAGs (new DAGs start paused).
2. Trigger `cdebite_ingestion`. When it succeeds, `s3_to_redshift_raw` starts by itself.

If a source fails, fix it and clear the failed task; once the rest of the run succeeds, the warehouse load starts.

A successful run ends with `dbt build` reporting `ERROR=0`. Data-quality warnings are expected.

Stop with `docker compose down`. Adding `-v` deletes Airflow's metadata database.

### 7. Verify

In the Redshift query editor (`raw` is a reserved word, so quote it):

```sql
select count(*) from "raw".orders;
select count(*), sum(case when margin_is_complete then 1 else 0 end) from marts.fct_orders;
```

---

## Development

**Lint and unit tests** (same commands as CI):

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-ci.txt
ruff check . && ruff format --check . && pytest -q
```

**dbt against a throwaway Postgres** (no AWS needed; needs `psql`; use a separate virtualenv for dbt):

```bash
pip install "dbt-core==1.12.8" "dbt-postgres==1.11.0"
docker run -d --name ci-pg -e POSTGRES_PASSWORD=ci -e POSTGRES_DB=ci -p 5433:5432 postgres:16
sleep 5
PGPASSWORD=ci psql -h 127.0.0.1 -p 5433 -U postgres ci -v ON_ERROR_STOP=1 -q \
  -f ci/raw_ddl.sql -f ci/seed_data.sql
CI_PG_PORT=5433 CI_PG_PASSWORD=ci DBT_PROFILES_DIR=$PWD/cdebite_dbt \
  dbt build --target ci --project-dir cdebite_dbt
docker rm -f ci-pg
```

**dbt against Redshift** (needs an AWS session with admin rights):

```bash
pip install "dbt-core==1.12.8" "dbt-redshift==1.11.2"
cd cdebite_dbt && source ./dbt_env.sh && dbt build
```

## CI/CD

- **CI** (every push and pull request), three jobs:
  - `lint-and-test`: ruff and unit tests, without Airflow installed.
  - `dag-integrity`: installs Airflow 3.3.2 (the image's version) and checks that both DAGs import, that every source feeds the join, that the warehouse DAG runs on the ingestion DAG's asset, and that every task has the failure alert.
  - `dbt-ci`: `dbt build` on Postgres with a small messy dataset. It does not validate Redshift-specific SQL.
- **CD** (push to `main` or manual): builds the Airflow image with DAGs, utilities and the dbt project, and pushes `ghcr.io/abduls100/cde_capstone_project/airflow` tagged `latest` and with the commit SHA. It publishes the image; it does not deploy it.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Redshift connection times out | Your public IP changed. Update `my_ip`, then plan and apply |
| `REDSHIFT_HOST` not set | Add it to the root `.env`, then `docker compose up -d` |
| Queries stop partway through the day | Daily usage limit reached |
| `columns differ from the files` | `drop table "raw".<table> cascade`, then rerun. For telemetry also `delete from "raw"._load_log where table_name = '<table>'` |
| `No Parquet files under ...` for a sheet | Folder name does not match; see `SHEET_FOLDERS` |
| `ingestion_dag.py` broken: `GOOGLE_SHEET_IDS is empty` | Set it in `.env`, then `docker compose up -d` |
| `s3_to_redshift_raw` never starts | It waits for a fully successful `cdebite_ingestion` run; check for failed tasks there, and that both DAGs are unpaused |

---

## Known limitations

As of 22 Dec 2026; fixes are planned for a later stage.

- **Margin is overstated for most orders.** Only 1,535 of 12,402 delivered orders (12.4%) matched a courier shift, so the rest carry no courier cost. Cause not yet diagnosed.
- **1,357 spreadsheet rows fail to parse** (1,104 courier shifts, 253 refunds). The test warns and does not block.
- **Unverified rules:** refunds are deducted only when their status is `approved`, and the peak bonus is assumed to apply to orders picked up in peak hours.
- **Supabase tables are read one task at a time**, so a busy source could change between two tables' exports (for example orders newer than their items). The CDEBite source is a static dataset, so this does not occur here.
- **Alerts cover task failures only**, not a stopped scheduler or a DAG that fails to parse.
- **Single environment**, local orchestration, admin database user for loads and dbt.

## Roadmap

- Fix the sheet parsing and shift matching
- Deploy Airflow to EC2
- Incremental database extraction and dbt models
- Telemetry-based marts
