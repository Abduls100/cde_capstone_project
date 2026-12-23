#!/usr/bin/env bash
# Local/CI smoke test: load a tiny messy raw dataset into Postgres, then `dbt build`.
set -euo pipefail
cd "$(dirname "$0")/.."
export DBT_TARGET=ci DBT_PROFILES_DIR="$PWD/dbt"
psql "postgresql://${CI_PG_USER:-postgres}@${CI_PG_HOST:-127.0.0.1}:${CI_PG_PORT:-5432}/${CI_PG_DB:-ci}" -v ON_ERROR_STOP=1 -q -f ci/raw_ddl.sql -f ci/seed_data.sql
cd dbt && dbt build --target ci
