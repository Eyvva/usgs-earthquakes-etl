#!/usr/bin/env bash
# Выполняет SQL-файл (или stdin) в хранилище: scripts/psql.sh sql/checks/layers.sql
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T dwh sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -P pager=off' < "${1:-/dev/stdin}"
