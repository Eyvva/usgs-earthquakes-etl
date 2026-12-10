#!/usr/bin/env bash
# Запускает DAG с параметрами и ждёт окончания.
# Пример: scripts/run_dag.sh run01 '{"source":"file","snapshot":"v1","date":"2026-10-01"}'
set -euo pipefail
cd "$(dirname "$0")/.."
RUN_ID="$1"; CONF="$2"; DAG=usgs_earthquakes_dwh

docker compose exec -T airflow-scheduler airflow dags unpause "$DAG" >/dev/null
docker compose exec -T airflow-scheduler airflow dags trigger "$DAG" --run-id "$RUN_ID" --conf "$CONF" >/dev/null
echo "triggered $RUN_ID conf=$CONF"
while true; do
  STATE=$(docker compose exec -T airflow-scheduler airflow dags list-runs -d "$DAG" -o plain 2>/dev/null \
    | awk -v r="$RUN_ID" '$2 == r {print $3}')
  case "$STATE" in
    success|failed) break ;;
  esac
  sleep 5
done
echo "run $RUN_ID: $STATE"
docker compose exec -T airflow-scheduler airflow tasks states-for-dag-run "$DAG" "$RUN_ID" -o plain 2>/dev/null \
  | awk '{print "  " $3 "\t" $4}'
