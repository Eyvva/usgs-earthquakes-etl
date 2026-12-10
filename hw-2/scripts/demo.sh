#!/usr/bin/env bash
# Полный сценарий демонстрации на фиксированных снимках из sample_data/usgs.
# Результаты каждого шага пишутся в evidence/. Запускать на чистом стеке (docker compose down -v && up).
set -uo pipefail
cd "$(dirname "$0")/.."
OUT=evidence
mkdir -p "$OUT/task_logs"

step() {  # step <NN_name> <run_id> <conf>
  local name="$1" run_id="$2" conf="$3" file="$OUT/$1.txt"
  {
    echo "# $name"
    echo "# run_id: $run_id"
    echo "# conf:   $conf"
    echo
    scripts/run_dag.sh "$run_id" "$conf"
    echo
    echo "# Состояние слоёв после запуска (sql/checks/layers.sql)"
    scripts/psql.sh sql/checks/layers.sql
  } 2>&1 | tee "$file"
}

step 01_initial_v1_2026-10-01   run01_v1_2026-10-01        '{"source":"file","snapshot":"v1","date":"2026-10-01"}'
step 02_increment_v1_2026-10-02 run02_v1_2026-10-02        '{"source":"file","snapshot":"v1","date":"2026-10-02"}'
step 03_repeat_v1_2026-10-02    run03_repeat_v1_2026-10-02 '{"source":"file","snapshot":"v1","date":"2026-10-02"}'
step 04_increment_v1_2026-10-03 run04_v1_2026-10-03        '{"source":"file","snapshot":"v1","date":"2026-10-03"}'
step 05_quarantine_v1_2026-10-04 run05_v1_2026-10-04       '{"source":"file","snapshot":"v1","date":"2026-10-04"}'
step 06_changes_v2_2026-10-02   run06_v2_2026-10-02        '{"source":"file","snapshot":"v2","date":"2026-10-02"}'
step 07_repeat_v2_2026-10-02    run07_repeat_v2_2026-10-02 '{"source":"file","snapshot":"v2","date":"2026-10-02"}'
step 08_replay_old_v1_2026-10-02 run08_replay_v1_2026-10-02 '{"source":"file","snapshot":"v1","date":"2026-10-02"}'
step 09_dq_fail_duplicate_id    run09_broken_dup_2026-10-04 '{"source":"file","snapshot":"broken_dup","date":"2026-10-04"}'
step 10_dq_fail_reject_share    run10_broken_values_2026-10-04 '{"source":"file","snapshot":"broken_values","date":"2026-10-04"}'

for q in batch_runs scd2_changes dq_results; do
  scripts/psql.sh "sql/checks/$q.sql" > "$OUT/summary_$q.txt" 2>&1
done

# Логи ключевых задач (последняя попытка)
for dir in logs/dag_id=usgs_earthquakes_dwh/run_id=*/task_id=*; do
  run=$(basename "$(dirname "$dir")"); run=${run#run_id=}; task=${dir##*task_id=}
  case "$run:$task" in
    run01*:*|run06*:dbt_build_ods|run06*:dbt_build_history|run06*:finalize_batch|run07*:finalize_batch|\
    run09*:check_stg_quality|run10*:dbt_build_quarantine|run05*:dbt_build_quarantine)
      last=$(ls "$dir" | sort -V | tail -1)
      sed -E -e 's/^\[[^]]+\] \{[^}]+\} //' -e $'s/\x1b\\[[0-9;]*m//g' "$dir/$last" > "$OUT/task_logs/${run}__${task}.log" ;;
  esac
done
echo "Evidence written to $OUT/"
