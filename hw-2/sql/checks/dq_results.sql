-- Результаты проверок качества STG по запускам
SELECT run_id, batch_id, check_name, severity, failed_rows, passed
FROM meta.dq_results ORDER BY checked_at, check_name;
