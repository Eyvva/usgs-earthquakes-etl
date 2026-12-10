-- Журнал запусков: что изменил каждый запуск
SELECT run_id, batch_id, stg_rows, rejected_rows,
       ods_inserted AS ins, ods_updated AS upd, ods_deleted AS del, ods_restored AS rst,
       ods_total, ods_active, history_versions AS hist_versions, history_current AS hist_current
FROM meta.batch_runs ORDER BY finished_at;
