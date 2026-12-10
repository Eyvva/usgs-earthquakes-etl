-- Сводка по слоям: число строк и уникальность ключей
\echo '== STG: пакеты'
SELECT batch_id, status, record_count, api_reported_count, load_attempts,
       to_char(source_generated_at, 'YYYY-MM-DD HH24:MI') AS snapshot_at
FROM stg.load_batches ORDER BY window_start, source_generated_at;

\echo '== STG: строки по пакетам и уникальность (batch_id, event_id)'
SELECT batch_id, count(*) AS rows, count(DISTINCT event_id) AS distinct_event_ids
FROM stg.usgs_events_raw GROUP BY batch_id ORDER BY batch_id;

\echo '== ODS: строки, уникальность event_id, состояние'
SELECT count(*) AS rows, count(DISTINCT event_id) AS distinct_event_ids,
       count(*) FILTER (WHERE NOT is_deleted) AS active, count(*) FILTER (WHERE is_deleted) AS deleted
FROM ods.earthquakes;

\echo '== ODS: карантин по пакетам и причинам'
SELECT batch_id, reject_reason, count(*) AS rows
FROM ods.earthquakes_rejected GROUP BY 1, 2 ORDER BY 1, 2;

\echo '== История SCD2: версии, актуальные версии, ключи с >1 актуальной версией'
SELECT count(*) AS versions, count(*) FILTER (WHERE is_current) AS current_versions,
       count(DISTINCT event_id) AS entities,
       (SELECT count(*) FROM (SELECT event_id FROM ods.earthquakes_scd2 WHERE is_current
                              GROUP BY event_id HAVING count(*) > 1) x) AS keys_with_many_current
FROM ods.earthquakes_scd2;

\echo '== Прогресс инкремента (водяной знак)'
SELECT pipeline, last_window_end, last_batch_id, last_generated_at FROM meta.load_watermark;
