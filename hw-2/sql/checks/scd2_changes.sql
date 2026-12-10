-- Что изменил снимок v2 за 2026-10-02: обновления (новая версия + закрытие старой), опоздавшая запись, удаление
SELECT event_id, to_char(valid_from, 'YYYY-MM-DD HH24:MI:SS') AS valid_from,
       to_char(valid_to, 'YYYY-MM-DD HH24:MI:SS') AS valid_to, is_current,
       change_type, is_deleted, magnitude, review_status, batch_id
FROM ods.earthquakes_scd2
WHERE event_id IN (SELECT event_id FROM ods.earthquakes_scd2 GROUP BY event_id HAVING count(*) > 1)
   OR event_id IN (SELECT event_id FROM ods.earthquakes WHERE batch_id = 'v2:2026-10-02')
ORDER BY event_id, valid_from;
