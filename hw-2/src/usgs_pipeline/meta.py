"""Finalize a batch: per-run metrics, batch status and incremental watermark."""

import logging

log = logging.getLogger(__name__)

METRICS_SQL = """
SELECT
    (SELECT count(*) FROM stg.usgs_events_raw WHERE batch_id = %(batch_id)s)                       AS stg_rows,
    (SELECT count(*) FROM ods.earthquakes_rejected WHERE batch_id = %(batch_id)s)                  AS rejected_rows,
    (SELECT count(*) FROM ods.earthquakes WHERE dwh_loaded_at >= %(since)s AND change_type = 'insert')  AS ods_inserted,
    (SELECT count(*) FROM ods.earthquakes WHERE dwh_loaded_at >= %(since)s AND change_type = 'update')  AS ods_updated,
    (SELECT count(*) FROM ods.earthquakes WHERE dwh_loaded_at >= %(since)s AND change_type = 'delete')  AS ods_deleted,
    (SELECT count(*) FROM ods.earthquakes WHERE dwh_loaded_at >= %(since)s AND change_type = 'restore') AS ods_restored,
    (SELECT count(*) FROM ods.earthquakes)                                                         AS ods_total,
    (SELECT count(*) FROM ods.earthquakes WHERE NOT is_deleted)                                    AS ods_active,
    (SELECT count(*) FROM ods.earthquakes_history)                                                 AS history_versions,
    (SELECT count(*) FROM ods.earthquakes_history WHERE dbt_valid_to IS NULL)                      AS history_current
"""


def finalize_batch(conn, batch, run_id, since, pipeline):
    with conn, conn.cursor() as cur:
        cur.execute(METRICS_SQL, {"batch_id": batch["batch_id"], "since": since})
        names = [c.name for c in cur.description]
        metrics = dict(zip(names, cur.fetchone()))
        cur.execute(
            f"""INSERT INTO meta.batch_runs (run_id, batch_id, {", ".join(names)})
                VALUES (%(run_id)s, %(batch_id)s, {", ".join(f"%({n})s" for n in names)})
                ON CONFLICT (run_id, batch_id) DO UPDATE SET finished_at = now(),
                {", ".join(f"{n} = EXCLUDED.{n}" for n in names)}""",
            {**metrics, "run_id": run_id, "batch_id": batch["batch_id"]},
        )
        cur.execute("UPDATE stg.load_batches SET status = 'loaded' WHERE batch_id = %s", (batch["batch_id"],))
        # Водяной знак только растёт: повтор старого окна не откатывает прогресс назад
        cur.execute(
            """INSERT INTO meta.load_watermark AS w (pipeline, last_window_end, last_batch_id, last_generated_at)
               SELECT %s, b.window_end, b.batch_id, b.source_generated_at
                 FROM stg.load_batches b WHERE b.batch_id = %s
               ON CONFLICT (pipeline) DO UPDATE SET
                   last_window_end   = EXCLUDED.last_window_end,
                   last_batch_id     = EXCLUDED.last_batch_id,
                   last_generated_at = EXCLUDED.last_generated_at,
                   updated_at        = now()
               WHERE EXCLUDED.last_window_end > w.last_window_end
                  OR (EXCLUDED.last_window_end = w.last_window_end
                      AND EXCLUDED.last_generated_at >= w.last_generated_at)""",
            (pipeline, batch["batch_id"]),
        )
    log.info("Batch %s finished: %s", batch["batch_id"], metrics)
    return metrics
