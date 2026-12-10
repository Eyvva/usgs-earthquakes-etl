"""Data quality checks of the STG batch (ODS checks are dbt tests)."""

import logging

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    pass


# name, severity, SQL returning the number of failed rows for %(batch_id)s
STG_CHECKS = [
    ("batch_registered", "error",
     "SELECT 1 - count(*) FROM stg.load_batches WHERE batch_id = %(batch_id)s"),
    ("batch_not_empty", "error",
     "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM stg.usgs_events_raw WHERE batch_id = %(batch_id)s"),
    ("completeness_vs_api_count", "error",
     """SELECT abs(b.record_count - coalesce(b.api_reported_count, b.record_count))
          FROM stg.load_batches b WHERE b.batch_id = %(batch_id)s"""),
    ("event_id_not_null", "error",
     "SELECT count(*) FROM stg.usgs_events_raw WHERE batch_id = %(batch_id)s AND event_id IS NULL"),
    ("event_id_unique", "error",
     """SELECT coalesce(sum(n - 1), 0) FROM (
            SELECT count(*) AS n FROM stg.usgs_events_raw
             WHERE batch_id = %(batch_id)s AND event_id IS NOT NULL
             GROUP BY event_id HAVING count(*) > 1) d"""),
    ("feature_has_properties_and_geometry", "warn",
     """SELECT count(*) FROM stg.usgs_events_raw WHERE batch_id = %(batch_id)s
          AND (jsonb_typeof(payload -> 'properties') IS DISTINCT FROM 'object'
               OR jsonb_typeof(payload -> 'geometry') IS DISTINCT FROM 'object')"""),
]


def check_stg_batch(conn, batch_id, run_id):
    results = []
    with conn, conn.cursor() as cur:
        for name, severity, sql in STG_CHECKS:
            cur.execute(sql, {"batch_id": batch_id})
            failed = int(cur.fetchone()[0])
            results.append((name, severity, failed, failed == 0))
            cur.execute(
                """INSERT INTO meta.dq_results (run_id, batch_id, check_name, severity, failed_rows, passed)
                   VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (run_id, batch_id, check_name) DO UPDATE
                   SET failed_rows = EXCLUDED.failed_rows, passed = EXCLUDED.passed, checked_at = now()""",
                (run_id, batch_id, name, severity, failed, failed == 0),
            )
    for name, severity, failed, passed in results:
        log.info("DQ stg | %-36s | %-5s | failed=%-4s | %s", name, severity, failed, "PASS" if passed else "FAIL")
    critical = [f"{name} (failed rows: {failed})" for name, severity, failed, passed in results
                if severity == "error" and not passed]
    if critical:
        raise DataQualityError(f"Critical STG checks failed for batch {batch_id}: {', '.join(critical)}")
    return {name: failed for name, _, failed, _ in results}
