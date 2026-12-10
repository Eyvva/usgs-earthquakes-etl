"""Load a snapshot file into STG: idempotent replace of one batch."""

import hashlib
import json
import logging

from psycopg2.extras import Json, execute_values

log = logging.getLogger(__name__)

UPSERT_BATCH = """
INSERT INTO stg.load_batches AS b (
    batch_id, source_type, snapshot, source_ref, window_start, window_end,
    source_generated_at, api_reported_count, record_count, status, last_run_id
) VALUES (
    %(batch_id)s, %(source_type)s, %(snapshot)s, %(source_ref)s, %(window_start)s, %(window_end)s,
    to_timestamp(%(generated_ms)s / 1000.0), %(reported_count)s, %(record_count)s, 'extracted', %(run_id)s
)
ON CONFLICT (batch_id) DO UPDATE SET
    source_ref          = EXCLUDED.source_ref,
    source_generated_at = EXCLUDED.source_generated_at,
    api_reported_count  = EXCLUDED.api_reported_count,
    record_count        = EXCLUDED.record_count,
    status              = 'extracted',
    load_attempts       = b.load_attempts + 1,
    last_loaded_at      = now(),
    last_run_id         = EXCLUDED.last_run_id
"""


def load_batch(conn, batch, doc, file_info, run_id):
    rows = []
    for record_no, feature in enumerate(doc["features"], start=1):
        canonical = json.dumps(feature, sort_keys=True, ensure_ascii=False)
        rows.append((
            batch["batch_id"], record_no, feature.get("id"), Json(feature),
            hashlib.md5(canonical.encode("utf-8")).hexdigest(),
        ))
    params = {**batch, **file_info, "source_ref": file_info["path"], "run_id": run_id}
    with conn, conn.cursor() as cur:
        cur.execute("DELETE FROM stg.usgs_events_raw WHERE batch_id = %s", (batch["batch_id"],))
        replaced = cur.rowcount
        cur.execute(UPSERT_BATCH, params)
        execute_values(
            cur,
            "INSERT INTO stg.usgs_events_raw (batch_id, record_no, event_id, payload, payload_md5) VALUES %s",
            rows, page_size=1000,
        )
    log.info("STG: batch %s -> %s rows (replaced %s old rows of the same batch)", batch["batch_id"], len(rows), replaced)
    return {"inserted": len(rows), "replaced": replaced}
