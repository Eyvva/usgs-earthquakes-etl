-- Актуальные версии истории совпадают с текущим состоянием ODS (по ключу и хешу)
select coalesce(o.event_id, h.event_id) as event_id, o.row_hash as ods_hash, h.row_hash as history_hash,
       o.is_deleted as ods_deleted, h.is_deleted as history_deleted
from {{ ref('earthquakes') }} o
full join (select * from {{ ref('earthquakes_scd2') }} where is_current) h
  on h.event_id = o.event_id
where h.event_id is null
   or o.event_id is null
   or h.row_hash <> o.row_hash
   or h.is_deleted <> o.is_deleted
