{#
  Карантин: записи пакета, не прошедшие правила (reject_reason).
  Повтор пакета заменяет его строки (delete+insert по batch_id) — дублей нет.
#}
{{ config(
    materialized='incremental',
    unique_key='batch_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

select
    batch_id,
    record_no,
    event_id,
    reject_reason,
    payload,
    now() as rejected_at
from {{ ref('int_usgs_events_typed') }}
where reject_reason is not null
