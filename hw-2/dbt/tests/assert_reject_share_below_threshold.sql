-- Критичная проверка пакета: доля записей в карантине не выше var('max_reject_share').
-- Возвращает строку (= тест упал), если порог превышен.
with total as (
    select count(*) as n
    from {{ source('stg', 'usgs_events_raw') }}
    where batch_id = '{{ var("batch_id") }}'
),
rejected as (
    select count(*) as n
    from {{ ref('earthquakes_rejected') }}
    where batch_id = '{{ var("batch_id") }}'
)
select
    '{{ var("batch_id") }}'                       as batch_id,
    total.n                                        as total_rows,
    rejected.n                                     as rejected_rows,
    round(rejected.n::numeric / total.n, 4)        as reject_share
from total, rejected
where total.n > 0
  and rejected.n::numeric / total.n > {{ var('max_reject_share') }}
