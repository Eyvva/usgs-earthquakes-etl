-- SCD2: интервалы версий одного event_id не пересекаются и идут встык:
-- valid_from < valid_to, а valid_to версии = valid_from следующей версии
with ordered as (
    select
        event_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by event_id order by valid_from) as next_valid_from
    from {{ ref('earthquakes_scd2') }}
)
select *
from ordered
where (valid_to is not null and valid_to <= valid_from)
   or (next_valid_from is not null and valid_to is distinct from next_valid_from)
   or (next_valid_from is null and valid_to is not null)
