{#
  Промежуточная модель (ephemeral, в БД не материализуется):
  записи текущего пакета из STG → типизированные колонки + причина отбраковки.
#}
{{ config(materialized='ephemeral') }}

with batch as (
    select batch_id, window_start, window_end, source_generated_at
    from {{ source('stg', 'load_batches') }}
    where batch_id = {{ require_batch_id() }}
),

raw as (
    select
        r.batch_id,
        r.record_no,
        r.event_id,
        r.payload,
        r.payload -> 'properties'                  as p,
        r.payload -> 'geometry' -> 'coordinates'   as c,
        b.window_start,
        b.window_end,
        b.source_generated_at
    from {{ source('stg', 'usgs_events_raw') }} r
    join batch b on b.batch_id = r.batch_id
),

typed as (
    select
        batch_id,
        record_no,
        event_id,
        payload,
        window_start,
        window_end,
        source_generated_at,
        to_timestamp(({{ json_num("p -> 'time'") }} / 1000)::double precision)     as event_time,
        to_timestamp(({{ json_num("p -> 'updated'") }} / 1000)::double precision)  as source_updated_at,
        round({{ json_num("p -> 'mag'") }}, 2)                                     as magnitude,
        {{ json_text("p -> 'magType'") }}                                          as magnitude_type,
        {{ json_text("p -> 'place'") }}                                            as place,
        {{ json_num("c -> 0") }}::double precision                                 as longitude,
        {{ json_num("c -> 1") }}::double precision                                 as latitude,
        {{ json_num("c -> 2") }}::double precision                                 as depth_km,
        round({{ json_num("p -> 'felt'") }})::integer                              as felt_reports,
        round({{ json_num("p -> 'sig'") }})::integer                               as significance,
        coalesce({{ json_num("p -> 'tsunami'") }} = 1, false)                      as tsunami_flag,
        {{ json_text("p -> 'status'") }}                                           as review_status,
        {{ json_text("p -> 'type'") }}                                             as event_type,
        {{ json_text("p -> 'net'") }}                                              as source_network,
        {{ json_text("p -> 'url'") }}                                              as event_url
    from raw
),

ranked as (
    select
        *,
        -- регион: часть place после последней запятой (если запятой нет — вся строка)
        nullif(btrim(regexp_replace(place, '^.*,', '')), '') as region,
        row_number() over (
            partition by event_id
            order by source_updated_at desc nulls last, record_no desc
        ) as dup_rank
    from typed
)

select
    *,
    case
        when event_id is null                                  then 'missing_event_id'
        when dup_rank > 1                                      then 'duplicate_in_batch'
        when event_type is distinct from 'earthquake'          then 'unexpected_event_type'
        when event_time is null                                then 'missing_event_time'
        when source_updated_at is null                         then 'missing_updated'
        when magnitude is null                                 then 'missing_magnitude'
        when magnitude not between -2 and 10                   then 'magnitude_out_of_range'
        when longitude is null or latitude is null             then 'missing_coordinates'
        when longitude not between -180 and 180
          or latitude not between -90 and 90                   then 'coordinates_out_of_range'
        when depth_km not between -10 and 800                  then 'depth_out_of_range'
        when review_status not in ('automatic', 'reviewed')
          or review_status is null                             then 'unexpected_status'
        when event_time < window_start
          or event_time >= window_end                          then 'outside_batch_window'
    end as reject_reason
from ranked
