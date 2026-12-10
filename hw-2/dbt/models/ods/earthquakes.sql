{#
  ODS: текущее состояние каждого события (одна строка на event_id).

  Инкремент: модель читает ТОЛЬКО текущий пакет (var batch_id) и формирует строки,
  которые нужно изменить. dbt применяет их к таблице через delete+insert по event_id;
  остальные строки ODS не трогаются.

    insert  — event_id ещё нет в ODS
    update  — изменился хеш атрибутов, и версия источника новее
              (source_updated_at больше, либо тот же updated, но снимок свежее)
    delete  — событие было в окне пакета, но в более свежем снимке этого окна его нет
              (мягкое удаление: is_deleted = true, атрибуты последней версии сохраняются)
    restore — ранее удалённое событие снова есть в более свежем снимке

  Повтор того же пакета ничего не меняет: хеши совпадают, а снимок не новее сохранённого.
  Повтор более старого снимка тоже ничего не откатывает (проверки source_generated_at / updated).
#}
{{ config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail',
    indexes=[{'columns': ['event_time']}, {'columns': ['batch_id']}]
) }}

{%- set business_columns = [
    'event_time', 'source_updated_at', 'magnitude', 'magnitude_type', 'place', 'region',
    'longitude', 'latitude', 'depth_km', 'felt_reports', 'significance', 'tsunami_flag',
    'review_status', 'source_network', 'event_url'
] %}

with batch as (
    select batch_id, window_start, window_end, source_generated_at
    from {{ source('stg', 'load_batches') }}
    where batch_id = {{ require_batch_id() }}
),

batch_event_ids as (
    -- все id пакета, включая отбракованные: отбракованное событие не считается удалённым
    select distinct event_id
    from {{ ref('int_usgs_events_typed') }}
    where event_id is not null
),

valid as (
    select
        event_id,
        event_time,
        source_updated_at,
        magnitude::numeric(4, 2) as magnitude,
        magnitude_type,
        place,
        region,
        longitude,
        latitude,
        depth_km,
        felt_reports,
        significance,
        tsunami_flag,
        review_status,
        source_network,
        event_url,
        md5(concat_ws('|',
            {%- for col in business_columns %}
            coalesce({{ col }}::text, '∅'){{ ',' if not loop.last }}
            {%- endfor %}
        )) as row_hash
    from {{ ref('int_usgs_events_typed') }}
    where reject_reason is null
),

{% if is_incremental() %}

current_state as (
    select * from {{ this }}
),

upserts as (
    select
        v.*,
        false as is_deleted,
        case
            when c.event_id is null then 'insert'
            when c.is_deleted       then 'restore'
            else 'update'
        end as change_type,
        -- время начала новой версии (граница SCD2): время изменения в USGS,
        -- если оно позже прежней версии; иначе — момент снимка, в котором изменение увидели
        case
            when c.event_id is null                      then v.source_updated_at
            when v.source_updated_at > c.version_ts      then v.source_updated_at
            else b.source_generated_at
        end as version_ts
    from valid v
    cross join batch b
    left join current_state c on c.event_id = v.event_id
    where c.event_id is null
       or (
            not c.is_deleted
            and v.row_hash <> c.row_hash
            and (
                v.source_updated_at > c.source_updated_at
                or (v.source_updated_at = c.source_updated_at
                    and b.source_generated_at > c.source_generated_at)
            )
       )
       or (c.is_deleted and b.source_generated_at > c.source_generated_at)
),

deletes as (
    select
        c.event_id,
        {%- for col in business_columns %}
        c.{{ col }},
        {%- endfor %}
        c.row_hash,
        true                  as is_deleted,
        'delete'              as change_type,
        b.source_generated_at as version_ts
    from current_state c
    cross join batch b
    where not c.is_deleted
      and c.event_time >= b.window_start
      and c.event_time <  b.window_end
      and b.source_generated_at > c.source_generated_at
      and not exists (select 1 from batch_event_ids i where i.event_id = c.event_id)
),

changes as (
    select * from upserts
    union all
    select * from deletes
)

{% else %}

changes as (
    select
        v.*,
        false               as is_deleted,
        'insert'            as change_type,
        v.source_updated_at as version_ts
    from valid v
)

{% endif %}

select
    ch.event_id,
    {%- for col in business_columns %}
    ch.{{ col }},
    {%- endfor %}
    ch.row_hash,
    ch.is_deleted,
    ch.change_type,
    ch.version_ts,
    b.batch_id,
    b.source_generated_at,
    now() as dwh_loaded_at
from changes ch
cross join batch b
