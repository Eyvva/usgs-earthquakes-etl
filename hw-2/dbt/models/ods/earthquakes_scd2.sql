{# Удобное представление SCD2-истории: интервалы действия и признак актуальной версии #}
{{ config(materialized='view') }}

select
    dbt_scd_id                     as version_id,
    event_id,
    dbt_valid_from                 as valid_from,
    dbt_valid_to                   as valid_to,      -- NULL = версия действует сейчас
    dbt_valid_to is null           as is_current,
    is_deleted,
    change_type,
    event_time,
    source_updated_at,
    magnitude,
    magnitude_type,
    review_status,
    place,
    region,
    longitude,
    latitude,
    depth_km,
    row_hash,
    batch_id,
    source_generated_at
from {{ ref('earthquakes_history') }}
