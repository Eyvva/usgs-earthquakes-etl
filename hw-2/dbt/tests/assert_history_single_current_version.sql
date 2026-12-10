-- SCD2: у каждого event_id не больше одной актуальной версии
select event_id, count(*) as current_versions
from {{ ref('earthquakes_scd2') }}
where is_current
group by event_id
having count(*) > 1
