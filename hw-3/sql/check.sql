DO $$
BEGIN
    IF EXISTS (SELECT FROM mart.daily_region GROUP BY event_day, region
               HAVING count(*) <> 1 OR event_day IS NULL OR region IS NULL OR region = '') THEN
        RAISE EXCEPTION 'Invalid daily_region key';
    END IF;
    IF EXISTS (
        WITH expected AS (
            SELECT event_day, coalesce(nullif(trim(region), ''), 'Без региона') AS region,
                   count(*) AS events, sum(magnitude) AS magnitude_sum, max(magnitude) AS peak_magnitude
            FROM ods.earthquakes WHERE NOT is_deleted GROUP BY 1, 2
        )
        SELECT FROM expected e FULL JOIN mart.daily_region m USING (event_day, region)
        WHERE (e.events, e.magnitude_sum, e.peak_magnitude)
              IS DISTINCT FROM (m.events, m.magnitude_sum, m.peak_magnitude)
    ) THEN
        RAISE EXCEPTION 'daily_region differs from active ODS events';
    END IF;
END $$;
