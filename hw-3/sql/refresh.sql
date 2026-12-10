CREATE TEMP TABLE changed ON COMMIT DROP AS
SELECT coalesce(i.event_id, o.event_id) AS event_id
FROM incoming i FULL JOIN ods.earthquakes o USING (event_id)
WHERE i IS DISTINCT FROM o;

CREATE TEMP TABLE affected ON COMMIT DROP AS
SELECT event_day, coalesce(nullif(trim(region), ''), 'Без региона') AS region
FROM incoming JOIN changed USING (event_id)
UNION
SELECT event_day, coalesce(nullif(trim(region), ''), 'Без региона')
FROM ods.earthquakes JOIN changed USING (event_id);

DELETE FROM ods.earthquakes o USING changed c WHERE o.event_id = c.event_id;
INSERT INTO ods.earthquakes SELECT i.* FROM incoming i JOIN changed USING (event_id);
DELETE FROM mart.daily_region m USING affected a
WHERE (m.event_day, m.region) = (a.event_day, a.region);
INSERT INTO mart.daily_region
SELECT a.event_day, a.region, count(*), sum(o.magnitude), max(o.magnitude)
FROM affected a JOIN ods.earthquakes o
  ON o.event_day = a.event_day AND coalesce(nullif(trim(o.region), ''), 'Без региона') = a.region
WHERE NOT o.is_deleted
GROUP BY a.event_day, a.region;
