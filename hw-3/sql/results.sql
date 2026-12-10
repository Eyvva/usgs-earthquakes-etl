SELECT count(*) AS groups, sum(events) AS events FROM mart.daily_region;
SELECT * FROM mart.daily_region WHERE region = 'Alaska' ORDER BY event_day;
SELECT count(*) AS events, round(avg(magnitude), 2) AS mean_magnitude, max(magnitude) AS peak_magnitude
FROM ods.earthquakes WHERE NOT is_deleted AND region = 'Alaska';
