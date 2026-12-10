ANALYZE mart.daily_region;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT r.region,
       (SELECT sum(events) FROM mart.daily_region m WHERE m.region = r.region) AS events,
       (SELECT round(sum(magnitude_sum)/sum(events), 2)
        FROM mart.daily_region m WHERE m.region = r.region) AS mean_magnitude
FROM (SELECT DISTINCT region FROM mart.daily_region) r
ORDER BY events DESC, region LIMIT 10;

EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT region, sum(events) AS events, round(sum(magnitude_sum)/sum(events), 2) AS mean_magnitude
FROM mart.daily_region GROUP BY region ORDER BY events DESC, region LIMIT 10;
