BEGIN;
LOCK TABLE ods.earthquakes IN SHARE ROW EXCLUSIVE MODE;
CREATE TEMP TABLE incoming (LIKE ods.earthquakes INCLUDING ALL) ON COMMIT DROP;
INSERT INTO incoming SELECT * FROM ods.earthquakes;
INSERT INTO incoming VALUES
    ('demo-a', '2099-01-01', NULL, 4.00, false),
    ('demo-b', '2099-01-01', '  ', 2.00, false),
    ('demo-c', '2099-01-02', 'Test', 7.00, true);
\ir refresh.sql
\ir check.sql
DO $$
BEGIN
    IF (SELECT (events, magnitude_sum, peak_magnitude) = (2, 6, 4)
        FROM mart.daily_region WHERE event_day = '2099-01-01' AND region = 'Без региона')
        IS DISTINCT FROM true THEN RAISE EXCEPTION 'Missing region grouping'; END IF;
END $$;

DROP TABLE changed, affected;
UPDATE incoming SET region = 'Test', event_day = '2099-01-02', magnitude = 5 WHERE event_id = 'demo-a';
DELETE FROM incoming WHERE event_id = 'demo-b';
UPDATE incoming SET is_deleted = false WHERE event_id = 'demo-c';
\ir refresh.sql
\ir check.sql
SELECT * FROM mart.daily_region WHERE event_day >= '2099-01-01';
DO $$
BEGIN
    IF EXISTS (SELECT FROM mart.daily_region WHERE event_day = '2099-01-01')
       OR (SELECT (events, magnitude_sum, peak_magnitude) = (2, 12, 7)
           FROM mart.daily_region WHERE event_day = '2099-01-02' AND region = 'Test')
           IS DISTINCT FROM true THEN RAISE EXCEPTION 'Move, removal or restore failed'; END IF;
END $$;

DROP TABLE changed, affected;
UPDATE incoming SET is_deleted = true WHERE event_id = 'demo-c';
\ir refresh.sql
\ir check.sql
DROP TABLE changed, affected;
\ir refresh.sql
DO $$
BEGIN
    IF EXISTS (SELECT FROM affected) THEN RAISE EXCEPTION 'Replay changed groups'; END IF;
END $$;

DROP TABLE changed, affected;
TRUNCATE incoming;
\ir refresh.sql
\ir check.sql
DO $$
BEGIN
    IF EXISTS (SELECT FROM mart.daily_region) THEN RAISE EXCEPTION 'Expected empty mart'; END IF;
END $$;
ROLLBACK;
