BEGIN;
LOCK TABLE ods.earthquakes IN SHARE ROW EXCLUSIVE MODE;
CREATE TEMP TABLE incoming (LIKE ods.earthquakes INCLUDING ALL) ON COMMIT DROP;
\copy incoming FROM '/sample_data/earthquakes.csv' WITH CSV HEADER
\ir refresh.sql
\ir check.sql
COMMIT;
