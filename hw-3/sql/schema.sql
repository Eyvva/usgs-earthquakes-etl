BEGIN;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE TABLE IF NOT EXISTS ods.earthquakes (
    event_id text PRIMARY KEY,
    event_day date NOT NULL,
    region text,
    magnitude numeric(4,2) NOT NULL,
    is_deleted boolean NOT NULL
);
CREATE TABLE IF NOT EXISTS mart.daily_region (
    event_day date NOT NULL,
    region text NOT NULL,
    events integer NOT NULL CHECK (events > 0),
    magnitude_sum numeric NOT NULL,
    peak_magnitude numeric NOT NULL,
    PRIMARY KEY (event_day, region)
);

\getenv reader_password BI_PASSWORD
SELECT 'CREATE ROLE bi_reader LOGIN' WHERE NOT EXISTS
    (SELECT FROM pg_roles WHERE rolname = 'bi_reader') \gexec
ALTER ROLE bi_reader PASSWORD :'reader_password';
GRANT USAGE ON SCHEMA mart TO bi_reader;
GRANT SELECT ON mart.daily_region TO bi_reader;
COMMIT;
