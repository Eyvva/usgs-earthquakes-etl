-- Выполняется автоматически при первом запуске контейнера Postgres
CREATE SCHEMA IF NOT EXISTS seismic;

CREATE TABLE IF NOT EXISTS seismic.earthquakes (
    event_id       TEXT             PRIMARY KEY,
    event_time     TIMESTAMPTZ      NOT NULL,
    updated_at     TIMESTAMPTZ      NOT NULL,
    magnitude      NUMERIC(4, 2)    NOT NULL,
    magnitude_type TEXT,
    place          TEXT,
    region         TEXT,
    longitude      DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    latitude       DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    depth_km       DOUBLE PRECISION,
    felt_reports   INTEGER,
    significance   INTEGER,
    tsunami_flag   BOOLEAN          NOT NULL,
    status         TEXT,
    source_network TEXT,
    event_url      TEXT,
    loaded_at      TIMESTAMPTZ      NOT NULL DEFAULT now()
);

COMMENT ON TABLE  seismic.earthquakes IS 'Землетрясения из USGS Earthquake Catalog API';
COMMENT ON COLUMN seismic.earthquakes.event_id IS 'Идентификатор события в USGS, ключ идемпотентной загрузки';
COMMENT ON COLUMN seismic.earthquakes.updated_at IS 'Время последнего изменения события в USGS (UTC)';
COMMENT ON COLUMN seismic.earthquakes.region IS 'Часть place после последней запятой';
COMMENT ON COLUMN seismic.earthquakes.tsunami_flag IS 'Флаг USGS; не означает, что цунами действительно было';
COMMENT ON COLUMN seismic.earthquakes.loaded_at IS 'Время вставки или последнего обновления строки пайплайном';

CREATE INDEX IF NOT EXISTS idx_earthquakes_event_time
    ON seismic.earthquakes (event_time);
