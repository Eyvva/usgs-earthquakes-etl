-- Выполняется автоматически при первом запуске контейнера dwh.
-- Таблицы ODS и истории (SCD2) создаёт dbt, здесь — только STG и служебный слой.

CREATE SCHEMA IF NOT EXISTS stg;   -- исходные данные как есть (JSONB), накопление пакетов
CREATE SCHEMA IF NOT EXISTS ods;   -- очищенные и типизированные данные + история (dbt)
CREATE SCHEMA IF NOT EXISTS meta;  -- прогресс загрузки, журнал запусков, результаты проверок

-- Реестр пакетов: один пакет = один снимок источника за одно окно времени события
CREATE TABLE IF NOT EXISTS stg.load_batches (
    batch_id            TEXT        PRIMARY KEY,           -- <snapshot>:<YYYY-MM-DD>
    source_type         TEXT        NOT NULL CHECK (source_type IN ('api', 'file')),
    snapshot            TEXT        NOT NULL,
    source_ref          TEXT        NOT NULL,              -- путь к файлу снимка
    window_start        TIMESTAMPTZ NOT NULL,              -- [window_start, window_end) по времени события
    window_end          TIMESTAMPTZ NOT NULL,
    source_generated_at TIMESTAMPTZ NOT NULL,              -- metadata.generated: момент снимка у USGS
    api_reported_count  INTEGER,                           -- metadata.count / ответ /count
    record_count        INTEGER     NOT NULL,              -- сколько записей реально в пакете
    status              TEXT        NOT NULL CHECK (status IN ('extracted', 'loaded')),
    load_attempts       INTEGER     NOT NULL DEFAULT 1,
    first_loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_run_id         TEXT,
    CHECK (window_start < window_end)
);

-- Сырые события: одна строка = один GeoJSON Feature из пакета, без изменений
CREATE TABLE IF NOT EXISTS stg.usgs_events_raw (
    batch_id     TEXT        NOT NULL REFERENCES stg.load_batches (batch_id),
    record_no    INTEGER     NOT NULL,                     -- порядковый номер в ответе API
    event_id     TEXT,                                     -- Feature.id (может отсутствовать — это ловит DQ)
    payload      JSONB       NOT NULL,                     -- Feature целиком
    payload_md5  TEXT        NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, record_no)
);
CREATE INDEX IF NOT EXISTS ix_usgs_events_raw_event ON stg.usgs_events_raw (event_id);

-- Прогресс инкремента: верхняя граница обработанных окон
CREATE TABLE IF NOT EXISTS meta.load_watermark (
    pipeline            TEXT        PRIMARY KEY,
    last_window_end     TIMESTAMPTZ NOT NULL,
    last_batch_id       TEXT        NOT NULL,
    last_generated_at   TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Журнал запусков: что сделал каждый запуск DAG с каждым пакетом
CREATE TABLE IF NOT EXISTS meta.batch_runs (
    run_id              TEXT        NOT NULL,
    batch_id            TEXT        NOT NULL,
    finished_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    stg_rows            INTEGER     NOT NULL,
    rejected_rows       INTEGER     NOT NULL,
    ods_inserted        INTEGER     NOT NULL,
    ods_updated         INTEGER     NOT NULL,
    ods_deleted         INTEGER     NOT NULL,
    ods_restored        INTEGER     NOT NULL,
    ods_total           INTEGER     NOT NULL,
    ods_active          INTEGER     NOT NULL,
    history_versions    INTEGER     NOT NULL,
    history_current     INTEGER     NOT NULL,
    PRIMARY KEY (run_id, batch_id)
);

-- Результаты проверок качества STG (проверки ODS — тесты dbt, их итог в логах задач)
CREATE TABLE IF NOT EXISTS meta.dq_results (
    run_id       TEXT        NOT NULL,
    batch_id     TEXT        NOT NULL,
    check_name   TEXT        NOT NULL,
    severity     TEXT        NOT NULL CHECK (severity IN ('error', 'warn')),
    failed_rows  INTEGER     NOT NULL,
    passed       BOOLEAN     NOT NULL,
    checked_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, batch_id, check_name)
);
