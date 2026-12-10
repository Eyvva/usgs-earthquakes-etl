# ДЗ-2. Хранилище и оркестрация в Apache Airflow: землетрясения USGS

Пайплайн по расписанию или вручную забирает каталог землетрясений USGS за сутки, сохраняет исходные данные в слой **STG**, очищает и типизирует их в слое **ODS** инкрементально и ведёт **SCD2-историю** событий. Оркестрация — **Apache Airflow 2.10.5**, преобразования внутри хранилища — **dbt 1.9** (модели, тесты, snapshot), хранилище — **PostgreSQL 16.4**. Всё запускается одной командой `docker compose up`.

| Пункт задания | Где смотреть |
| :--- | :--- |
| 1. DAG и декомпозиция | [dags/usgs_earthquakes_dwh.py](dags/usgs_earthquakes_dwh.py), раздел [4](#4-dag) |
| 2. Проект слоёв | раздел [3](#3-архитектура-слоёв) |
| 3. Перенос между слоями | [src/usgs_pipeline/](src/usgs_pipeline/), [dbt/models/ods/](dbt/models/ods/) |
| 4. Инкрементальная загрузка | раздел [5](#5-инкрементальная-загрузка), [earthquakes.sql](dbt/models/ods/earthquakes.sql) |
| 5. Повторный запуск | раздел [7](#7-повторный-запуск-и-результаты) |
| 6. Воспроизводимость | раздел [6](#6-запуск), [docker-compose.yml](docker-compose.yml), [.env.example](.env.example) |
| 7. Проверки качества | раздел [8](#8-проверки-качества-данных) |
| Доп.: SCD2 | раздел [9](#9-дополнительно-scd2) |
| Доп.: dbt | раздел [10](#10-дополнительно-dbt) |
| Подтверждения | [evidence/](evidence/) |

## 1. Задача и связь с ДЗ1

**ДЗ1:** <https://github.com/Eyvva/usgs-earthquakes-etl> — Jupyter Notebook разово загружал землетрясения из USGS API за октябрь 2026 года в одну таблицу `seismic.earthquakes` через `INSERT ... ON CONFLICT DO UPDATE`.

**Что изменилось в ДЗ2.** Источник тот же (USGS Earthquake Catalog API), целевая СУБД та же (PostgreSQL). Изменения:

| ДЗ1 | ДЗ2 | Почему |
| :--- | :--- | :--- |
| Ноутбук, один проход Extract → Transform → Load | DAG Airflow из 8 задач | Повторные попытки, зависимости, расписание, журнал запусков |
| Одна таблица | Слои `stg` (сырой JSONB) → `ods` (типизированные данные, карантин, история) | Повторная обработка без запросов к API, разделение ответственности |
| Весь месяц за один запуск | Пакет = сутки события, инкрементальное применение к ODS | Инкремент, повтор отдельного пакета |
| Удаления не учитывались (п. 8 README ДЗ1) | Мягкое удаление в ODS и закрытие версии в истории | Каталог USGS удаляет и пересматривает события |
| Преобразования в pandas | Преобразования SQL в dbt, проверки — dbt-тесты | Преобразования внутри хранилища, `source`/`ref`, тесты |

## 2. Источник и входные данные

| | |
| :--- | :--- |
| **Источник** | [USGS Earthquake Catalog API](https://earthquake.usgs.gov/fdsnws/event/1/), эндпоинты `/count` и `/query`, GeoJSON, без ключа |
| **Фильтры** | `eventtype=earthquake`, `minmagnitude=2.5`, окно `[starttime, endtime)` = одни сутки UTC |
| **Объём** | 66–75 событий в сутки (≈ 50 КБ GeoJSON) |
| **Бизнес-ключ** | `id` события USGS (`event_id`) |
| **Версия записи** | `properties.updated` — время последнего изменения события в USGS |
| **Момент снимка** | `metadata.generated` — когда USGS сформировал ответ |

USGS пересматривает события: автоматическое решение (`status = automatic`) через дни или недели заменяется проверенным (`reviewed`) с другой магнитудой; события публикуются с опозданием и иногда удаляются. Поэтому ответ API за одни и те же сутки со временем меняется.

**Режимы источника** (параметр DAG `source`):

- `api` — запрос к USGS с пагинацией и повторами. Ответ **сохраняется** в `data/usgs/api_<время запуска>/<дата>.geojson`, чтобы его можно было переиграть как `file`.
- `file` — фиксированный снимок `sample_data/usgs/<snapshot>/<дата>.geojson` (или сохранённый ответ из `data/usgs`).

**Фиксированный вход для демонстрации** — [sample_data/usgs/](sample_data/usgs/). Исходники — реальные ответы API за 2026-10-01…04, полученные 2026-12-04 ([api_capture/](sample_data/usgs/api_capture/)). Скрипт [make_snapshots.py](sample_data/make_snapshots.py) детерминированно строит из них снимки:

| Снимок / дата | Событий | Содержание |
| :--- | ---: | :--- |
| `v1/2026-10-01`, `v1/2026-10-03` | 71, 66 | Реальные ответы API без изменений |
| `v1/2026-10-02` | 75 | «Ранний» снимок (как если бы его сняли 2026-10-03 06:00 UTC): 3 события ещё `automatic` с предварительной магнитудой, 1 событие ещё не опубликовано, 1 лишнее событие `us6000demo1`, которое потом удалили |
| `v2/2026-10-02` | 75 | Реальный ответ API — итоговое состояние тех же суток |
| `v1/2026-10-04` | 75 | Реальный ответ, в котором 2 записи намеренно испорчены (карантин ниже порога) |
| `broken_dup/2026-10-04` | 76 | Продублирован `event_id` — критичная ошибка STG |
| `broken_values/2026-10-04` | 75 | 8 испорченных записей (10,7 % > 5 %) — критичная ошибка ODS |

Персональных данных и токенов во входных данных нет.

## 3. Архитектура слоёв

```mermaid
flowchart LR
    API["USGS API<br/>/count, /query"] -->|source=api| LAND["data/usgs/api_*/DATE.geojson<br/>сохранённый ответ"]
    SAMPLE["sample_data/usgs/SNAPSHOT/DATE.geojson<br/>фиксированные снимки"] -->|source=file| EXT
    LAND --> EXT["extract_source"]
    EXT --> LOAD["load_stg<br/>(Python)"]
    subgraph DWH["PostgreSQL: хранилище"]
        subgraph STG["схема stg — исходные данные"]
            B[("load_batches<br/>реестр пакетов")]
            R[("usgs_events_raw<br/>JSONB как есть")]
        end
        subgraph ODS["схема ods — очищенные данные (dbt)"]
            T["int_usgs_events_typed<br/>(ephemeral)"]
            Q[("earthquakes_rejected<br/>карантин")]
            E[("earthquakes<br/>текущее состояние")]
            H[("earthquakes_history<br/>SCD2 snapshot")]
            V["earthquakes_scd2<br/>(view)"]
        end
        subgraph META["схема meta — служебная"]
            W[("load_watermark")]
            BR[("batch_runs")]
            DQ[("dq_results")]
        end
    end
    LOAD --> B & R
    R --> T
    B --> T
    T -->|reject_reason IS NOT NULL| Q
    T -->|валидные, только изменения| E
    E -->|dbt snapshot| H --> V
    E -.->|метрики| BR
```

Слои находятся в разных схемах одной БД `usgs_dwh` (контейнер `dwh`). Слой витрин (DM) не создаётся — он будет в ДЗ3.

### 3.1. STG — исходные данные

**Назначение:** хранить каждый полученный пакет без изменений, чтобы любую обработку можно было повторить без обращения к API. Таблицы создаёт [sql/init_dwh.sql](sql/init_dwh.sql).

**`stg.load_batches`** — реестр пакетов. Гранулярность: **один пакет** = один снимок источника за одни сутки времени события.

| Поле | Тип | Описание |
| :--- | :--- | :--- |
| `batch_id` | `TEXT`, **PK** | `<snapshot>:<YYYY-MM-DD>`, например `v1:2026-10-02` |
| `source_type` | `TEXT` | `api` / `file` |
| `snapshot` | `TEXT` | Имя снимка (`v1`, `v2`, `api_20261204T152523`) |
| `source_ref` | `TEXT` | Путь к файлу, из которого загружен пакет |
| `window_start`, `window_end` | `TIMESTAMPTZ` | Окно `[start, end)` по времени события |
| `source_generated_at` | `TIMESTAMPTZ` | `metadata.generated` — момент снимка |
| `api_reported_count` | `INTEGER` | Сколько событий сообщил источник (`/count`, `metadata.count`) |
| `record_count` | `INTEGER` | Сколько записей реально в пакете |
| `status` | `TEXT` | `extracted` → `loaded` (после успешного прохождения всех слоёв) |
| `load_attempts`, `first_loaded_at`, `last_loaded_at`, `last_run_id` | | Сколько раз и когда пакет загружался |

**`stg.usgs_events_raw`** — сырые события. Гранулярность: **одна запись ответа API** (GeoJSON Feature) в пакете.

| Поле | Тип | Описание |
| :--- | :--- | :--- |
| `batch_id` | `TEXT`, **PK**, FK → `load_batches` | Пакет |
| `record_no` | `INTEGER`, **PK** | Номер записи в ответе |
| `event_id` | `TEXT` | `Feature.id`; не PK, чтобы дубли источника доходили до проверки качества |
| `payload` | `JSONB` | Feature целиком |
| `payload_md5` | `TEXT` | Хеш записи |
| `loaded_at` | `TIMESTAMPTZ` | Время загрузки |

**Обновление:** накопление пакетов (append по `batch_id`). Повторная загрузка того же `batch_id` в одной транзакции удаляет его строки и вставляет заново ([stg.py](src/usgs_pipeline/stg.py)), поэтому дублей нет.

### 3.2. ODS — очищенные и типизированные данные

**Назначение:** текущее состояние каждого события в типизированном виде, отбракованные записи и история изменений. Таблицы создаёт и обновляет dbt.

**`ods.earthquakes`** — текущее состояние. Гранулярность: **одно событие** (`event_id`). Модель — [earthquakes.sql](dbt/models/ods/earthquakes.sql), материализация `incremental` (`delete+insert` по `event_id`).

| Поле | Тип | Источник / правило |
| :--- | :--- | :--- |
| `event_id` | `TEXT`, **уникальный ключ** | `id` |
| `event_time` | `TIMESTAMPTZ` | `properties.time` (мс Unix → UTC) |
| `source_updated_at` | `TIMESTAMPTZ` | `properties.updated` |
| `magnitude` | `NUMERIC(4,2)` | `properties.mag`, от −2 до 10 |
| `magnitude_type` | `TEXT` | `properties.magType` |
| `place` | `TEXT` | `properties.place`, без пробелов по краям |
| `region` | `TEXT` | Часть `place` после последней запятой |
| `longitude`, `latitude` | `DOUBLE PRECISION` | `geometry.coordinates[0..1]`, в допустимых границах |
| `depth_km` | `DOUBLE PRECISION` | `geometry.coordinates[2]`, от −10 до 800 |
| `felt_reports`, `significance` | `INTEGER` | `properties.felt`, `properties.sig` |
| `tsunami_flag` | `BOOLEAN` | `properties.tsunami = 1` |
| `review_status` | `TEXT` | `automatic` / `reviewed` |
| `source_network`, `event_url` | `TEXT` | `properties.net`, `properties.url` |
| `row_hash` | `TEXT` | md5 всех бизнес-атрибутов — для выделения изменений |
| `is_deleted` | `BOOLEAN` | Мягкое удаление: события нет в более свежем снимке его суток |
| `change_type` | `TEXT` | Последнее применённое изменение: `insert` / `update` / `delete` / `restore` |
| `version_ts` | `TIMESTAMPTZ` | Начало действия текущей версии (граница SCD2, см. раздел 9) |
| `batch_id` | `TEXT`, FK → `stg.load_batches` | Пакет, который последним изменил строку |
| `source_generated_at` | `TIMESTAMPTZ` | Момент снимка этого пакета |
| `dwh_loaded_at` | `TIMESTAMPTZ` | Когда строка изменена в хранилище |

**Обновление:** инкрементальное, только строки текущего пакета, которые изменились (раздел 5).

**`ods.earthquakes_rejected`** — карантин. Гранулярность: одна отбракованная запись пакета. Поля: `batch_id`, `record_no`, `event_id`, `reject_reason`, `payload` (`JSONB`), `rejected_at`. Обновление: `delete+insert` по `batch_id`. Правила — в разделе 8.

**`ods.earthquakes_history`** (dbt snapshot) и представление **`ods.earthquakes_scd2`** — SCD2-история. Гранулярность: **одна версия события**. Ключ версии — `version_id` (`dbt_scd_id`), бизнес-ключ — `event_id`, интервал `[valid_from, valid_to)`, `is_current`. Обновление: добавление новых версий и закрытие прежних (раздел 9).

`int_usgs_events_typed` — промежуточная ephemeral-модель: разбор JSONB текущего пакета в типы и вычисление `reject_reason`. В БД не материализуется.

### 3.3. META — служебная схема

| Таблица | Назначение |
| :--- | :--- |
| `meta.load_watermark` | Прогресс инкремента: верхняя граница обработанных окон, последний пакет и момент его снимка. Только растёт |
| `meta.batch_runs` | Журнал: что сделал каждый запуск DAG (строк в STG, в карантине, insert/update/delete/restore в ODS, размер истории) |
| `meta.dq_results` | Результаты проверок качества STG по запускам |

## 4. DAG

DAG `usgs_earthquakes_dwh` ([код](dags/usgs_earthquakes_dwh.py)), TaskFlow API + `BashOperator` для dbt. Один запуск обрабатывает один пакет. `max_active_runs=1`, чтобы пакеты применялись к ODS по очереди.

```mermaid
flowchart LR
    A[resolve_batch] --> B[extract_source] --> C[load_stg] --> D[check_stg_quality] --> E[dbt_build_quarantine] --> F[dbt_build_ods] --> G[dbt_build_history] --> H[finalize_batch]
```

| Задача | Слой | Что делает | Повторы |
| :--- | :--- | :--- | :--- |
| `resolve_batch` | — | Определяет окно, источник и `batch_id` | 1 |
| `extract_source` | landing | `api`: `/count` + постраничный `/query` и сохранение ответа; `file`: проверка снимка | 3, экспоненциальная пауза; плюс 4 попытки HTTP внутри. Ошибки входа (нет файла, не GeoJSON, HTTP 4xx) — сразу `failed` без повторов |
| `load_stg` | STG | Файл → `stg.load_batches` + `stg.usgs_events_raw` в одной транзакции | 1 |
| `check_stg_quality` | STG | Критичные проверки пакета | 0 — повтор не исправит данные |
| `dbt_build_quarantine` | ODS | `dbt build --select earthquakes_rejected`: карантин + тесты, включая порог доли | 0 |
| `dbt_build_ods` | ODS | `dbt build --select earthquakes`: инкрементальный merge + 18 тестов | 0 |
| `dbt_build_history` | ODS | `dbt build --select earthquakes_history earthquakes_scd2`: snapshot + view + тесты истории | 0 |
| `finalize_batch` | meta | Метрики в `meta.batch_runs`, статус пакета `loaded`, водяной знак | 1 |

Получение данных (`extract_source`), загрузка сырья (`load_stg`) и преобразования между слоями (dbt) — отдельные задачи.

**Параметры запуска (conf):**

| Параметр | Значения | По умолчанию |
| :--- | :--- | :--- |
| `source` | `api` / `file` | `USGS_DEFAULT_SOURCE` из `.env` (`api`) |
| `snapshot` | папка снимка для `file`: `v1`, `v2`, `broken_dup`, `broken_values`, `api_...` | `v1` |
| `date` | сутки события `YYYY-MM-DD` | начало data interval запуска |

**Расписание:** `USGS_DAG_SCHEDULE` в `.env`. По умолчанию пусто — только ручные запуски, чтобы демонстрация была воспроизводимой. Для ежедневной загрузки из API задайте `@daily`: каждый запуск возьмёт сутки своего data interval.

## 5. Инкрементальная загрузка

Выбран вариант **инкрементальной загрузки**. Источник отдаёт полный срез за окно, поэтому изменения выделяются сравнением ключей и хешей.

| Вопрос | Решение |
| :--- | :--- |
| **Пакет / граница отбора** | Сутки времени события `[date, date+1)`. В API это `starttime`/`endtime`, в Airflow — data interval или параметр `date` |
| **Ключ** | `event_id`; версия записи — `properties.updated`; момент снимка — `metadata.generated` |
| **Где инкремент** | **STG** — накопление пакетов (новый `batch_id` добавляется, остальные не трогаются). **ODS** — [earthquakes.sql](dbt/models/ods/earthquakes.sql) читает **только текущий пакет** и формирует строки к изменению; dbt применяет их `delete+insert` по `event_id`, остальные строки ODS не переписываются. **История** — snapshot добавляет версии только изменившихся событий |
| **Хранение прогресса** | `stg.load_batches` (какие пакеты загружены, сколько раз, статус), `meta.load_watermark` (верхняя граница окон, только растёт), `meta.batch_runs` (журнал), а также состояние запусков в Airflow |
| **Новые события** | `event_id` нет в ODS → `insert` |
| **Обновления** | Хеш атрибутов изменился и версия новее (`updated` больше либо тот же `updated`, но снимок свежее) → `update` |
| **Опоздавшие записи** | Событие появилось в более позднем снимке тех же суток → `insert` при повторной обработке этих суток (в демо — `us6000tyzg`, отсутствующее в `v1`, приходит в `v2`). В режиме `@daily` позднюю публикацию подхватывает переобработка окна: `airflow dags trigger ... -c '{"source":"api","date":"<дата>"}'` или `Clear` запуска |
| **Удаления** | Пакет — полный срез своих суток. Событие из ODS с `event_time` в окне пакета, которого нет в **более свежем** снимке, получает `is_deleted = true` (`delete`). Если оно вернётся в ещё более свежем снимке — `restore`. Отбракованная запись удалением не считается |
| **Устаревший пакет** | Повтор более старого снимка ничего не откатывает: изменение применяется, только если `updated` или `source_generated_at` новее сохранённых (шаг 8 демонстрации) |
| **Дубли** | `event_id` уникален в ODS (ключ модели + тест `unique`); дубль внутри пакета — критичная ошибка STG |

## 6. Запуск

Понадобятся Docker с Compose v2 и ~4 ГБ памяти для Docker. Команды — для macOS/Linux (в Windows — WSL).

```bash
cd hw-2
cp .env.example .env              # задайте свои пароли (только буквы, цифры, _ и -)
docker compose up -d --build --wait
docker compose ps                 # все сервисы healthy, airflow-init — exited (0)
```

- Airflow UI: <http://localhost:8080>, логин/пароль — `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` из `.env`.
- Хранилище: `localhost:5434` (`DWH_PORT_HOST`), база/пользователь/пароль — `DWH_*` из `.env`.
- Подключение Airflow к хранилищу — Connection `dwh_postgres`, задаётся переменной окружения `AIRFLOW_CONN_DWH_POSTGRES` в [docker-compose.yml](docker-compose.yml) из значений `.env`. dbt берёт те же значения через `env_var` в [profiles.yml](dbt/profiles.yml). Секретов в Git нет: `.env` в [.gitignore](.gitignore).

**Полная демонстрация** (10 запусков, результаты пишутся в `evidence/`):

```bash
scripts/demo.sh
```

**Отдельный запуск** — из UI (Trigger DAG w/ config) или командой:

```bash
scripts/run_dag.sh my_run_1 '{"source":"file","snapshot":"v1","date":"2026-10-01"}'
scripts/run_dag.sh my_run_2 '{"source":"api","date":"2026-12-01"}'     # живой API
# то же без скрипта:
docker compose exec airflow-scheduler airflow dags unpause usgs_earthquakes_dwh
docker compose exec airflow-scheduler airflow dags trigger usgs_earthquakes_dwh \
  --conf '{"source":"file","snapshot":"v1","date":"2026-10-01"}'
```

**Чтение результата каждого слоя:**

```bash
scripts/psql.sh sql/checks/layers.sql        # сводка по всем слоям: строки, уникальность ключей, карантин, история, прогресс
scripts/psql.sh sql/checks/batch_runs.sql    # что изменил каждый запуск
scripts/psql.sh sql/checks/scd2_changes.sql  # версии изменённых событий
scripts/psql.sh sql/checks/dq_results.sql    # результаты проверок STG

# STG
echo "SELECT batch_id, record_no, event_id, payload->'properties'->>'mag' AS mag FROM stg.usgs_events_raw LIMIT 5;" | scripts/psql.sh
# ODS
echo "SELECT event_id, event_time, magnitude, region, review_status, is_deleted FROM ods.earthquakes ORDER BY event_time LIMIT 5;" | scripts/psql.sh
echo "SELECT batch_id, record_no, event_id, reject_reason FROM ods.earthquakes_rejected;" | scripts/psql.sh
# История SCD2
echo "SELECT event_id, valid_from, valid_to, is_current, magnitude, review_status FROM ods.earthquakes_scd2 WHERE event_id = 'us6000u16c';" | scripts/psql.sh
```

**Остановка:** `docker compose down` (данные сохраняются) или `docker compose down -v` (удалить хранилище и метаданные Airflow; нужно перед повторным `scripts/demo.sh`, чтобы получить те же числа). Кроме того, удалите `logs/` и `data/`.

## 7. Повторный запуск и результаты

Сценарий [scripts/demo.sh](scripts/demo.sh) на чистом стеке, затем запуск в режиме API. Числа — из [evidence/summary_batch_runs.txt](evidence/summary_batch_runs.txt) (`meta.batch_runs`):

| # | run_id | Вход (`batch_id`) | STG | Карантин | ins | upd | del | ODS строк / активных | Версий в истории / актуальных |
| --: | :--- | :--- | --: | --: | --: | --: | --: | :--- | :--- |
| 1 | `run01_v1_2026-10-01` | `v1:2026-10-01` | 71 | 0 | 71 | 0 | 0 | 71 / 71 | 71 / 71 |
| 2 | `run02_v1_2026-10-02` | `v1:2026-10-02` | 75 | 0 | 75 | 0 | 0 | 146 / 146 | 146 / 146 |
| 3 | `run03_repeat_v1_2026-10-02` | **повтор** `v1:2026-10-02` | 75 | 0 | **0** | **0** | **0** | **146 / 146** | **146 / 146** |
| 4 | `run04_v1_2026-10-03` | `v1:2026-10-03` | 66 | 0 | 66 | 0 | 0 | 212 / 212 | 212 / 212 |
| 5 | `run05_v1_2026-10-04` | `v1:2026-10-04` | 75 | 2 | 73 | 0 | 0 | 285 / 285 | 285 / 285 |
| 6 | `run06_v2_2026-10-02` | `v2:2026-10-02` — новый снимок суток | 75 | 0 | 1 | 3 | 1 | 286 / 285 | 290 / 286 |
| 7 | `run07_repeat_v2_2026-10-02` | **повтор** `v2:2026-10-02` | 75 | 0 | **0** | **0** | **0** | **286 / 285** | **290 / 286** |
| 8 | `run08_replay_v1_2026-10-02` | старый снимок `v1:2026-10-02` | 75 | 0 | 0 | 0 | 0 | 286 / 285 | 290 / 286 |
| 9 | `run09_broken_dup_2026-10-04` | `broken_dup:2026-10-04` | — | — | — | — | — | **failed** на `check_stg_quality` | — |
| 10 | `run10_broken_values_2026-10-04` | `broken_values:2026-10-04` | — | — | — | — | — | **failed** на `dbt_build_quarantine` | — |
| 11 | `run11_api_2026-12-01` | `api_20261204T152523:2026-12-01` (живой API) | 75 | 0 | 75 | 0 | 0 | 361 / 360 | 365 / 361 |
| 12 | `run12_replay_saved_api_2026-12-01` | **повтор** сохранённого ответа API как `file` | 75 | 0 | **0** | **0** | **0** | **361 / 360** | **365 / 361** |

- **Разные пакеты:** сутки 10-01, 10-02, 10-03, 10-04 и 12-01 загружаются последовательно, ODS растёт только на новые события.
- **Повтор:** запуски 3, 7, 12 повторяют уже загруженный вход — ноль изменений, число строк ODS и версий истории не меняется.
- **Уникальность ключа** после каждого запуска — в `evidence/NN_*.txt` (раздел «ODS: строки, уникальность»): `rows = distinct_event_ids`; в STG `rows = distinct_event_ids` для каждого корректного пакета; в истории `keys_with_many_current = 0`.
- В STG повтор не создаёт строк: `v1:2026-10-02` загружен трижды (`load_attempts = 3`), строк по-прежнему 75.

Итоговое состояние после всех запусков ([evidence/summary_layers_final.txt](evidence/summary_layers_final.txt)): ODS — 361 строка, 361 уникальный `event_id`, 360 активных, 1 удалённое; история — 365 версий, 361 актуальная, 0 ключей с несколькими актуальными версиями.

## 8. Проверки качества данных

Проверки выполняются в каждом запуске. Критичная ошибка переводит задачу в `failed`, следующие задачи получают `upstream_failed`, ODS не изменяется.

**STG** — Python, задача `check_stg_quality` ([quality.py](src/usgs_pipeline/quality.py)), результаты пишутся в `meta.dq_results`:

| Проверка | Уровень |
| :--- | :--- |
| `batch_not_empty` — в пакете есть записи | error |
| `completeness_vs_api_count` — записей столько, сколько сообщил источник | error |
| `event_id_not_null` | error |
| `event_id_unique` — нет дублей ключа внутри пакета | error |
| `feature_has_properties_and_geometry` | warn |

**ODS** — dbt-тесты ([schema.yml](dbt/models/ods/schema.yml), [tests/](dbt/tests/)):

| Объект | Тесты |
| :--- | :--- |
| `ods.earthquakes` | `unique` и `not_null` для `event_id`; `not_null` для времени, магнитуды и координат; диапазоны магнитуды, широты, долготы, глубины (`value_between`); `accepted_values` для `review_status` и `change_type`; `relationships` `batch_id` → `stg.load_batches` |
| `ods.earthquakes_rejected` | допустимые причины; **доля карантина в пакете ≤ `DQ_MAX_REJECT_SHARE` (5 %)** |
| История | одна актуальная версия на ключ; интервалы не пересекаются и идут встык; актуальные версии совпадают с ODS; `unique` `version_id` |

**Карантин.** Запись отправляется в `ods.earthquakes_rejected` с первой сработавшей причиной: `missing_event_id`, `duplicate_in_batch`, `unexpected_event_type`, `missing_event_time`, `missing_updated`, `missing_magnitude`, `magnitude_out_of_range` (вне −2…10), `missing_coordinates`, `coordinates_out_of_range`, `depth_out_of_range` (вне −10…800 км), `unexpected_status`, `outside_batch_window`. Пока доля карантина не больше 5 %, пакет загружается без этих записей; иначе — `failed`.

**Подтверждения:**

- Успех: все проверки проходят в запусках 1–8, 11, 12 ([лог STG](evidence/task_logs/run01_v1_2026-10-01__check_stg_quality.log), [лог ODS: PASS=19](evidence/task_logs/run06_v2_2026-10-02__dbt_build_ods.log)).
- Карантин ниже порога: запуск 5 — 2 записи (`coordinates_out_of_range`, `missing_magnitude`), пакет загружен ([лог](evidence/task_logs/run05_v1_2026-10-04__dbt_build_quarantine.log)).
- Нарушение 1: дубль `event_id` → `event_id_unique failed=1` → `check_stg_quality` **failed** ([лог](evidence/task_logs/run09_broken_dup_2026-10-04__check_stg_quality.log), [скриншот](evidence/screenshots/02_graph_run09_dq_fail_duplicate.png)).
- Нарушение 2: 8 из 75 записей в карантине (10,7 %) → тест `assert_reject_share_below_threshold` FAIL → `dbt_build_quarantine` **failed** ([лог](evidence/task_logs/run10_broken_values_2026-10-04__dbt_build_quarantine.log), [скриншот](evidence/screenshots/03_graph_run10_dq_fail_reject_share.png)).
- Все результаты STG по запускам: [evidence/summary_dq_results.txt](evidence/summary_dq_results.txt).

## 9. Дополнительно: SCD2

Реализовано через **dbt snapshot** [earthquakes_history](dbt/snapshots/earthquakes_history.yml) (стратегия `timestamp`) поверх `ods.earthquakes`, представление — [earthquakes_scd2](dbt/models/ods/earthquakes_scd2.sql).

- **Сущность и бизнес-ключ:** землетрясение, `event_id`.
- **Версии и интервалы:** `valid_from` / `valid_to` (`[from, to)`), `valid_to IS NULL` и `is_current = true` — актуальная версия.
- **Что задаёт границы истории:** `version_ts` из ODS — **время изменения события в USGS** (`properties.updated`). Если изменение нельзя датировать временем источника (удаление, восстановление, правка без нового `updated`), используется момент снимка `metadata.generated`, в котором изменение обнаружено. Это бизнес-время, а не время загрузки.
- **Удаления:** не удаляют историю. Создаётся новая версия с `is_deleted = true`, прежняя закрывается.
- **Повтор:** новая версия появляется только при росте `version_ts`. ODS при повторе не меняется, поэтому лишних версий нет (запуски 7, 8, 12: 290 → 290, 365 → 365).
- Ограничения целостности проверяются тестами при каждом запуске (раздел 8).

Демонстрация — снимок `v2` за 2026-10-02 ([evidence/summary_scd2_changes.txt](evidence/summary_scd2_changes.txt)):

```text
  event_id   |     valid_from      |      valid_to       | is_current | change_type | is_deleted | magnitude | review_status |   batch_id
-------------+---------------------+---------------------+------------+-------------+------------+-----------+---------------+---------------
 us6000demo1 | 2026-10-02 07:09:07 | 2026-12-04 15:08:52 | f          | insert      | f          |      4.60 | automatic     | v1:2026-10-02
 us6000demo1 | 2026-12-04 15:08:52 |                     | t          | delete      | t          |      4.60 | automatic     | v2:2026-10-02
 us6000tyzg  | 2026-10-27 00:09:37 |                     | t          | insert      | f          |      4.90 | reviewed      | v2:2026-10-02
 us6000u16c  | 2026-10-02 00:44:06 | 2026-11-14 04:42:19 | f          | insert      | f          |      4.30 | automatic     | v1:2026-10-02
 us6000u16c  | 2026-11-14 04:42:19 |                     | t          | update      | f          |      4.50 | reviewed      | v2:2026-10-02
 us6000u16d  | 2026-10-02 01:12:33 | 2026-10-20 01:11:29 | f          | insert      | f          |      4.90 | automatic     | v1:2026-10-02
 us6000u16d  | 2026-10-20 01:11:29 |                     | t          | update      | f          |      4.60 | reviewed      | v2:2026-10-02
 us6000u16f  | 2026-10-02 01:24:15 | 2026-10-21 22:56:30 | f          | insert      | f          |      4.10 | automatic     | v1:2026-10-02
 us6000u16f  | 2026-10-21 22:56:30 |                     | t          | update      | f          |      4.20 | reviewed      | v2:2026-10-02
```

Например, у `us6000u16c` предварительная магнитуда 4.30 (`automatic`) действовала до 2026-11-14 04:42:19 — момента пересмотра в USGS. Прежняя версия закрыта этим временем, новая (4.50, `reviewed`) — актуальная. `us6000demo1` пропал из свежего снимка: версия закрыта, добавлена версия-удаление. `us6000tyzg` — опоздавшая запись, одна версия.

## 10. Дополнительно: dbt

Проект — [dbt/](dbt/), запускается из DAG тремя задачами `BashOperator` (`dbt build` = модели + их тесты). dbt установлен в отдельное окружение `/opt/dbt-venv` внутри образа ([Dockerfile](Dockerfile)), чтобы не конфликтовать с зависимостями Airflow. Идентификатор пакета передаётся как `--vars "{batch_id: ...}"`.

| Модель | Материализация | Зависимости | Почему так |
| :--- | :--- | :--- | :--- |
| `int_usgs_events_typed` | ephemeral | `source('stg','load_batches')`, `source('stg','usgs_events_raw')` | Зависит от текущего пакета, хранить её незачем |
| `earthquakes_rejected` | incremental, `delete+insert` по `batch_id` | `ref('int_usgs_events_typed')` | Накопление карантина по пакетам, повтор пакета заменяет его строки |
| `earthquakes` | incremental, `delete+insert` по `event_id` | `ref('int_usgs_events_typed')`, `source(...)`, `{{ this }}` | Инкремент: применяются только изменения пакета |
| `earthquakes_history` | snapshot (timestamp) | `ref('earthquakes')` | SCD2 |
| `earthquakes_scd2` | view | `ref('earthquakes_history')` | Удобные имена полей и `is_current` |

Lineage: `stg.load_batches`, `stg.usgs_events_raw` → `int_usgs_events_typed` → `earthquakes_rejected`, `earthquakes` → `earthquakes_history` → `earthquakes_scd2`. Логи выполнения: [ODS](evidence/task_logs/run06_v2_2026-10-02__dbt_build_ods.log), [история](evidence/task_logs/run06_v2_2026-10-02__dbt_build_history.log), [скриншот лога](evidence/screenshots/05_log_run06_dbt_build_history.png).

## 11. Подтверждения

Все материалы — в [evidence/](evidence/), описание — в [evidence/README.md](evidence/README.md).

| Сценарий | Материалы |
| :--- | :--- |
| Успешный запуск | [Graph](evidence/screenshots/01_graph_run06_v2_success.png), [Grid всех запусков](evidence/screenshots/04_grid_all_runs.png), [логи задач run01](evidence/task_logs/), [результат](evidence/01_initial_v1_2026-10-01.txt) |
| Повтор тех же данных | [до](evidence/02_increment_v1_2026-10-02.txt) / [после](evidence/03_repeat_v1_2026-10-02.txt), [до](evidence/06_changes_v2_2026-10-02.txt) / [после](evidence/07_repeat_v2_2026-10-02.txt), [журнал запусков](evidence/summary_batch_runs.txt) |
| Инкремент и изменения | [run06](evidence/06_changes_v2_2026-10-02.txt), [SCD2](evidence/summary_scd2_changes.txt), [API и повтор ответа](evidence/12_replay_saved_api_response.txt) |
| Качество | [успех и ошибки STG](evidence/summary_dq_results.txt), [failed: дубль](evidence/09_dq_fail_duplicate_id.txt), [failed: доля карантина](evidence/10_dq_fail_reject_share.txt) |

## 12. Структура

```text
hw-2/
├── README.md
├── .env.example            # шаблон настроек, .env в Git не попадает
├── .gitignore
├── Dockerfile              # Airflow 2.10.5 + dbt в /opt/dbt-venv
├── docker-compose.yml      # dwh, airflow-db, airflow-init, webserver, scheduler
├── requirements.txt        # зависимости dbt
├── dags/usgs_earthquakes_dwh.py
├── src/usgs_pipeline/      # extract, загрузка STG, проверки STG, метрики
├── sql/
│   ├── init_dwh.sql        # схемы stg/ods/meta и таблицы STG и META
│   └── checks/             # запросы для чтения результатов
├── dbt/                    # модели ODS, snapshot SCD2, тесты, макросы
├── sample_data/            # реальные ответы API и снимки для демонстрации + генератор
├── scripts/                # run_dag.sh, psql.sh, demo.sh
└── evidence/               # результаты запусков, логи, скриншоты
```

## 13. Ограничения

- Окно пакета — сутки по времени события. Если USGS сдвинет время события через полночь, событие будет помечено удалённым в одних сутках и вставлено (`restore`/`insert`) в других после их переобработки.
- Удаления видны только при переобработке окна: инкремент по одному окну не знает об изменениях в других сутках. В режиме `@daily` поможет периодическая переобработка последних N суток (отдельный DAG или `Clear` старых запусков).
- `dbt snapshot` хранит `dbt_valid_from`/`dbt_valid_to` как `timestamp` без часового пояса (dbt выводит об этом предупреждение). Значения — в UTC: часовой пояс БД — UTC.
