"""
### USGS earthquakes → DWH (stg → ods → SCD2 history)

Один запуск обрабатывает **один пакет** — снимок каталога USGS за одни сутки по времени события
`[date, date + 1 day)`.

| Задача | Слой | Что делает |
|---|---|---|
| `resolve_batch` | — | Определяет окно, источник и детерминированный `batch_id = <snapshot>:<date>` |
| `extract_source` | landing | API → сохранённый файл ответа, либо проверка фиксированного файла снимка |
| `load_stg` | STG | Файл → `stg.usgs_events_raw` (JSONB), замена строк пакета в одной транзакции |
| `check_stg_quality` | STG | Критичные проверки: полнота, not null и уникальность `event_id` |
| `dbt_build_quarantine` | ODS | dbt: невалидные записи → `ods.earthquakes_rejected` + тест доли карантина |
| `dbt_build_ods` | ODS | dbt: инкрементальный merge пакета в `ods.earthquakes` + тесты |
| `dbt_build_history` | ODS | dbt snapshot: SCD2 `ods.earthquakes_history`, view `ods.earthquakes_scd2` + тесты |
| `finalize_batch` | meta | Метрики запуска, статус пакета, водяной знак |

**Параметры (conf):** `source` = `api` | `file`, `snapshot` (для `file`), `date` (YYYY-MM-DD;
по умолчанию — начало data interval).
"""

from __future__ import annotations

import logging
import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from usgs_pipeline import config

log = logging.getLogger(__name__)

DBT_BIN = "/opt/dbt-venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/dbt"
BATCH_XCOM = "{{ ti.xcom_pull(task_ids='resolve_batch')['batch_id'] }}"


def dwh_connection():
    return PostgresHook(postgres_conn_id=config.DWH_CONN_ID).get_conn()


def dbt_task(task_id: str, select: str, doc: str) -> BashOperator:
    """dbt build = модели + их тесты; падение теста (severity error) → задача failed."""
    return BashOperator(
        task_id=task_id,
        doc_md=doc,
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && {DBT_BIN} build --select {select} "
            "--indirect-selection buildable "
            "--vars \"{batch_id: '$BATCH_ID', max_reject_share: $DQ_MAX_REJECT_SHARE}\""
        ),
        env={"BATCH_ID": BATCH_XCOM},
        append_env=True,
        # Ошибки здесь — в основном проваленные тесты качества: повтор их не исправит
        retries=0,
    )


@dag(
    dag_id="usgs_earthquakes_dwh",
    description="USGS earthquakes: API/snapshot → stg (raw) → ods (typed, incremental) → SCD2 history",
    # Пустое USGS_DAG_SCHEDULE = только ручные запуски (воспроизводимое демо); "@daily" — ежедневный инкремент из API
    schedule=os.getenv("USGS_DAG_SCHEDULE") or None,
    start_date=pendulum.datetime(2026, 10, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,  # пакеты применяются к ODS строго по очереди
    default_args={
        "owner": "de-hw2",
        "retries": 1,
        "retry_delay": timedelta(seconds=20),
    },
    params={
        "source": Param(
            config.env("USGS_DEFAULT_SOURCE", "api"), enum=["api", "file"],
            description="api — запрос к USGS и сохранение ответа; file — готовый снимок",
        ),
        "snapshot": Param(
            "v1", type="string",
            description="Для source=file: папка снимка в sample_data/usgs или data/usgs (v1, v2, api_...)",
        ),
        "date": Param(
            None, type=["null", "string"],
            description="Сутки события YYYY-MM-DD; по умолчанию — data_interval_start",
        ),
    },
    render_template_as_native_obj=False,
    tags=["hw2", "usgs", "dbt", "scd2"],
    doc_md=__doc__,
)
def usgs_earthquakes_dwh():

    @task
    def resolve_batch() -> dict:
        context = get_current_context()
        params = context["params"]
        day = pendulum.parse(params["date"], tz="UTC") if params.get("date") else context["data_interval_start"]
        window_start = day.in_timezone("UTC").start_of("day")
        window_end = window_start.add(days=1)
        if params["source"] == "api":
            # Каждое обращение к API — новый снимок; его ответ сохраняется и может быть переигран как file
            started = pendulum.instance(context["dag_run"].start_date).in_timezone("UTC")
            snapshot = "api_" + started.format("YYYYMMDDTHHmmss")
        else:
            snapshot = params["snapshot"]
        batch = {
            "batch_id": f"{snapshot}:{window_start.to_date_string()}",
            "source_type": params["source"],
            "snapshot": snapshot,
            "date": window_start.to_date_string(),
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
        }
        log.info("Batch: %s", batch)
        return batch

    @task(retries=3, retry_delay=timedelta(seconds=30), retry_exponential_backoff=True)
    def extract_source(batch: dict) -> dict:
        from usgs_pipeline import source

        file_name = f"{batch['date']}.geojson"
        try:
            if batch["source_type"] == "api":
                doc = source.fetch_api(
                    config.api_settings(),
                    pendulum.parse(batch["window_start"]), pendulum.parse(batch["window_end"]),
                )
                path = config.LANDING_DIR / batch["snapshot"] / file_name
                source.save_document(doc, path)
                log.info("API response saved to %s", path)
            else:
                candidates = [d / batch["snapshot"] / file_name for d in (config.SAMPLE_DIR, config.LANDING_DIR)]
                path = next((p for p in candidates if p.exists()), candidates[0])
                doc = source.read_document(path)
        except source.SourceError as error:
            raise AirflowFailException(str(error)) from error  # повтор не поможет
        info = source.describe(doc, path)
        log.info("Extracted: %s", info)
        return info

    @task
    def load_stg(batch: dict, file_info: dict) -> dict:
        from usgs_pipeline import source, stg

        doc = source.read_document(source.Path(file_info["path"]))
        conn = dwh_connection()
        try:
            return stg.load_batch(conn, batch, doc, file_info, get_current_context()["run_id"])
        finally:
            conn.close()

    @task(retries=0)
    def check_stg_quality(batch: dict) -> dict:
        from usgs_pipeline import quality

        conn = dwh_connection()
        try:
            return quality.check_stg_batch(conn, batch["batch_id"], get_current_context()["run_id"])
        except quality.DataQualityError as error:
            raise AirflowFailException(str(error)) from error
        finally:
            conn.close()

    @task
    def finalize_batch(batch: dict) -> dict:
        from usgs_pipeline import meta

        context = get_current_context()
        conn = dwh_connection()
        try:
            return meta.finalize_batch(
                conn, batch, context["run_id"], context["dag_run"].start_date, config.PIPELINE_NAME
            )
        finally:
            conn.close()

    batch = resolve_batch()
    file_info = extract_source(batch)
    stg_loaded = load_stg(batch, file_info)
    stg_checked = check_stg_quality(batch)

    quarantine = dbt_task(
        "dbt_build_quarantine", "earthquakes_rejected",
        "Невалидные записи пакета → `ods.earthquakes_rejected`; тест: доля карантина ≤ DQ_MAX_REJECT_SHARE",
    )
    ods = dbt_task(
        "dbt_build_ods", "earthquakes",
        "Инкрементальный merge пакета в `ods.earthquakes` (insert/update/delete/restore) + тесты dbt",
    )
    history = dbt_task(
        "dbt_build_history", "earthquakes_history earthquakes_scd2",
        "dbt snapshot (SCD2) `ods.earthquakes_history` + view `ods.earthquakes_scd2` + тесты интервалов",
    )

    stg_loaded >> stg_checked >> quarantine >> ods >> history >> finalize_batch(batch)


usgs_earthquakes_dwh()
