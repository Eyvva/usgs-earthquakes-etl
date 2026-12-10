import os
from pathlib import Path

DWH_CONN_ID = "dwh_postgres"  # Airflow Connection, задаётся AIRFLOW_CONN_DWH_POSTGRES
PIPELINE_NAME = "usgs_earthquakes"

AIRFLOW_HOME = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))
SAMPLE_DIR = AIRFLOW_HOME / "sample_data" / "usgs"   # фиксированные снимки из репозитория (read-only)
LANDING_DIR = AIRFLOW_HOME / "data" / "usgs"         # сохранённые ответы API (вне Git)


def env(name, default=None, cast=str):
    value = os.getenv(name, default)
    if value in (None, ""):
        raise RuntimeError(f"Environment variable {name} is not set, compare .env with .env.example")
    return cast(value)


def api_settings():
    return {
        "base_url": env("USGS_API_BASE_URL").rstrip("/"),
        "min_magnitude": env("USGS_MIN_MAGNITUDE", cast=float),
        "page_size": env("USGS_PAGE_SIZE", "500", cast=int),
        "timeout": env("USGS_TIMEOUT_SECONDS", "30", cast=float),
        "max_attempts": env("USGS_MAX_ATTEMPTS", "4", cast=int),
    }
