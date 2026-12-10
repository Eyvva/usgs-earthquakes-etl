"""Extract: USGS API (with pagination and retries) or a fixed snapshot file."""

import json
import logging
import time
from pathlib import Path

import requests

log = logging.getLogger(__name__)
RETRYABLE_STATUSES = {429, 500, 502, 503, 504}


class SourceError(RuntimeError):
    """Input cannot be used: missing file, invalid document, API rejected the request."""


def _request_json(session, url, params, timeout, max_attempts):
    for attempt in range(1, max_attempts + 1):
        try:
            response = session.get(url, params=params, timeout=timeout)
            if response.status_code not in RETRYABLE_STATUSES:
                if response.status_code >= 400:
                    raise SourceError(f"USGS API rejected the request: HTTP {response.status_code} {response.text[:300]}")
                return response.json()
            problem = f"HTTP {response.status_code}"
        except (requests.ConnectionError, requests.Timeout) as error:
            problem = type(error).__name__
        log.warning("USGS API attempt %s/%s failed: %s", attempt, max_attempts, problem)
        if attempt < max_attempts:
            time.sleep(2 ** (attempt - 1))
    # Сетевую ошибку отдаём наружу обычным исключением — её повторит Airflow (retries задачи)
    raise ConnectionError(f"USGS API unavailable after {max_attempts} attempts: {url}")


def fetch_api(settings, window_start, window_end):
    """Downloads all events with event time in [window_start, window_end) as one FeatureCollection."""
    filters = {
        "format": "geojson",
        "starttime": window_start.isoformat(),
        "endtime": window_end.isoformat(),
        "minmagnitude": settings["min_magnitude"],
        "eventtype": "earthquake",
    }
    base = settings["base_url"]
    features, generated, url = [], None, None
    with requests.Session() as session:
        expected = _request_json(session, f"{base}/count", filters, settings["timeout"], settings["max_attempts"])["count"]
        log.info("USGS /count: %s events in [%s, %s)", expected, window_start, window_end)
        while len(features) < expected:
            page = _request_json(
                session, f"{base}/query",
                {**filters, "orderby": "time-asc", "limit": settings["page_size"], "offset": len(features) + 1},
                settings["timeout"], settings["max_attempts"],
            )
            generated = generated or page["metadata"]["generated"]
            url = url or page["metadata"]["url"]
            if not page["features"]:
                break
            features.extend(page["features"])
            log.info("USGS /query: received %s of %s", len(features), expected)
    if generated is None:  # пустое окно: ответа /query не было
        generated = int(time.time() * 1000)
    return {
        "type": "FeatureCollection",
        "metadata": {"generated": generated, "url": url, "count": expected, "title": "USGS Earthquakes"},
        "features": features,
    }


def save_document(doc, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)  # атомарная замена: при повторе задачи файл не окажется недописанным


def read_document(path: Path):
    if not path.exists():
        raise SourceError(f"Snapshot file not found: {path}")
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise SourceError(f"Snapshot is not valid JSON: {path}: {error}") from error
    if doc.get("type") != "FeatureCollection" or not isinstance(doc.get("features"), list):
        raise SourceError(f"Snapshot is not a GeoJSON FeatureCollection: {path}")
    if not isinstance((doc.get("metadata") or {}).get("generated"), (int, float)):
        raise SourceError(f"Snapshot has no metadata.generated: {path}")
    return doc


def describe(doc, path):
    meta = doc["metadata"]
    return {
        "path": str(path),
        "generated_ms": int(meta["generated"]),
        "reported_count": meta.get("count"),
        "record_count": len(doc["features"]),
    }
