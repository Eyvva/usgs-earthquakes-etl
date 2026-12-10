"""Builds the fixed input snapshots for the demo from real USGS API captures.

Input:  sample_data/usgs/api_capture/<date>.geojson - real responses of
        GET /fdsnws/event/1/query?format=geojson&starttime=<date>&endtime=<date+1>
            &minmagnitude=2.5&eventtype=earthquake&orderby=time-asc
        captured on 2026-12-04 (see metadata.url / metadata.generated in each file).

Output: sample_data/usgs/<snapshot>/<date>.geojson - one file per batch.

    v1/2026-10-01, v1/2026-10-03   real captures, unchanged
    v1/2026-10-02                  "early" state of the day (as if extracted on 2026-10-03 06:00 UTC):
                                   3 events still automatic with a preliminary magnitude,
                                   1 event not yet published (late arrival),
                                   1 extra event that USGS later deleted
    v2/2026-10-02                  real capture (final state of the same day)
    v1/2026-10-04                  real capture with 2 corrupted records (quarantine demo, 2.7 % < 5 %)
    broken_dup/2026-10-04          real capture with a duplicated event id (critical DQ failure in STG)
    broken_values/2026-10-04       real capture with 8 corrupted records (10.7 % > 5 % -> critical DQ failure in ODS)

The script is deterministic: running it again produces byte-identical files.
Usage: python3 sample_data/make_snapshots.py
"""

import copy
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent / "usgs"
CAPTURE = ROOT / "api_capture"


def load(date):
    return json.loads((CAPTURE / f"{date}.geojson").read_text(encoding="utf-8"))


def save(doc, snapshot, date):
    doc["metadata"]["count"] = len(doc["features"])
    target = ROOT / snapshot / f"{date}.geojson"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(f"{target.relative_to(ROOT.parent)}: {len(doc['features'])} events")


def ms(text):
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp() * 1000)


def early_version(feature, magnitude_delta):
    """Preliminary automatic solution published ~20 minutes after the event."""
    early = copy.deepcopy(feature)
    props = early["properties"]
    props["mag"] = round(props["mag"] + magnitude_delta, 2)
    props["status"] = "automatic"
    props["updated"] = props["time"] + 20 * 60 * 1000
    props["title"] = f"M {props['mag']} - {props['place']}"
    return early


def build_v1_day2():
    doc = load("2026-10-02")
    doc["metadata"]["generated"] = ms("2026-10-03T06:00:00")
    doc["metadata"]["note"] = "Derived early snapshot, see sample_data/make_snapshots.py"
    features = doc["features"]

    # 1) three events were still "automatic" with a different magnitude
    for index, delta in ((0, -0.2), (1, 0.3), (2, -0.1)):
        features[index] = early_version(features[index], delta)

    # 2) late arrival: event #5 had not been published yet
    late = features.pop(5)
    print(f"  late arrival (absent in v1): {late['id']}")

    # 3) event that existed in the early snapshot but was deleted by USGS later
    ghost = early_version(features[10], 0.0)
    ghost["id"] = "us6000demo1"
    ghost["properties"].update(
        code="6000demo1",
        ids=",us6000demo1,",
        url="https://earthquake.usgs.gov/earthquakes/eventpage/us6000demo1",
        detail="https://earthquake.usgs.gov/fdsnws/event/1/query?eventid=us6000demo1&format=geojson",
        time=ghost["properties"]["time"] + 60 * 1000,
        updated=ghost["properties"]["time"] + 21 * 60 * 1000,
    )
    features.insert(11, ghost)
    return doc


def corrupt(doc, count):
    """Breaks `count` records in different ways (every 9th record starting from #3)."""
    damage = [
        lambda f: f["geometry"]["coordinates"].__setitem__(1, 95.0),        # latitude out of range
        lambda f: f["properties"].__setitem__("mag", None),                 # missing magnitude
        lambda f: f["properties"].__setitem__("mag", 12.4),                 # magnitude out of range
        lambda f: f["geometry"].__setitem__("coordinates", []),             # missing coordinates
    ]
    for n in range(count):
        damage[n % len(damage)](doc["features"][3 + 9 * n])
    doc["metadata"]["note"] = f"{count} records corrupted on purpose, see sample_data/make_snapshots.py"
    return doc


def main():
    save(load("2026-10-01"), "v1", "2026-10-01")
    save(build_v1_day2(), "v1", "2026-10-02")
    save(load("2026-10-03"), "v1", "2026-10-03")
    save(corrupt(load("2026-10-04"), 2), "v1", "2026-10-04")
    save(load("2026-10-02"), "v2", "2026-10-02")

    duplicated = load("2026-10-04")
    duplicated["features"].insert(1, copy.deepcopy(duplicated["features"][0]))
    duplicated["metadata"]["note"] = "Event id duplicated on purpose, see sample_data/make_snapshots.py"
    save(duplicated, "broken_dup", "2026-10-04")

    save(corrupt(load("2026-10-04"), 8), "broken_values", "2026-10-04")


if __name__ == "__main__":
    main()
