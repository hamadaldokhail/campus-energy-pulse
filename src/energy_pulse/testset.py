"""Small hand-written test sets with known results (kept apart from the demo data).

reference_example/  the guide's example, message for message:
    one window of four intervals (M-T1, 09:00-10:00 local on 2026-11-01), threshold 20 kWh
    expected: 22 kWh / 50% before the correction and the late reading,
              50 kWh / 75% / 1 spike interval / 1 quarantined record at the end
acceptance/         two buildings, two local days; one batch per situation
    (duplicate, invalid records, correction, stale revision, conflict,
     an old revision re-sent, a late reading that lands on the previous day)

Run ``python -m energy_pulse.testset data/test_set`` to rebuild the files.
"""
from __future__ import annotations

import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .config import DatasetManifest
from .generator import write_schedule

REGISTRY = [
    ("M-T1", "B-T1", "Test Building One", "academic", 20.0),
    ("M-T2", "B-T2", "Test Building Two", "residential", 50.0),
]
SCHEDULE = {
    "B-T1": {**{d: ("08:00", "17:00") for d in ["Sun", "Mon", "Tue", "Wed", "Thu"]}, "Fri": None, "Sat": None},
    "B-T2": {d: ("00:00", "24:00") for d in ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]},
}


def utc(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc)


def ev(event_id, meter_id, interval_start, received_at, kwh, revision=1, drop=()):
    m = {
        "event_id": event_id,
        "meter_id": meter_id,
        "interval_start": interval_start,
        "received_at": received_at,
        "kwh": kwh,
        "revision": revision,
    }
    for k in drop:
        m.pop(k)
    return m


# ---------------------------------------------------------------------------
REFERENCE_WINDOW = ["2026-11-01T06:00:00Z", "2026-11-01T06:15:00Z", "2026-11-01T06:30:00Z", "2026-11-01T06:45:00Z"]
REFERENCE_EVENTS = [
    # step 1: two valid readings, 10 and 12 kWh                       -> batch b20261101T0600Z
    ev("ref-001", "M-T1", "2026-11-01T06:00:00Z", "2026-11-01T06:16:05Z", 10.0),
    ev("ref-002", "M-T1", "2026-11-01T06:15:00Z", "2026-11-01T06:31:10Z", 12.0),
    # step 2: the 10 kWh event is sent again (same event_id)           -> batch b20261101T0700Z
    ev("ref-001", "M-T1", "2026-11-01T06:00:00Z", "2026-11-01T06:16:05Z", 10.0) | {"received_at": "2026-11-01T07:05:00Z"},
    # step 3: a -4 kWh reading for another interval
    ev("ref-003", "M-T1", "2026-11-01T06:30:00Z", "2026-11-01T07:10:00Z", -4.0),
    # step 4: the 12 kWh reading is corrected to 16 kWh (revision 2)   -> batch b20261101T0800Z
    ev("ref-004", "M-T1", "2026-11-01T06:15:00Z", "2026-11-01T08:20:00Z", 16.0, 2),
    # step 5: a late 24 kWh reading for interval 4                     -> batch b20261101T0900Z
    ev("ref-005", "M-T1", "2026-11-01T06:45:00Z", "2026-11-01T09:40:00Z", 24.0),
]
REFERENCE_EXPECTED = {
    "threshold_kwh": 20.0,
    "after_step_3": {"batch_id": "b20261101T0700Z", "total_kwh": 22.0, "coverage_pct": 50.0},
    "final": {"total_kwh": 50.0, "coverage_pct": 75.0, "spike_intervals": 1, "quarantined_records": 1},
}

# ---------------------------------------------------------------------------
ACCEPTANCE_EVENTS = [
    # batch A  b20261101T0600Z  (07:00 UTC = 10:00 local): first readings of both buildings
    ev("acc-a01", "M-T1", "2026-11-01T05:45:00Z", "2026-11-01T06:01:00Z", 8.0),
    ev("acc-a02", "M-T1", "2026-11-01T06:00:00Z", "2026-11-01T06:16:00Z", 10.0),
    ev("acc-a03", "M-T2", "2026-11-01T06:00:00Z", "2026-11-01T06:17:00Z", 30.0),
    ev("acc-a04", "M-T1", "2026-11-01T06:15:00Z", "2026-11-01T06:31:00Z", 12.0),
    ev("acc-a05", "M-T2", "2026-11-01T06:15:00Z", "2026-11-01T06:32:00Z", 31.0),
    # batch B  b20261101T0700Z: a redelivery, invalid records, a revision 2 that arrives before revision 1
    ev("acc-a02", "M-T1", "2026-11-01T06:00:00Z", "2026-11-01T07:02:00Z", 10.0),
    ev("acc-b01", "M-T1", "2026-11-01T06:45:00Z", "2026-11-01T07:03:00Z", 13.0),
    ev("acc-b02", "M-T2", "2026-11-01T06:30:00Z", "2026-11-01T07:05:00Z", 33.0, 2),
    ev("acc-b03", "M-T1", "2026-11-01T07:07:00Z", "2026-11-01T07:30:00Z", 9.0),  # not aligned
    ev("acc-b04", "M-ZZZ", "2026-11-01T06:30:00Z", "2026-11-01T07:31:00Z", 9.0),  # unknown meter
    ev("acc-b05", "M-T2", "2026-11-01T06:45:00Z", "2026-11-01T07:32:00Z", -2.5),  # negative, only message for its key
    ev("acc-b06", "M-T1", "2026-11-01T06:30:00Z", "2026-11-01T07:33:00Z", 11.0, drop=("kwh",)),  # kwh missing
    ev("acc-b07", "M-T2", "2026-11-01T06:15:00Z", "2026-11-01T07:34:00Z", -5.0, 2),  # invalid correction attempt
    # batch C  b20261101T0800Z: correction for B-T1; stale revision and a conflict for B-T2
    ev("acc-c01", "M-T1", "2026-11-01T06:15:00Z", "2026-11-01T08:20:00Z", 16.0, 2),
    ev("acc-c02", "M-T2", "2026-11-01T06:30:00Z", "2026-11-01T08:25:00Z", 29.0, 1),
    ev("acc-c03", "M-T2", "2026-11-01T06:00:00Z", "2026-11-01T08:30:00Z", 35.0, 1),
    # batch D  b20261101T1000Z: the old revision 1 (12 kWh) is re-sent under a new event_id
    ev("acc-d01", "M-T1", "2026-11-01T06:15:00Z", "2026-11-01T10:05:00Z", 12.0, 1),
    # batch E  b20261102T0500Z (08:00 local on 11-02): a late reading for 23:45 local on 11-01
    ev("acc-e01", "M-T1", "2026-11-02T04:45:00Z", "2026-11-02T05:01:00Z", 7.5),
    ev("acc-e02", "M-T2", "2026-11-02T04:45:00Z", "2026-11-02T05:02:00Z", 28.0),
    ev("acc-e03", "M-T1", "2026-11-01T20:45:00Z", "2026-11-02T05:10:00Z", 9.0),
    # batch F  b20261102T0600Z
    ev("acc-f01", "M-T1", "2026-11-02T05:45:00Z", "2026-11-02T06:01:00Z", 9.5),
]
ACCEPTANCE_EXPECTED = {
    "batches": {
        "A": "b20261101T0600Z",
        "B": "b20261101T0700Z",
        "C": "b20261101T0800Z",
        "D": "b20261101T1000Z",
        "E": "b20261102T0500Z",
        "F": "b20261102T0600Z",
    },
    "replay_batch": "b20261101T0600Z",
    "resume_stop_after": 3,
    "correction": {"meter_id": "M-T1", "interval_start": "2026-11-01T06:15:00Z", "before_kwh": 12.0, "after_kwh": 16.0,
                   "building_id": "B-T1", "unaffected_building_id": "B-T2", "local_date": "2026-11-01"},
    "stale_revision": {"meter_id": "M-T2", "interval_start": "2026-11-01T06:30:00Z", "kwh": 33.0, "revision": 2},
    "conflict": {"meter_id": "M-T2", "interval_start": "2026-11-01T06:00:00Z", "kept_kwh": 30.0, "rejected_kwh": 35.0},
    "invalid_correction": {"meter_id": "M-T2", "interval_start": "2026-11-01T06:15:00Z", "kwh": 31.0},
    "late": {"meter_id": "M-T1", "interval_start": "2026-11-01T20:45:00Z", "belongs_to": "2026-11-01", "arrives_on": "2026-11-02",
             "batch_id": "b20261102T0500Z", "building_id": "B-T1"},
    "quarantine_reasons": {"NOT_15_MIN_ALIGNED": 1, "UNKNOWN_METER": 1, "NEGATIVE_KWH": 2, "MISSING_FIELD:kwh": 1},
    "never_counted_keys": [["M-T2", "2026-11-01T06:45:00Z"], ["M-T1", "2026-11-01T06:30:00Z"]],
    "leakage": {"meter_id": "M-T1", "prediction_at": "2026-11-01T07:00:00Z",
                "expected": {"last_known_kwh": 12.0, "avg_kwh_last_4_intervals": 11.0, "readings_in_last_4_intervals": 2}},
}


def _write(dir_: Path, name: str, events: list[dict], expected: dict, days: int, description: str) -> None:
    dir_.mkdir(parents=True, exist_ok=True)
    events = sorted(events, key=lambda m: m["received_at"])
    with open(dir_ / "meter_events.jsonl", "w", encoding="utf-8", newline="\n") as fh:
        for m in events:
            fh.write(json.dumps(m) + "\n")
    with open(dir_ / "meter_registry.csv", "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["meter_id", "building_id", "building_name", "building_type", "high_kwh_threshold"])
        w.writerows(REGISTRY)
    write_schedule(dir_ / "building_schedule.csv", SCHEDULE)
    start = datetime(2026, 10, 31, 21, 0, tzinfo=timezone.utc)  # 2026-11-01 00:00 Asia/Riyadh
    DatasetManifest(name, start, start + timedelta(days=days), description=description).save(dir_)
    (dir_ / "expected.json").write_text(json.dumps(expected, indent=2) + "\n", encoding="utf-8")


def build(root: str | Path) -> None:
    root = Path(root)
    _write(root / "reference_example", "reference_example", REFERENCE_EVENTS, REFERENCE_EXPECTED, 1,
           "The guide's reference example: one window of four intervals, threshold 20 kWh")
    _write(root / "acceptance", "acceptance", ACCEPTANCE_EVENTS, ACCEPTANCE_EXPECTED, 2,
           "Hand-written cases for the six acceptance tests")


if __name__ == "__main__":  # pragma: no cover
    import sys

    build(sys.argv[1] if len(sys.argv) > 1 else "data/test_set")
