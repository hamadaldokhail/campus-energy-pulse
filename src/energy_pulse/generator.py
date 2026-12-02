"""Reproducible simulated data for Campus Energy Pulse.

Everything is driven by one ``random.Random(seed)`` so the same seed always
produces byte-identical files.  Nothing here describes a real university,
building or person.

Outputs (in ``out_dir``):
    meter_events.jsonl      one JSON message per line, in arrival (received_at) order
    meter_registry.csv      meter -> building, building type, spike threshold
    building_schedule.csv   7 rows per building (local opening hours, Asia/Riyadh)
    manifest.json           trial (metering) window, seed, display time zone
    generation_truth.json   what was injected (used only to check the pipeline)
"""
from __future__ import annotations

import csv
import json
import math
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from .config import DISPLAY_TZ, INTERVAL_MINUTES, DatasetManifest, format_utc, parse_utc

SEED = 2026
TRIAL_FIRST_LOCAL_DATE = date(2026, 11, 1)  # a Sunday (first working day of the Saudi week)
TRIAL_DAYS = 7

TZ = ZoneInfo(DISPLAY_TZ)
STEP = timedelta(minutes=INTERVAL_MINUTES)
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]  # index == date.weekday()

# meter_id, building_id, building_name, building_type, high_kwh_threshold (kWh per 15 min)
REGISTRY = [
    ("M-ENG-01", "B-ENG", "Engineering Hall", "academic", 40.0),
    ("M-LIB-01", "B-LIB", "Central Library", "library", 30.0),
    ("M-DRM-01", "B-DRM", "North Residence", "residential", 25.0),
]

# Local opening hours.  None = closed all day (written as empty open/close cells).
_WORKWEEK = ["Sun", "Mon", "Tue", "Wed", "Thu"]
SCHEDULE = {
    "B-ENG": {**{d: ("07:00", "18:00") for d in _WORKWEEK}, "Fri": None, "Sat": None},
    "B-LIB": {**{d: ("08:00", "22:00") for d in _WORKWEEK}, "Fri": None, "Sat": ("10:00", "18:00")},
    "B-DRM": {d: ("00:00", "24:00") for d in WEEKDAYS},
}


def local(y: int, mo: int, d: int, h: int = 0, mi: int = 0) -> datetime:
    """Local (Asia/Riyadh) wall time -> aware UTC datetime."""
    return datetime(y, mo, d, h, mi, tzinfo=TZ).astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Scripted scenarios: each one exercises a requirement of the guide.
# ---------------------------------------------------------------------------
ENG_HVAC_FAULT = [local(2026, 11, 3, 11, 0) + i * STEP for i in range(8)]  # spike moment
ENG_COMM_GAP = [local(2026, 11, 3, 15, 0) + i * STEP for i in range(4)]  # never delivered
ENG_CORRECTION_KEY = local(2026, 11, 4, 14, 0)
ENG_CORRECTION = {
    "rev1_kwh": 31.80,
    "rev2_kwh": 43.60,  # corrected above the 40 kWh threshold -> becomes a spike
    "rev2_received": local(2026, 11, 5, 9, 30) + timedelta(seconds=12),
    "stale_rev1_received": local(2026, 11, 5, 15, 10) + timedelta(seconds=40),
}
ENG_SHUTDOWN_DATE = date(2026, 11, 6)  # planned electrical isolation: genuine 0.0 kWh day
LIB_EXAM_PEAK = [local(2026, 11, 2, 19, 0) + i * STEP for i in range(8)]
LIB_BACKFILL = [local(2026, 11, 5, 10, 0) + i * STEP for i in range(24)]  # gateway offline 10:00-16:00
LIB_BACKFILL_RECEIVED = local(2026, 11, 6, 9, 10)  # buffered readings arrive the next day
LIB_FAILED_DATE = date(2026, 11, 7)  # meter failure: no readings at all that day


def _open_now(building_id: str, local_dt: datetime) -> bool:
    hours = SCHEDULE[building_id][WEEKDAYS[local_dt.weekday()]]
    if hours is None:
        return False
    (oh, om), (ch, cm) = (map(int, hours[0].split(":")), map(int, hours[1].split(":")))
    minute = local_dt.hour * 60 + local_dt.minute
    return oh * 60 + om <= minute < ch * 60 + cm


def _profile_kwh(building_id: str, start_utc: datetime, rng: random.Random) -> float:
    """Typical consumption of one 15-minute interval, in kWh (not cumulative)."""
    lt = start_utc.astimezone(TZ)
    h = lt.hour + lt.minute / 60
    open_now = _open_now(building_id, lt)
    if building_id == "B-ENG":
        value = 24 + 8 * math.sin(math.pi * (h - 7) / 11) if open_now else 9.0
        value += rng.gauss(0, 1.2)
    elif building_id == "B-LIB":
        if open_now and lt.weekday() == 5:  # Saturday short day
            value = 15 + 5 * math.sin(math.pi * (h - 10) / 8)
        elif open_now:
            value = 17 + 7 * math.sin(math.pi * (h - 8) / 14)
        else:
            value = 6.0
        value += rng.gauss(0, 1.0)
    else:  # residence: morning and evening peaks, a little higher at the weekend
        value = 11 + 5 * math.exp(-(((h - 7.5) / 1.2) ** 2)) + 11 * math.exp(-(((h - 21) / 2.2) ** 2))
        if lt.weekday() in (4, 5):
            value += 1.5
        value += rng.gauss(0, 1.5)
    return round(max(value, 0.3), 2)


class _Ids:
    def __init__(self, rng: random.Random):
        self.rng, self.used = rng, set()

    def new(self) -> str:
        while True:
            eid = f"evt-{self.rng.getrandbits(48):012x}"
            if eid not in self.used:
                self.used.add(eid)
                return eid


def _msg(event_id, meter_id, interval_start, received_at, kwh, revision) -> dict:
    return {
        "event_id": event_id,
        "meter_id": meter_id,
        "interval_start": interval_start if isinstance(interval_start, str) else format_utc(interval_start),
        "received_at": format_utc(received_at),
        "kwh": kwh,
        "revision": revision,
    }


def generate(out_dir: str | Path, seed: int = SEED, days: int = TRIAL_DAYS) -> dict:
    """Write the demo dataset to ``out_dir`` and return a summary of what was injected."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    ids = _Ids(rng)

    trial_start = local(TRIAL_FIRST_LOCAL_DATE.year, TRIAL_FIRST_LOCAL_DATE.month, TRIAL_FIRST_LOCAL_DATE.day)
    trial_end = trial_start + timedelta(days=days)
    n_intervals = int((trial_end - trial_start) / STEP)

    messages: list[dict] = []
    truth: dict = {
        "seed": seed,
        "regular_readings": 0,
        "missing_never_delivered": [],
        "late": 0,
        "duplicates": 0,
        "corrections": 0,
        "third_revisions": 0,
        "out_of_order_revisions": 0,
        "conflicts": 0,
        "same_value_new_id": 0,
        "invalid": {},
        "scenarios": {},
    }

    def note_invalid(reason: str) -> None:
        truth["invalid"][reason] = truth["invalid"].get(reason, 0) + 1

    scripted_keys = set()
    for ts in ENG_HVAC_FAULT + ENG_COMM_GAP + [ENG_CORRECTION_KEY]:
        scripted_keys.add(("M-ENG-01", ts))
    for ts in LIB_EXAM_PEAK + LIB_BACKFILL:
        scripted_keys.add(("M-LIB-01", ts))

    # Pick which regular readings get random stream anomalies.
    regular: list[tuple[str, str, datetime, float]] = []  # meter, building, start, kwh
    for meter_id, building_id, *_ in REGISTRY:
        for i in range(n_intervals):
            start = trial_start + i * STEP
            local_date = start.astimezone(TZ).date()
            if meter_id == "M-LIB-01" and local_date == LIB_FAILED_DATE:
                continue  # whole day without readings
            if meter_id == "M-ENG-01" and start in ENG_COMM_GAP:
                truth["missing_never_delivered"].append([meter_id, format_utc(start)])
                continue
            kwh = _profile_kwh(building_id, start, rng)
            if meter_id == "M-ENG-01" and local_date == ENG_SHUTDOWN_DATE:
                kwh = 0.0
            if meter_id == "M-ENG-01" and start in ENG_HVAC_FAULT:
                kwh = round(rng.uniform(44, 52), 2)
            if meter_id == "M-LIB-01" and start in LIB_EXAM_PEAK:
                kwh = round(rng.uniform(31, 35), 2)
            if meter_id == "M-ENG-01" and start == ENG_CORRECTION_KEY:
                kwh = ENG_CORRECTION["rev1_kwh"]
            regular.append((meter_id, building_id, start, kwh))

    for meter_id, building_id, start, kwh in regular:
        key = (meter_id, start)
        end = start + STEP
        on_time = end + timedelta(seconds=rng.randint(30, 480))
        if key in scripted_keys:
            received = on_time
            if meter_id == "M-LIB-01" and start in LIB_BACKFILL:
                received = LIB_BACKFILL_RECEIVED + timedelta(seconds=LIB_BACKFILL.index(start) * 7 + 3)
            messages.append(_msg(ids.new(), meter_id, start, received, kwh, 1))
            truth["regular_readings"] += 1
            continue

        roll = rng.random()
        if roll < 0.01:  # never delivered
            truth["missing_never_delivered"].append([meter_id, format_utc(start)])
            continue
        if roll < 0.012:  # the meter only ever sent garbage for this interval
            messages.append(_msg(ids.new(), meter_id, start, on_time, -round(rng.uniform(1, 6), 2), 1))
            note_invalid("NEGATIVE_KWH")
            truth["missing_never_delivered"].append([meter_id, format_utc(start)])
            continue

        received = on_time
        if rng.random() < 0.025:  # late arrival
            received = end + timedelta(hours=rng.uniform(2, 20))
            received = received.replace(microsecond=0)
            truth["late"] += 1
        event_id = ids.new()
        rev1 = _msg(event_id, meter_id, start, received, kwh, 1)
        messages.append(rev1)
        truth["regular_readings"] += 1

        if rng.random() < 0.03:  # redelivery of the very same event
            dup = dict(rev1)
            dup["received_at"] = format_utc(received + timedelta(seconds=rng.randint(120, 7200)))
            messages.append(dup)
            truth["duplicates"] += 1

        anomaly = rng.random()
        if anomaly < 0.015:  # provider correction (revision 2, sometimes 3)
            rev2_received = (received + timedelta(hours=rng.uniform(3, 36))).replace(microsecond=0)
            rev2_kwh = round(kwh * rng.uniform(0.85, 1.2), 2)
            messages.append(_msg(ids.new(), meter_id, start, rev2_received, rev2_kwh, 2))
            truth["corrections"] += 1
            if truth["out_of_order_revisions"] < 3 and received < rev2_received:
                # revision 1 is held up in transit and lands after revision 2
                rev1["received_at"] = format_utc(rev2_received + timedelta(hours=rng.uniform(1, 6)))
                truth["out_of_order_revisions"] += 1
            elif rng.random() < 0.25:
                rev3_received = rev2_received + timedelta(hours=rng.uniform(1, 12))
                messages.append(
                    _msg(ids.new(), meter_id, start, rev3_received.replace(microsecond=0), round(rev2_kwh * rng.uniform(0.95, 1.05), 2), 3)
                )
                truth["third_revisions"] += 1
        elif anomaly < 0.019:  # same key + same revision, different value -> conflict
            conflict_received = (received + timedelta(hours=rng.uniform(1, 10))).replace(microsecond=0)
            messages.append(_msg(ids.new(), meter_id, start, conflict_received, round(kwh + rng.uniform(3, 8), 2), 1))
            truth["conflicts"] += 1
        elif anomaly < 0.022:  # same reading re-sent under a new event_id
            again = (received + timedelta(hours=rng.uniform(1, 5))).replace(microsecond=0)
            messages.append(_msg(ids.new(), meter_id, start, again, kwh, 1))
            truth["same_value_new_id"] += 1
        elif anomaly < 0.025:  # invalid correction attempt (negative revision 2)
            bad_received = (received + timedelta(hours=rng.uniform(1, 8))).replace(microsecond=0)
            messages.append(_msg(ids.new(), meter_id, start, bad_received, -round(rng.uniform(1, 9), 2), 2))
            note_invalid("NEGATIVE_KWH")

    # Scripted correction on Engineering Hall (2026-11-04 14:00 local).
    messages.append(_msg(ids.new(), "M-ENG-01", ENG_CORRECTION_KEY, ENG_CORRECTION["rev2_received"], ENG_CORRECTION["rev2_kwh"], 2))
    messages.append(
        _msg(ids.new(), "M-ENG-01", ENG_CORRECTION_KEY, ENG_CORRECTION["stale_rev1_received"], ENG_CORRECTION["rev1_kwh"], 1)
    )
    truth["corrections"] += 1

    # Malformed / invalid messages, one family at a time.
    def around(local_dt: datetime, minutes: int = 6) -> datetime:
        return local_dt + timedelta(minutes=minutes)

    bad: list[tuple[str, dict]] = []
    for k, (y, mo, d, h, mi) in enumerate([(2026, 11, 2, 10, 7), (2026, 11, 4, 3, 22), (2026, 11, 6, 17, 51)]):
        start = local(y, mo, d, h, mi)
        bad.append(("NOT_15_MIN_ALIGNED", _msg(ids.new(), REGISTRY[k][0], start, around(start, 20), 12.5, 1)))
    for (y, mo, d, h, mi) in [(2026, 11, 1, 9, 0), (2026, 11, 3, 9, 15), (2026, 11, 5, 20, 30)]:
        start = local(y, mo, d, h, mi)
        bad.append(("UNKNOWN_METER", _msg(ids.new(), "M-GYM-01", start, around(start, 21), 18.2, 1)))
    s = local(2026, 11, 2, 13, 0)
    m = _msg(ids.new(), "M-ENG-01", s, around(s, 20), 20.0, 1)
    del m["kwh"]
    bad.append(("MISSING_FIELD:kwh", m))
    s = local(2026, 11, 3, 4, 30)
    m = _msg(ids.new(), "M-DRM-01", s, around(s, 20), 10.4, 1)
    m["meter_id"] = None
    bad.append(("MISSING_FIELD:meter_id", m))
    s = local(2026, 11, 4, 18, 45)
    m = _msg(ids.new(), "M-LIB-01", s, around(s, 20), 22.1, 1)
    del m["interval_start"]
    bad.append(("MISSING_FIELD:interval_start", m))
    s = local(2026, 11, 5, 8, 0)
    bad.append(("INVALID_NUMBER:kwh", _msg(ids.new(), "M-DRM-01", s, around(s, 20), "n/a", 1)))
    s = local(2026, 11, 3, 21, 0)
    bad.append(("INVALID_TIMESTAMP:interval_start", _msg(ids.new(), "M-ENG-01", "2026-11-03T25:00:00Z", around(s, 20), 9.1, 1)))
    s = local(2026, 11, 6, 6, 15)
    bad.append(("INVALID_REVISION", _msg(ids.new(), "M-DRM-01", s, around(s, 20), 13.3, 0)))
    for reason, m in bad:
        messages.append(m)
        note_invalid(reason)
    # A redelivered copy of an invalid message: a duplicate, not a second quarantine row.
    dup_bad = dict(bad[3][1])
    dup_bad["received_at"] = format_utc(parse_utc(dup_bad["received_at"]) + timedelta(minutes=50))
    messages.append(dup_bad)
    truth["duplicates"] += 1

    # Arrival order: by received_at, ties broken by event_id (deterministic).
    messages.sort(key=lambda m: (m["received_at"], m.get("event_id") or ""))
    with open(out / "meter_events.jsonl", "w", encoding="utf-8", newline="\n") as fh:
        for m in messages:
            fh.write(json.dumps(m) + "\n")

    with open(out / "meter_registry.csv", "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["meter_id", "building_id", "building_name", "building_type", "high_kwh_threshold"])
        for row in REGISTRY:
            w.writerow(row)
    write_schedule(out / "building_schedule.csv", SCHEDULE)

    DatasetManifest(
        name="demo",
        description=f"{len(REGISTRY)} buildings x 1 meter, {days} local days of 15-minute kWh readings",
        trial_start_utc=trial_start,
        trial_end_utc=trial_end,
        seed=seed,
    ).save(out)

    truth["messages"] = len(messages)
    truth["invalid_total"] = sum(truth["invalid"].values())
    truth["scenarios"] = {
        "eng_hvac_fault_local": "2026-11-03 11:00-13:00 (8 intervals above 40 kWh)",
        "eng_comm_gap_local": "2026-11-03 15:00-16:00 (4 intervals never delivered)",
        "eng_correction_local": "2026-11-04 14:00 rev1 31.80 -> rev2 43.60, stale rev1 resent later",
        "eng_zero_day_local": "2026-11-06 planned isolation, every interval 0.0 kWh",
        "lib_exam_peak_local": "2026-11-02 19:00-21:00 (8 intervals above 30 kWh)",
        "lib_backfill_local": "2026-11-05 10:00-16:00 readings arrive late on 2026-11-06 09:10",
        "lib_failed_day_local": "2026-11-07 meter failure, no readings",
    }
    (out / "generation_truth.json").write_text(json.dumps(truth, indent=2) + "\n", encoding="utf-8")
    return truth


def write_schedule(path: Path, schedule: dict) -> None:
    """Closed day = a row whose open_local and close_local are both empty."""
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["building_id", "weekday", "open_local", "close_local"])
        for building_id, days in schedule.items():
            for day in ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]:
                hours = days[day]
                w.writerow([building_id, day, *(hours if hours else ("", ""))])


if __name__ == "__main__":  # pragma: no cover
    import sys

    target = sys.argv[1] if len(sys.argv) > 1 else "data/demo"
    print(json.dumps(generate(target), indent=2))
