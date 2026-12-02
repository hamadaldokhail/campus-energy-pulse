"""Unit tests for the transformation rules (one rule per test)."""
from __future__ import annotations

import hashlib
from datetime import date, datetime, timedelta, timezone

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from energy_pulse import silver
from energy_pulse.bronze import PAYLOAD_FIELDS, parse_line
from energy_pulse.config import DatasetManifest
from energy_pulse.features import compute_features, points_frame
from energy_pulse.gold import compute_daily, with_operating_flag
from energy_pulse.pipeline import REGISTRY_SCHEMA, SCHEDULE_SCHEMA

UTC = timezone.utc
P = datetime(2026, 11, 1, 8, 0, tzinfo=UTC)  # a batch's processed_at


def ts(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%dT%H:%M").replace(tzinfo=UTC)


@pytest.fixture(scope="module")
def registry(spark):
    rows = [("M-T1", "B-T1", "One", "academic", 20.0), ("M-T2", "B-T2", "Two", "residential", 50.0)]
    return spark.createDataFrame(rows, REGISTRY_SCHEMA)


@pytest.fixture(scope="module")
def schedule(spark):
    rows = []
    for d in ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]:
        rows.append(("B-T1", d, None, None) if d in ("Fri", "Sat") else ("B-T1", d, "08:00", "17:00"))
        rows.append(("B-T2", d, "00:00", "24:00"))
    return spark.createDataFrame(rows, SCHEDULE_SCHEMA)


BRONZE_TEST_SCHEMA = T.StructType(
    [T.StructField("batch_id", T.StringType()), T.StructField("line_no", T.IntegerType()), T.StructField("parse_error", T.StringType())]
    + [T.StructField(f, T.StringType()) for f in PAYLOAD_FIELDS]
    + [T.StructField("batch_processed_at", T.TimestampType())]
)


def bronze(spark, rows):
    data = [
        (r.get("batch_id", "b1"), r.get("line_no", i), r.get("parse_error"), *[r.get(f) for f in PAYLOAD_FIELDS], r.get("processed_at", P))
        for i, r in enumerate(rows, start=1)
    ]
    return spark.createDataFrame(data, BRONZE_TEST_SCHEMA)


def good(**overrides):
    base = {
        "event_id": "e1",
        "meter_id": "M-T1",
        "interval_start": "2026-11-01T06:00:00Z",
        "received_at": "2026-11-01T06:16:00Z",
        "kwh": "10.0",
        "revision": "1",
    }
    base.update(overrides)
    return base


# -- Bronze ------------------------------------------------------------------
def test_parse_line_keeps_text_and_never_raises():
    err, fields = parse_line('{"event_id": "e1", "kwh": 12.5, "revision": 1, "meter_id": null}')
    assert err is None and fields["kwh"] == "12.5" and fields["revision"] == "1" and fields["meter_id"] is None
    assert parse_line("{not json")[0] == "INVALID_JSON"
    assert parse_line("[1, 2]")[0] == "NOT_A_JSON_OBJECT"


# -- Silver checks -----------------------------------------------------------
@pytest.mark.parametrize(
    "overrides, reason",
    [
        ({}, None),
        ({"kwh": "0.0"}, None),  # zero consumption is a valid reading
        ({"kwh": None}, "MISSING_FIELD:kwh"),
        ({"meter_id": ""}, "MISSING_FIELD:meter_id"),
        ({"interval_start": None}, "MISSING_FIELD:interval_start"),
        ({"interval_start": "2026-11-01T25:00:00Z"}, "INVALID_TIMESTAMP:interval_start"),
        ({"kwh": "n/a"}, "INVALID_NUMBER:kwh"),
        ({"revision": "0"}, "INVALID_REVISION"),
        ({"interval_start": "2026-11-01T06:07:00Z"}, "NOT_15_MIN_ALIGNED"),
        ({"interval_start": "2026-11-01T06:00:30Z"}, "NOT_15_MIN_ALIGNED"),
        ({"meter_id": "M-UNKNOWN"}, "UNKNOWN_METER"),
        ({"kwh": "-4.0"}, "NEGATIVE_KWH"),
        ({"parse_error": "INVALID_JSON"}, "MALFORMED_JSON"),
    ],
)
def test_validation_reason(spark, registry, overrides, reason):
    row = good(**overrides)
    typed = silver.type_and_validate(bronze(spark, [row]), registry, 60).first()
    assert typed["rejection_reason"] == reason


def test_late_flag_and_local_dates(spark, registry):
    row = good(interval_start="2026-11-01T20:45:00Z", received_at="2026-11-02T05:10:00Z")  # 23:45 local -> next morning
    t = silver.type_and_validate(bronze(spark, [row]), registry, 60).first()
    assert t["is_late"] is True
    assert t["local_date"] == date(2026, 11, 1) and t["arrival_local_date"] == date(2026, 11, 2)
    on_time = silver.type_and_validate(bronze(spark, [good()]), registry, 60).first()
    assert on_time["is_late"] is False


def test_redelivery_is_dropped_but_first_delivery_kept(spark, registry):
    rows = [
        good(batch_id="b1", line_no=1, event_id="e1"),
        good(batch_id="b2", line_no=1, event_id="e1", received_at="2026-11-01T07:05:00Z"),  # redelivery
        good(batch_id="b2", line_no=2, event_id="e2", interval_start="2026-11-01T06:15:00Z"),
        good(batch_id="b2", line_no=3, event_id="e2", interval_start="2026-11-01T06:15:00Z"),  # same batch
    ]
    all_bronze = bronze(spark, rows).withColumn(
        "batch_processed_at", F.when(F.col("batch_id") == "b1", F.lit(P)).otherwise(F.lit(P + timedelta(hours=1)))
    )
    this = all_bronze.where("batch_id = 'b2'")
    staged = silver.stage_messages(silver.type_and_validate(this, registry, 60), silver.first_deliveries(all_bronze))
    got = {r["line_no"]: r["stage"] for r in staged.collect()}
    assert got == {1: silver.DUPLICATE_EVENT, 2: "CANDIDATE", 3: silver.DUPLICATE_EVENT}


CANDIDATE_SCHEMA = T.StructType(
    [
        T.StructField("meter_id", T.StringType()),
        T.StructField("building_id", T.StringType()),
        T.StructField("interval_start", T.TimestampType()),
        T.StructField("interval_end", T.TimestampType()),
        T.StructField("local_date", T.DateType()),
        T.StructField("revision", T.IntegerType()),
        T.StructField("kwh", T.DoubleType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("batch_id", T.StringType()),
        T.StructField("line_no", T.IntegerType()),
        T.StructField("received_at", T.TimestampType()),
        T.StructField("available_at", T.TimestampType()),
        T.StructField("is_late", T.BooleanType()),
        T.StructField("arrival_local_date", T.DateType()),
    ]
)


def reading(key_minute, revision, kwh, event_id, batch_id="b9", line_no=1, available_at=P, received=None):
    start = ts("2026-11-01T06:00") + timedelta(minutes=key_minute)
    return (
        "M-T1", "B-T1", start, start + timedelta(minutes=15), date(2026, 11, 1), revision, kwh, event_id,
        batch_id, line_no, received or available_at - timedelta(minutes=5), available_at, False, date(2026, 11, 1),
    )


def test_revision_precedence_conflicts_and_staleness(spark):
    hist = spark.createDataFrame(
        [
            reading(0, 1, 12.0, "h1", "b1") + ("NEW_READING",),
            reading(15, 2, 33.0, "h2", "b1") + ("NEW_READING",),
            reading(30, 1, 30.0, "h3", "b1") + ("NEW_READING",),
            reading(60, 1, 7.0, "h4", "b1") + ("NEW_READING",),
        ],
        silver.HISTORY_SCHEMA,
    )
    cands = spark.createDataFrame(
        [
            reading(0, 2, 16.0, "c1", line_no=1),  # higher revision -> correction
            reading(15, 1, 29.0, "c2", line_no=2),  # older revision -> stale, never applied
            reading(30, 1, 35.0, "c3", line_no=3),  # same revision, other value -> conflict
            reading(0, 1, 12.0, "c4", line_no=4),  # same revision + value, new id -> ignored
            reading(45, 1, 5.0, "c5", line_no=5),  # new key, rev 1 and rev 2 in the same batch
            reading(45, 2, 6.0, "c6", line_no=6),
            reading(60, 1, 7.0, "h4", line_no=7),  # exact event already stored (replay)
        ],
        CANDIDATE_SCHEMA,
    )
    out = {r["event_id"]: r["outcome"] for r in silver.resolve_revisions(cands, hist).collect()}
    assert out == {
        "c1": silver.CORRECTION,
        "c2": silver.STALE_REVISION,
        "c3": silver.CONFLICT,
        "c4": silver.SAME_VALUE_REDELIVERY,
        "c5": silver.SUPERSEDED_IN_BATCH,
        "c6": silver.NEW_READING,
        "h4": silver.ALREADY_PROCESSED,
    }
    conflict = silver.conflict_rows(silver.resolve_revisions(cands, hist)).first()
    assert (conflict["accepted_kwh"], conflict["conflicting_kwh"]) == (30.0, 35.0)


def test_current_upserts_take_the_highest_accepted_revision(spark):
    cols = [f.name for f in CANDIDATE_SCHEMA.fields]

    def row(minute, revision, kwh, outcome):
        return dict(zip(cols, reading(minute, revision, kwh, f"e{minute}-{revision}")), outcome=outcome)

    rows = [
        row(0, 1, 5.0, silver.SUPERSEDED_IN_BATCH),
        row(0, 2, 6.0, silver.NEW_READING),
        row(15, 1, 29.0, silver.STALE_REVISION),  # never applied
        row(30, 1, 35.0, silver.CONFLICT),  # never applied
        row(45, 3, 9.0, silver.CORRECTION),
    ]
    up = silver.current_upserts(rows)
    names = [f.name for f in silver.CURRENT_SCHEMA.fields]
    got = [(r[names.index("interval_start")].minute, r[names.index("revision")], r[names.index("kwh")]) for r in up]
    assert got == [(0, 2, 6.0), (45, 3, 9.0)]


# -- Gold --------------------------------------------------------------------
DAY = DatasetManifest("t", datetime(2026, 10, 31, 21, 0, tzinfo=UTC), datetime(2026, 11, 1, 21, 0, tzinfo=UTC))


def current_rows(spark, rows):
    """rows: (meter_id, building_id, minute offset from local midnight, kwh)"""
    data = []
    for meter, building, minute, kwh in rows:
        start = DAY.trial_start_utc + timedelta(minutes=minute)
        data.append(
            (meter, building, start, start + timedelta(minutes=15), date(2026, 11, 1), 1, kwh, f"e{meter}{minute}", "b1", 1, start, start, False, start)
        )
    return spark.createDataFrame(data, silver.CURRENT_SCHEMA)


def test_gold_zero_day_vs_no_readings_and_partial(spark, registry, schedule):
    days = spark.createDataFrame([("B-T1", date(2026, 11, 1)), ("B-T2", date(2026, 11, 1))], "building_id string, local_date date")
    zero_day = current_rows(spark, [("M-T1", "B-T1", 15 * i, 0.0) for i in range(96)])
    out = {r["building_id"]: r for r in compute_daily(zero_day, registry, schedule, days, DAY, "b1", DAY.trial_end_utc).collect()}
    assert (out["B-T1"]["total_kwh"], out["B-T1"]["day_status"], out["B-T1"]["coverage_pct"]) == (0.0, "COMPLETE", 100.0)
    assert out["B-T2"]["total_kwh"] is None and out["B-T2"]["day_status"] == "NO_READINGS" and out["B-T2"]["accepted_intervals"] == 0

    partial = current_rows(spark, [("M-T1", "B-T1", 0, 20.0), ("M-T1", "B-T1", 15, 20.5), ("M-T1", "B-T1", 30, 5.0)])
    p = compute_daily(partial, registry, schedule, days, DAY, "b1", DAY.trial_end_utc).where("building_id = 'B-T1'").first()
    assert p["spike_intervals"] == 1  # 20.0 is not above 20.0; 20.5 is
    assert (p["accepted_intervals"], p["expected_intervals"], p["coverage_pct"]) == (3, 96, 3.13)
    assert p["total_is_partial"] and p["total_kwh_label"].startswith("at least 45.50 kWh (partial: 3 of 96")


def test_schedule_closed_day_and_24h(spark, schedule):
    df = spark.createDataFrame(
        [
            ("B-T1", ts("2026-11-06T07:00")),  # Friday 10:00 local, B-T1 closed all day
            ("B-T1", ts("2026-11-01T07:00")),  # Sunday 10:00 local, open
            ("B-T1", ts("2026-11-01T14:00")),  # Sunday 17:00 local, closing time is exclusive
            ("B-T2", ts("2026-11-01T20:45")),  # 23:45 local, open until 24:00
        ],
        "building_id string, t timestamp",
    )
    flags = [r["is_operating"] for r in with_operating_flag(df, "t", schedule).orderBy("building_id", "t").collect()]
    assert flags == [True, False, False, True]


# -- Features ----------------------------------------------------------------
def test_features_use_only_what_was_available(spark, registry, schedule):
    t1 = ts("2026-11-01T07:00")
    hist = spark.createDataFrame(
        [
            reading(0, 1, 10.0, "a", "b1", available_at=t1) + ("NEW_READING",),
            reading(15, 1, 12.0, "b", "b1", available_at=t1) + ("NEW_READING",),
            reading(15, 2, 16.0, "c", "b2", available_at=t1 + timedelta(hours=2)) + ("CORRECTION",),  # corrected later
            reading(45, 1, 24.0, "d", "b3", available_at=t1 + timedelta(hours=3)) + ("NEW_READING",),  # late
        ],
        silver.HISTORY_SCHEMA,
    )
    pts = points_frame(spark, ["M-T1"], [t1, t1 + timedelta(hours=3)])
    rows = {r["prediction_at"].replace(tzinfo=UTC): r for r in compute_features(hist, registry, schedule, pts, "x").collect()}
    early, later = rows[t1], rows[t1 + timedelta(hours=3)]
    assert (early["last_known_kwh"], early["avg_kwh_last_4_intervals"], early["readings_in_last_4_intervals"]) == (12.0, 11.0, 2)
    assert early["window_complete"] is False and early["is_operating_hours"] is True  # Sunday 10:00 local
    assert later["last_known_kwh"] == 24.0  # by 10:00 UTC the late reading had arrived


# -- Generator and stream (pure Python) ----------------------------------------
def test_generator_is_reproducible(tmp_path):
    from energy_pulse.generator import generate

    generate(tmp_path / "a")
    generate(tmp_path / "b")
    for name in ["meter_events.jsonl", "meter_registry.csv", "building_schedule.csv", "manifest.json"]:
        assert hashlib.sha256((tmp_path / "a" / name).read_bytes()).digest() == hashlib.sha256((tmp_path / "b" / name).read_bytes()).digest()


def test_batches_copy_lines_exactly_and_checkpoint_resumes(tmp_path, test_set_dir):
    from energy_pulse.stream import Checkpoint, plan_batches

    src = test_set_dir / "acceptance" / "meter_events.jsonl"
    batches = plan_batches(src, tmp_path / "landing", 60)
    joined = "".join(b.path.read_text(encoding="utf-8") for b in batches)
    assert joined == src.read_text(encoding="utf-8")
    assert all(b.processed_at - b.window_start == timedelta(hours=1) for b in batches)
    cp = Checkpoint(tmp_path / "cp.json")
    cp.mark_completed(batches[0])
    cp.mark_completed(batches[0])
    assert Checkpoint(tmp_path / "cp.json").completed() == [batches[0].batch_id]
