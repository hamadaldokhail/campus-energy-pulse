"""Silver: validate, quarantine, drop redeliveries, resolve revisions, keep history.

Business key of a reading: (meter_id, interval_start).

Every message of a batch gets exactly one outcome:

    QUARANTINED            failed a check -> silver/quarantine with a reason
    DUPLICATE_EVENT        the same event_id was already delivered -> dropped (trace stays in Bronze)
    NEW_READING            first valid revision of a key -> current table
    CORRECTION             higher revision than the current one -> replaces it
    STALE_REVISION         lower (older) revision than the current one -> history only, never applied
    SUPERSEDED_IN_BATCH    a higher revision of the same key arrived in the same batch
    SAME_VALUE_REDELIVERY  same key + revision + value under a new event_id -> ignored
    CONFLICT               same key + revision, different value -> silver/conflicts, accepted value kept
    ALREADY_PROCESSED      this exact event is already stored (a replayed batch) -> nothing to do

Idempotency: the rows a batch owns (quarantine, conflicts, revision history)
are appended once per batch (Delta idempotent writes); the current table is an
incremental MERGE guarded by ``s.revision > t.revision``.
Re-running a batch (a replay, or a retry after a crash) therefore cannot add
or change logical readings.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .bronze import read_bronze
from .config import DISPLAY_TZ, INTERVAL_MINUTES, REQUIRED_EVENT_FIELDS, SPARK_TIMESTAMP_PATTERN, Lake

QUARANTINED = "QUARANTINED"
DUPLICATE_EVENT = "DUPLICATE_EVENT"
NEW_READING = "NEW_READING"
CORRECTION = "CORRECTION"
STALE_REVISION = "STALE_REVISION"
SUPERSEDED_IN_BATCH = "SUPERSEDED_IN_BATCH"
SAME_VALUE_REDELIVERY = "SAME_VALUE_REDELIVERY"
CONFLICT = "CONFLICT"
ALREADY_PROCESSED = "ALREADY_PROCESSED"
_CANDIDATE = "CANDIDATE"
_NEW_REVISION = "NEW_REVISION"

KEY = ["meter_id", "interval_start"]
KWH_EQUAL_TOLERANCE = 1e-9

QUARANTINE_SCHEMA = T.StructType(
    [
        T.StructField("batch_id", T.StringType(), False),
        T.StructField("line_no", T.IntegerType(), False),
        T.StructField("event_id", T.StringType(), True),
        T.StructField("meter_id", T.StringType(), True),
        T.StructField("interval_start", T.StringType(), True),
        T.StructField("received_at", T.StringType(), True),
        T.StructField("kwh", T.StringType(), True),
        T.StructField("revision", T.StringType(), True),
        T.StructField("rejection_reason", T.StringType(), False),
        T.StructField("rejection_detail", T.StringType(), True),
        T.StructField("raw_payload", T.StringType(), False),
        T.StructField("quarantined_at", T.TimestampType(), False),
    ]
)

CONFLICT_SCHEMA = T.StructType(
    [
        T.StructField("meter_id", T.StringType(), False),
        T.StructField("interval_start", T.TimestampType(), False),
        T.StructField("revision", T.IntegerType(), False),
        T.StructField("accepted_event_id", T.StringType(), False),
        T.StructField("accepted_kwh", T.DoubleType(), False),
        T.StructField("accepted_batch_id", T.StringType(), False),
        T.StructField("conflicting_event_id", T.StringType(), False),
        T.StructField("conflicting_kwh", T.DoubleType(), False),
        T.StructField("batch_id", T.StringType(), False),
        T.StructField("line_no", T.IntegerType(), False),
        T.StructField("detected_at", T.TimestampType(), False),
    ]
)

_READING_FIELDS = [
    T.StructField("meter_id", T.StringType(), False),
    T.StructField("building_id", T.StringType(), False),
    T.StructField("interval_start", T.TimestampType(), False),
    T.StructField("interval_end", T.TimestampType(), False),
    T.StructField("local_date", T.DateType(), False),
    T.StructField("revision", T.IntegerType(), False),
    T.StructField("kwh", T.DoubleType(), False),
    T.StructField("event_id", T.StringType(), False),
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("line_no", T.IntegerType(), False),
    T.StructField("received_at", T.TimestampType(), False),
    T.StructField("available_at", T.TimestampType(), False),
    T.StructField("is_late", T.BooleanType(), False),
]

# Revision history: one row per (meter_id, interval_start, revision), with the
# time it first became available in the pipeline -> "what was known at time T".
HISTORY_SCHEMA = T.StructType(
    _READING_FIELDS
    + [
        T.StructField("arrival_local_date", T.DateType(), False),
        T.StructField("outcome", T.StringType(), False),
    ]
)

# Current table: one row per key, always the highest valid revision.
CURRENT_SCHEMA = T.StructType(_READING_FIELDS + [T.StructField("first_available_at", T.TimestampType(), False)])

HISTORY_COLUMNS = [f.name for f in HISTORY_SCHEMA.fields]
CURRENT_COLUMNS = [f.name for f in CURRENT_SCHEMA.fields]


@dataclass
class SilverResult:
    events_received: int = 0
    outcome_counts: dict = field(default_factory=dict)
    rejection_reasons: dict = field(default_factory=dict)
    late_readings: int = 0
    late_readings_other_day: int = 0
    unique_readings_touched: int = 0
    affected_building_days: list = field(default_factory=list)  # [(building_id, date)]
    timings: dict = field(default_factory=dict)  # seconds per sub-step


# ---------------------------------------------------------------------------
# Transformation rules (pure DataFrame functions; tested in tests/test_rules.py)
# ---------------------------------------------------------------------------
def _blank(c: str) -> Column:
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")


def _ts(c: str) -> Column:
    return F.try_to_timestamp(F.col(c), F.lit(SPARK_TIMESTAMP_PATTERN))


def type_and_validate(bronze_rows: DataFrame, registry: DataFrame, late_after_minutes: int) -> DataFrame:
    """Add typed columns and the first failing check as ``rejection_reason`` (null = valid).

    Checks, in order: readable JSON, required fields present, parseable values,
    aligned to a 15-minute boundary, known meter, kWh not negative.
    """
    df = (
        bronze_rows.withColumn("interval_start_ts", _ts("interval_start"))
        .withColumn("received_at_ts", _ts("received_at"))
        .withColumn("kwh_val", F.col("kwh").try_cast("double"))
        .withColumn("revision_val", F.col("revision").try_cast("int"))
    )
    reg = registry.select(F.col("meter_id").alias("_reg_meter_id"), F.col("building_id").alias("reg_building_id"))
    df = df.join(F.broadcast(reg), F.col("meter_id") == F.col("_reg_meter_id"), "left").drop("_reg_meter_id")

    checks: list[tuple[Column, str, Column]] = [(F.col("parse_error").isNotNull(), "MALFORMED_JSON", F.col("parse_error"))]
    checks += [(_blank(f), f"MISSING_FIELD:{f}", F.lit(f"{f} is missing or empty")) for f in REQUIRED_EVENT_FIELDS]
    checks += [
        (F.col("interval_start_ts").isNull(), "INVALID_TIMESTAMP:interval_start", F.concat(F.lit("interval_start="), F.col("interval_start"))),
        (F.col("received_at_ts").isNull(), "INVALID_TIMESTAMP:received_at", F.concat(F.lit("received_at="), F.col("received_at"))),
        (F.col("kwh_val").isNull() | F.isnan("kwh_val"), "INVALID_NUMBER:kwh", F.concat(F.lit("kwh="), F.col("kwh"))),
        (F.col("revision_val").isNull() | (F.col("revision_val") < 1), "INVALID_REVISION", F.concat(F.lit("revision="), F.col("revision"))),
        (
            (F.minute("interval_start_ts") % INTERVAL_MINUTES != 0) | (F.second("interval_start_ts") != 0),
            "NOT_15_MIN_ALIGNED",
            F.concat(F.lit("interval_start="), F.col("interval_start")),
        ),
        (F.col("reg_building_id").isNull(), "UNKNOWN_METER", F.concat(F.lit("meter_id="), F.col("meter_id"))),
        (F.col("kwh_val") < 0, "NEGATIVE_KWH", F.concat(F.lit("kwh="), F.col("kwh"))),
    ]
    reason = detail = None
    for cond, name, why in checks:
        reason = F.when(cond, F.lit(name)) if reason is None else reason.when(cond, F.lit(name))
        detail = F.when(cond, why) if detail is None else detail.when(cond, why)

    interval_end = F.col("interval_start_ts") + F.expr(f"INTERVAL {INTERVAL_MINUTES} MINUTES")
    return (
        df.withColumn("rejection_reason", reason)
        .withColumn("rejection_detail", detail)
        .withColumn("interval_end_ts", interval_end)
        .withColumn("local_date", F.to_date(F.from_utc_timestamp("interval_start_ts", DISPLAY_TZ)))
        .withColumn("arrival_local_date", F.to_date(F.from_utc_timestamp("received_at_ts", DISPLAY_TZ)))
        .withColumn("is_late", F.col("received_at_ts") > interval_end + F.expr(f"INTERVAL {late_after_minutes} MINUTES"))
    )


def first_deliveries(bronze_all: DataFrame) -> DataFrame:
    """Where each event_id was delivered first: (event_id, first_batch_id, first_line_no)."""
    w = Window.partitionBy("event_id").orderBy("batch_processed_at", "batch_id", "line_no")
    return (
        bronze_all.where(~_blank("event_id"))
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .select("event_id", F.col("batch_id").alias("first_batch_id"), F.col("line_no").alias("first_line_no"))
    )


def stage_messages(typed: DataFrame, first: DataFrame) -> DataFrame:
    """QUARANTINED / DUPLICATE_EVENT / CANDIDATE for every message of the batch."""
    df = typed.join(first, "event_id", "left")
    is_dup = F.col("first_batch_id").isNotNull() & (
        (F.col("first_batch_id") != F.col("batch_id")) | (F.col("first_line_no") != F.col("line_no"))
    )
    stage = (
        F.when(F.col("parse_error").isNotNull() | _blank("event_id"), F.lit(QUARANTINED))  # cannot dedupe without an id
        .when(is_dup, F.lit(DUPLICATE_EVENT))
        .when(F.col("rejection_reason").isNotNull(), F.lit(QUARANTINED))
        .otherwise(F.lit(_CANDIDATE))
    )
    return df.withColumn("stage", stage)


def candidate_readings(staged: DataFrame, processed_at: datetime) -> DataFrame:
    return staged.where(F.col("stage") == _CANDIDATE).select(
        "meter_id",
        F.col("reg_building_id").alias("building_id"),
        F.col("interval_start_ts").alias("interval_start"),
        F.col("interval_end_ts").alias("interval_end"),
        "local_date",
        F.col("revision_val").alias("revision"),
        F.col("kwh_val").alias("kwh"),
        "event_id",
        "batch_id",
        "line_no",
        F.col("received_at_ts").alias("received_at"),
        F.lit(processed_at).cast("timestamp").alias("available_at"),
        "is_late",
        "arrival_local_date",
    )


def resolve_revisions(candidates: DataFrame, history: DataFrame) -> DataFrame:
    """Give every candidate an ``outcome`` (plus the accepted event it was compared with)."""
    acc_cols = [
        F.col("event_id").alias("acc_event_id"),
        F.col("kwh").alias("acc_kwh"),
        F.col("batch_id").alias("acc_batch_id"),
    ]
    same_value = F.abs(F.col("kwh") - F.col("acc_kwh")) <= KWH_EQUAL_TOLERANCE

    # 1) inside the batch: the first arrival of each (key, revision) represents it
    w = Window.partitionBy(*KEY, "revision").orderBy("received_at", "line_no")
    ranked = candidates.withColumn("_rk", F.row_number().over(w))
    reps = ranked.where("_rk = 1").drop("_rk")
    extras = (
        ranked.where("_rk > 1")
        .drop("_rk")
        .join(reps.select(*KEY, "revision", *acc_cols), [*KEY, "revision"])
        .withColumn("outcome", F.when(same_value, F.lit(SAME_VALUE_REDELIVERY)).otherwise(F.lit(CONFLICT)))
    )

    # 2) against what is already stored for the same (key, revision)
    prior = history.select(*KEY, "revision", *acc_cols)
    reps = reps.join(prior, [*KEY, "revision"], "left").withColumn(
        "outcome",
        F.when(F.col("acc_event_id").isNull(), F.lit(_NEW_REVISION))
        .when(F.col("acc_event_id") == F.col("event_id"), F.lit(ALREADY_PROCESSED))
        .when(same_value, F.lit(SAME_VALUE_REDELIVERY))
        .otherwise(F.lit(CONFLICT)),
    )

    # 3) new revisions: highest valid revision wins, an older one never overwrites
    prior_rev = history.groupBy(*KEY).agg(F.max("revision").alias("prior_revision"))
    new = (
        reps.where(F.col("outcome") == _NEW_REVISION)
        .drop("outcome")
        .join(prior_rev, KEY, "left")
        .withColumn("_max_new", F.max("revision").over(Window.partitionBy(*KEY)))
        .withColumn(
            "outcome",
            F.when(F.col("revision") < F.col("_max_new"), F.lit(SUPERSEDED_IN_BATCH))
            .when(F.col("prior_revision").isNull(), F.lit(NEW_READING))
            .when(F.col("revision") > F.col("prior_revision"), F.lit(CORRECTION))
            .otherwise(F.lit(STALE_REVISION)),
        )
        .drop("_max_new", "prior_revision")
    )
    old = reps.where(F.col("outcome") != _NEW_REVISION)
    cols = [c for c in candidates.columns] + ["outcome", "acc_event_id", "acc_kwh", "acc_batch_id"]
    new = new.withColumn("acc_event_id", F.lit(None).cast("string")).withColumn("acc_kwh", F.lit(None).cast("double")).withColumn(
        "acc_batch_id", F.lit(None).cast("string")
    )
    return extras.select(cols).unionByName(old.select(cols)).unionByName(new.select(cols))


def conflict_rows(classified: DataFrame) -> DataFrame:
    return classified.where(F.col("outcome") == CONFLICT).select(
        "meter_id",
        "interval_start",
        "revision",
        F.col("acc_event_id").alias("accepted_event_id"),
        F.col("acc_kwh").alias("accepted_kwh"),
        F.col("acc_batch_id").alias("accepted_batch_id"),
        F.col("event_id").alias("conflicting_event_id"),
        F.col("kwh").alias("conflicting_kwh"),
        "batch_id",
        "line_no",
        F.col("available_at").alias("detected_at"),
    )


def current_upserts(classified_rows: list) -> list[tuple]:
    """Rows to MERGE into the current table: per key, the highest revision this batch
    accepted (NEW_READING / CORRECTION).  ALREADY_PROCESSED rows are included too, so a
    batch retried after a crash between the history append and the MERGE still lands;
    the MERGE guard keeps them from overwriting anything newer."""
    best: dict = {}
    for r in classified_rows:
        if r["outcome"] not in (NEW_READING, CORRECTION, ALREADY_PROCESSED):
            continue
        key = (r["meter_id"], r["interval_start"])
        if key not in best or r["revision"] > best[key]["revision"]:
            best[key] = r
    return [
        tuple(r[c] for c in CURRENT_COLUMNS[:-1]) + (r["available_at"],)  # first_available_at (kept on update)
        for _, r in sorted(best.items(), key=lambda kv: (kv[0][0], kv[0][1]))
    ]


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------
def append_once(df: DataFrame, path: str, app_id: str, txn_version: int) -> None:
    """Append the rows a batch owns exactly once, as one atomic Delta commit.

    Uses Delta's idempotent writes: the commit records (txnAppId, txnVersion) and
    Delta silently skips any later write with the same app id and a version that
    is not higher.  A replayed batch, or a retry after a crash later in the batch,
    therefore cannot add the same rows twice.
    """
    (
        df.write.format("delta")
        .mode("append")
        .option("txnAppId", app_id)
        .option("txnVersion", txn_version)
        .save(path)
    )


def merge_current(spark: SparkSession, lake: Lake, source: DataFrame) -> None:
    """Upsert into the current table.  The guard ``s.revision > t.revision`` means an
    older (or equal) revision can never overwrite the accepted reading."""
    target = DeltaTable.forPath(spark, lake.path("current"))
    update = {c: f"s.{c}" for c in CURRENT_COLUMNS if c != "first_available_at"}
    (
        target.alias("t")
        .merge(source.alias("s"), "t.meter_id = s.meter_id AND t.interval_start = s.interval_start")
        .whenMatchedUpdate(condition="s.revision > t.revision", set=update)
        .whenNotMatchedInsertAll()
        .execute()
    )


_STAGED_COLUMNS = [
    "batch_id", "line_no", "event_id", "meter_id", "interval_start", "received_at", "kwh", "revision",
    "raw_payload", "rejection_reason", "rejection_detail", "stage", "reg_building_id", "interval_start_ts",
    "interval_end_ts", "local_date", "revision_val", "kwh_val", "received_at_ts", "is_late", "arrival_local_date",
]


def process_batch(
    spark: SparkSession,
    lake: Lake,
    batch_id: str,
    processed_at: datetime,
    txn_version: int,
    registry: DataFrame,
    late_after_minutes: int,
) -> SilverResult:
    """Silver step for one batch.  A batch is a few dozen messages, so its staged and
    classified rows are collected once and re-used (two Spark jobs instead of one per counter)."""
    clock = time.perf_counter()

    def lap(name: str) -> None:
        nonlocal clock
        now = time.perf_counter()
        result.timings[name] = round(now - clock, 3)
        clock = now

    result = SilverResult()
    bronze_all = read_bronze(spark, lake)
    this = bronze_all.where(F.col("batch_id") == batch_id)
    staged_df = stage_messages(type_and_validate(this, registry, late_after_minutes), first_deliveries(bronze_all)).select(_STAGED_COLUMNS)
    staged_rows = staged_df.collect()
    staged = spark.createDataFrame(staged_rows, staged_df.schema)
    lap("silver_validate_dedupe")

    candidates = candidate_readings(staged, processed_at)
    history = spark.read.format("delta").load(lake.path("history"))
    classified_df = resolve_revisions(candidates, history)
    classified_rows = classified_df.collect()  # frozen before the history table changes
    classified = spark.createDataFrame(classified_rows, classified_df.schema)
    lap("silver_classify")

    result.events_received = len(staged_rows)
    counts: dict[str, int] = {}
    for r in staged_rows:
        if r["stage"] != _CANDIDATE:
            counts[r["stage"]] = counts.get(r["stage"], 0) + 1
        if r["stage"] == QUARANTINED:
            result.rejection_reasons[r["rejection_reason"]] = result.rejection_reasons.get(r["rejection_reason"], 0) + 1
    for r in classified_rows:
        counts[r["outcome"]] = counts.get(r["outcome"], 0) + 1
        if r["outcome"] in (NEW_READING, CORRECTION) and r["is_late"]:
            result.late_readings += 1
            result.late_readings_other_day += int(r["arrival_local_date"] != r["local_date"])
    result.outcome_counts = counts

    # quarantine (with reason and batch_id), conflicts, revision history: appended once per batch
    if counts.get(QUARANTINED):
        quarantine = staged.where(F.col("stage") == QUARANTINED).select(
            "batch_id", "line_no", "event_id", "meter_id", "interval_start", "received_at", "kwh", "revision",
            "rejection_reason", "rejection_detail", "raw_payload", F.lit(processed_at).cast("timestamp").alias("quarantined_at"),
        )
        append_once(quarantine, lake.path("quarantine"), "silver-quarantine", txn_version)
    if counts.get(CONFLICT):
        append_once(conflict_rows(classified), lake.path("conflicts"), "silver-conflicts", txn_version)
    history_outcomes = (NEW_READING, CORRECTION, STALE_REVISION, SUPERSEDED_IN_BATCH)
    if any(counts.get(o) for o in history_outcomes):
        new_history = classified.where(F.col("outcome").isin(*history_outcomes)).select(HISTORY_COLUMNS)
        append_once(new_history, lake.path("history"), "silver-revisions", txn_version)
    lap("silver_write_quarantine_conflicts_history")

    # incremental MERGE into the current table: the highest new revision per key
    result.unique_readings_touched = len({(r["meter_id"], r["interval_start"]) for r in classified_rows})
    upserts = current_upserts(classified_rows)
    if upserts:
        merge_current(spark, lake, spark.createDataFrame(upserts, CURRENT_SCHEMA))
    lap("silver_merge_current")
    result.affected_building_days = sorted({(r["building_id"], r["local_date"]) for r in classified_rows})
    return result
