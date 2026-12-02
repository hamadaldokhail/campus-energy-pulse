"""Quality monitoring (one report per batch) and traceability (indicator -> Silver -> Bronze).

Unit of counting
----------------
* message / event   = one line of the stream, as delivered.  A redelivery is a second message.
* reading           = one business key (meter_id, interval_start).  Many messages can carry
                      the same reading (redeliveries, corrections, conflicts).
* revision          = one (meter_id, interval_start, revision).
* interval          = one 15-minute slot of the expected grid (used for coverage).
Event counters (events_received, duplicate_events, rejected_events, ...) count
messages; reading counters (new_readings, corrected_readings, late_readings)
count keys.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import silver
from .config import Lake

REPORT_SCHEMA = T.StructType(
    [
        T.StructField("batch_id", T.StringType()),
        T.StructField("run_type", T.StringType()),
        T.StructField("source_file", T.StringType()),
        T.StructField("batch_window_start", T.TimestampType()),
        T.StructField("processed_at", T.TimestampType()),
        T.StructField("events_received", T.IntegerType()),
        T.StructField("duplicate_events", T.IntegerType()),
        T.StructField("rejected_events", T.IntegerType()),
        T.StructField("valid_events", T.IntegerType()),
        T.StructField("new_readings", T.IntegerType()),
        T.StructField("corrected_readings", T.IntegerType()),
        T.StructField("stale_revisions", T.IntegerType()),
        T.StructField("same_value_redeliveries", T.IntegerType()),
        T.StructField("conflicts", T.IntegerType()),
        T.StructField("already_processed", T.IntegerType()),
        T.StructField("late_readings", T.IntegerType()),
        T.StructField("late_readings_other_day", T.IntegerType()),
        T.StructField("unique_readings_touched", T.IntegerType()),
        T.StructField("rejection_reasons", T.StringType()),
        T.StructField("affected_building_days", T.StringType()),
        T.StructField("bronze_rows_added", T.IntegerType()),
        T.StructField("feature_rows_added", T.IntegerType()),
        T.StructField("silver_current_version", T.LongType()),
        T.StructField("gold_version", T.LongType()),
        T.StructField("wall_seconds", T.DoubleType()),
        T.StructField("step_seconds", T.StringType()),
    ]
)
REPORT_COLUMNS = [f.name for f in REPORT_SCHEMA.fields]


def delta_version(path: str) -> int:
    """Latest committed version of a Delta table (read from its transaction log)."""
    log = Path(path) / "_delta_log"
    versions = [int(p.name.split(".")[0]) for p in log.glob("*.json") if p.name.split(".")[0].isdigit()]
    return max(versions) if versions else -1


def build_report(
    *,
    batch_id: str,
    run_type: str,
    source_file: str,
    window_start: datetime,
    processed_at: datetime,
    result: "silver.SilverResult",
    bronze_rows_added: int,
    feature_rows_added: int,
    silver_current_version: int,
    gold_version: int,
    wall_seconds: float,
    step_seconds: dict,
) -> dict:
    c = result.outcome_counts
    dup, rej = c.get(silver.DUPLICATE_EVENT, 0), c.get(silver.QUARANTINED, 0)
    return {
        "batch_id": batch_id,
        "run_type": run_type,
        "source_file": source_file,
        "batch_window_start": window_start,
        "processed_at": processed_at,
        "events_received": result.events_received,
        "duplicate_events": dup,
        "rejected_events": rej,
        "valid_events": result.events_received - dup - rej,
        "new_readings": c.get(silver.NEW_READING, 0),
        "corrected_readings": c.get(silver.CORRECTION, 0),
        "stale_revisions": c.get(silver.STALE_REVISION, 0) + c.get(silver.SUPERSEDED_IN_BATCH, 0),
        "same_value_redeliveries": c.get(silver.SAME_VALUE_REDELIVERY, 0),
        "conflicts": c.get(silver.CONFLICT, 0),
        "already_processed": c.get(silver.ALREADY_PROCESSED, 0),
        "late_readings": result.late_readings,
        "late_readings_other_day": result.late_readings_other_day,
        "unique_readings_touched": result.unique_readings_touched,
        "rejection_reasons": json.dumps(result.rejection_reasons, sort_keys=True),
        "affected_building_days": ";".join(f"{b}@{d.isoformat()}" for b, d in result.affected_building_days),
        "bronze_rows_added": bronze_rows_added,
        "feature_rows_added": feature_rows_added,
        "silver_current_version": silver_current_version,
        "gold_version": gold_version,
        "wall_seconds": round(wall_seconds, 3),
        "step_seconds": json.dumps(step_seconds),
    }


def save_report(spark: SparkSession, lake: Lake, report: dict, txn_version: int) -> None:
    """Normal runs append once per batch (Delta idempotent write); every replay adds its own row."""
    writer = spark.createDataFrame([tuple(report[c] for c in REPORT_COLUMNS)], REPORT_SCHEMA).write.format("delta").mode("append")
    if report["run_type"] == "normal":
        writer = writer.option("txnAppId", "quality-batch-reports").option("txnVersion", txn_version)
    writer.save(lake.path("reports"))


def format_report(report: dict) -> str:
    return (
        f"[{report['run_type']}] {report['batch_id']}: {report['events_received']} msgs | "
        f"dup {report['duplicate_events']} | rejected {report['rejected_events']} | "
        f"new {report['new_readings']} | corrected {report['corrected_readings']} | "
        f"stale {report['stale_revisions']} | conflicts {report['conflicts']} | late {report['late_readings']} | "
        f"already processed {report['already_processed']}"
    )


# ---------------------------------------------------------------------------
# Traceability
# ---------------------------------------------------------------------------
def trace_indicator(spark: SparkSession, lake: Lake, building_id: str, local_date: str, interval_start_utc: str | None = None) -> dict:
    """Follow one Gold indicator back to its Silver reading(s) and the Bronze batch/line that delivered them.

    If ``interval_start_utc`` is not given, the day's peak interval is traced.
    """
    gold = spark.read.format("delta").load(lake.path("gold"))
    g = gold.where((F.col("building_id") == building_id) & (F.col("local_date") == F.lit(local_date).cast("date"))).first()
    if g is None:
        raise ValueError(f"no gold row for {building_id} {local_date}")
    target_ts = F.lit(interval_start_utc).cast("timestamp") if interval_start_utc else F.lit(g["peak_interval_start_utc"])

    current = spark.read.format("delta").load(lake.path("current"))
    reading = current.where((F.col("meter_id") == g["meter_id"]) & (F.col("interval_start") == target_ts)).first()
    history = (
        spark.read.format("delta")
        .load(lake.path("history"))
        .where((F.col("meter_id") == g["meter_id"]) & (F.col("interval_start") == target_ts))
        .orderBy("available_at", "revision")
        .collect()
    )
    bronze = spark.read.format("delta").load(lake.path("bronze"))
    event_ids = [h["event_id"] for h in history]
    deliveries = (
        bronze.where(F.col("event_id").isin(event_ids))
        .select("batch_id", "line_no", "event_source", "source_file", "raw_payload", "batch_processed_at", "event_id")
        .orderBy("batch_processed_at", "line_no")
        .collect()
        if event_ids
        else []
    )
    day_readings = current.where((F.col("meter_id") == g["meter_id"]) & (F.col("local_date") == F.lit(local_date).cast("date")))
    check = day_readings.agg(
        F.sum("kwh").alias("sum_kwh"),
        F.count("*").alias("n"),
        F.sum((F.col("kwh") > F.lit(g["high_kwh_threshold"])).cast("int")).alias("spikes"),
    ).first()
    return {
        "gold": g.asDict(),
        "recomputed_from_silver": check.asDict(),
        "silver_current": reading.asDict() if reading else None,
        "silver_revisions": [h.asDict() for h in history],
        "bronze_deliveries": [d.asDict() for d in deliveries],
    }


def trace_markdown(trace: dict) -> str:
    g, s = trace["gold"], trace["silver_current"]
    chk = trace["recomputed_from_silver"]
    lines = [
        f"### Trace: {g['building_id']} on {g['local_date']} (local, Asia/Riyadh)",
        "",
        "**1. Gold indicator** (`gold/building_energy_daily`)",
        "",
        f"- total_kwh = {g['total_kwh']} ({g['total_kwh_label']}), spike_intervals = {g['spike_intervals']}, "
        f"coverage = {g['accepted_intervals']}/{g['expected_intervals']} = {g['coverage_pct']}%, status = {g['day_status']}",
        f"- last changed by batch `{g['computed_in_batch_id']}`; newest contributing reading came from `{g['latest_source_batch_id']}`",
        f"- recomputed directly from Silver: sum = {round(chk['sum_kwh'] or 0, 4)} kWh over {chk['n']} readings, "
        f"{chk['spikes']} above {g['high_kwh_threshold']} kWh",
        "",
    ]
    if s:
        lines += [
            "**2. Silver reading** (`silver/readings_current`, key = meter_id + interval_start)",
            "",
            f"- {s['meter_id']} @ {s['interval_start']} UTC -> {s['kwh']} kWh, revision {s['revision']}, "
            f"event `{s['event_id']}`, delivered in batch `{s['batch_id']}` line {s['line_no']}, available at {s['available_at']} UTC",
            "",
            "Revision history (`silver/reading_revisions`):",
            "",
            "| revision | kwh | event_id | batch_id | available_at (UTC) | outcome on arrival |",
            "|---|---|---|---|---|---|",
        ]
        for h in trace["silver_revisions"]:
            lines.append(f"| {h['revision']} | {h['kwh']} | `{h['event_id']}` | `{h['batch_id']}` | {h['available_at']} | {h['outcome']} |")
        lines += ["", "**3. Bronze deliveries** (`bronze/meter_events`, exactly as received)", ""]
        lines += ["| batch_id | line | source | raw payload |", "|---|---|---|---|"]
        for d in trace["bronze_deliveries"]:
            lines.append(f"| `{d['batch_id']}` | {d['line_no']} | {d['source_file']} | `{d['raw_payload']}` |")
    return "\n".join(lines) + "\n"
