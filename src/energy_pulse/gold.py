"""Gold: building_energy_daily, one row per building and local date (Asia/Riyadh).

The table is built from the grid of *expected* intervals (every 15-minute
interval of the local day inside the metering period), left-joined to the
current Silver readings.  That is what keeps the two cases apart:

    a day with no readings   -> accepted_intervals = 0, total_kwh = NULL, day_status = NO_READINGS
    a day of zero usage      -> accepted_intervals = 96, total_kwh = 0.0,  day_status = COMPLETE

Coverage % = accepted (unique valid) intervals / expected intervals; never
divided by the number of messages received.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import DISPLAY_TZ, INTERVAL_MINUTES, DatasetManifest, Lake

GOLD_SCHEMA = T.StructType(
    [
        T.StructField("building_id", T.StringType()),
        T.StructField("local_date", T.DateType()),
        T.StructField("building_name", T.StringType()),
        T.StructField("building_type", T.StringType()),
        T.StructField("meter_id", T.StringType()),
        T.StructField("high_kwh_threshold", T.DoubleType()),
        T.StructField("total_kwh", T.DoubleType()),
        T.StructField("total_is_partial", T.BooleanType()),
        T.StructField("total_kwh_label", T.StringType()),
        T.StructField("spike_intervals", T.IntegerType()),
        T.StructField("expected_intervals", T.IntegerType()),
        T.StructField("accepted_intervals", T.IntegerType()),
        T.StructField("missing_intervals", T.IntegerType()),
        T.StructField("coverage_pct", T.DoubleType()),
        T.StructField("day_status", T.StringType()),
        T.StructField("operating_hours_kwh", T.DoubleType()),
        T.StructField("off_hours_kwh", T.DoubleType()),
        T.StructField("expected_operating_intervals", T.IntegerType()),
        T.StructField("accepted_operating_intervals", T.IntegerType()),
        T.StructField("peak_interval_kwh", T.DoubleType()),
        T.StructField("peak_interval_start_utc", T.TimestampType()),
        T.StructField("day_closed", T.BooleanType()),
        T.StructField("latest_source_batch_id", T.StringType()),
        T.StructField("computed_in_batch_id", T.StringType()),
        T.StructField("computed_at", T.TimestampType()),
    ]
)
GOLD_COLUMNS = [f.name for f in GOLD_SCHEMA.fields]


def _step() -> Column:
    return F.expr(f"INTERVAL {INTERVAL_MINUTES} MINUTES")


def schedule_minutes(schedule: DataFrame) -> DataFrame:
    """building_id, weekday, open_min, close_min (null/null = closed day; '24:00' -> 1440)."""

    def to_min(c: str) -> Column:
        parts = F.split(F.col(c), ":")
        return F.when(F.trim(F.col(c)) == "", F.lit(None)).otherwise(
            parts.getItem(0).try_cast("int") * 60 + parts.getItem(1).try_cast("int")
        )

    return schedule.select("building_id", "weekday", to_min("open_local").alias("open_min"), to_min("close_local").alias("close_min"))


def with_operating_flag(df: DataFrame, ts_col: str, schedule: DataFrame, out_col: str = "is_operating") -> DataFrame:
    """Flag whether ``ts_col`` (UTC) falls inside the building's published local opening hours."""
    local_ts = F.from_utc_timestamp(F.col(ts_col), DISPLAY_TZ)
    sched = schedule_minutes(schedule).withColumnRenamed("building_id", "_s_building").withColumnRenamed("weekday", "_s_weekday")
    out = (
        df.withColumn("_weekday", F.date_format(local_ts, "E"))
        .withColumn("_local_min", F.hour(local_ts) * 60 + F.minute(local_ts))
        .join(
            F.broadcast(sched),
            (F.col("building_id") == F.col("_s_building")) & (F.col("_weekday") == F.col("_s_weekday")),
            "left",
        )
    )
    is_open = F.col("open_min").isNotNull() & (F.col("_local_min") >= F.col("open_min")) & (F.col("_local_min") < F.col("close_min"))
    return out.withColumn(out_col, F.coalesce(is_open, F.lit(False))).drop(
        "_weekday", "_local_min", "_s_building", "_s_weekday", "open_min", "close_min"
    )


def trial_building_days(manifest: DatasetManifest, registry_rows: list, until: datetime | None = None) -> list[tuple[str, date]]:
    """Every (building_id, local_date) of the metering period whose local day has started by ``until``."""
    tz = ZoneInfo(manifest.display_tz)
    first = manifest.trial_start_utc.astimezone(tz).date()
    last = (manifest.trial_end_utc - timedelta(seconds=1)).astimezone(tz).date()
    out = []
    d = first
    while d <= last:
        day_start = datetime(d.year, d.month, d.day, tzinfo=tz)
        if until is None or day_start <= until:
            out += [(r["building_id"], d) for r in registry_rows]
        d += timedelta(days=1)
    return out


def expected_intervals(building_days: DataFrame, registry: DataFrame, manifest: DatasetManifest) -> DataFrame:
    """One row per expected 15-minute interval: building_id, meter_id, local_date, interval_start (UTC)."""
    day_start = F.to_utc_timestamp(F.col("local_date").cast("timestamp"), DISPLAY_TZ)
    grid = (
        building_days.join(F.broadcast(registry), "building_id")
        .withColumn("_day_start", day_start)
        .withColumn(
            "interval_start",
            F.explode(F.sequence(F.col("_day_start"), F.col("_day_start") + F.expr("INTERVAL 1 DAY") - _step(), _step())),
        )
        .drop("_day_start")
    )
    return grid.where(
        (F.col("interval_start") >= F.lit(manifest.trial_start_utc).cast("timestamp"))
        & (F.col("interval_start") < F.lit(manifest.trial_end_utc).cast("timestamp"))
    )


def compute_daily(
    current: DataFrame,
    registry: DataFrame,
    schedule: DataFrame,
    building_days: DataFrame,
    manifest: DatasetManifest,
    computed_in_batch_id: str,
    computed_at: datetime,
) -> DataFrame:
    grid = with_operating_flag(expected_intervals(building_days, registry, manifest), "interval_start", schedule)
    dates = [r["local_date"] for r in building_days.select("local_date").distinct().collect()]
    readings = current.where(F.col("local_date").isin(dates)).select(
        "meter_id", "interval_start", "kwh", F.col("batch_id").alias("source_batch_id")
    )
    j = grid.join(readings, ["meter_id", "interval_start"], "left")
    known = F.col("kwh").isNotNull()
    agg = j.groupBy("building_id", "local_date", "building_name", "building_type", "meter_id", "high_kwh_threshold").agg(
        F.sum("kwh").alias("total_kwh"),  # NULL when nothing is known (never 0 by default)
        F.sum(F.when(F.col("kwh") > F.col("high_kwh_threshold"), 1).otherwise(0)).cast("int").alias("spike_intervals"),
        F.count("*").cast("int").alias("expected_intervals"),
        F.count("kwh").cast("int").alias("accepted_intervals"),
        F.sum(F.when(F.col("is_operating"), F.col("kwh"))).alias("operating_hours_kwh"),
        F.sum(F.when(~F.col("is_operating"), F.col("kwh"))).alias("off_hours_kwh"),
        F.sum(F.col("is_operating").cast("int")).cast("int").alias("expected_operating_intervals"),
        F.sum((F.col("is_operating") & known).cast("int")).cast("int").alias("accepted_operating_intervals"),
        F.max("kwh").alias("peak_interval_kwh"),
        F.max_by("interval_start", F.when(known, F.col("kwh"))).alias("peak_interval_start_utc"),
        F.max("source_batch_id").alias("latest_source_batch_id"),
        F.max("interval_start").alias("_last_interval"),
    )
    accepted, expected = F.col("accepted_intervals"), F.col("expected_intervals")
    status = F.when(accepted == 0, "NO_READINGS").when(accepted < expected, "PARTIAL").otherwise("COMPLETE")
    label = (
        F.when(accepted == 0, F.lit("no readings (unknown, not zero)"))
        .when(
            accepted < expected,
            F.format_string("at least %.2f kWh (partial: %d of %d intervals)", F.col("total_kwh"), accepted, expected),
        )
        .otherwise(F.format_string("%.2f kWh", F.col("total_kwh")))
    )
    return (
        agg.withColumn("total_is_partial", accepted < expected)
        .withColumn("total_kwh_label", label)
        .withColumn("missing_intervals", (expected - accepted).cast("int"))
        .withColumn("coverage_pct", F.round(accepted * 100.0 / expected, 2))
        .withColumn("day_status", status)
        .withColumn("day_closed", F.lit(computed_at).cast("timestamp") >= F.col("_last_interval") + _step())
        .withColumn("computed_in_batch_id", F.lit(computed_in_batch_id))
        .withColumn("computed_at", F.lit(computed_at).cast("timestamp"))
        .select(GOLD_COLUMNS)
    )


VALUE_COLUMNS = [c for c in GOLD_COLUMNS if c not in ("building_id", "local_date", "computed_in_batch_id", "computed_at")]


def _values(row) -> tuple:
    return tuple(round(row[c], 9) if isinstance(row[c], float) else row[c] for c in VALUE_COLUMNS)


def write_changed_days(spark: SparkSession, lake: Lake, rows: list, known: dict) -> list:
    """Apply recomputed building-days to Gold, changing only rows whose values changed.

    ``known`` maps (building_id, local_date) -> the row Gold holds now (as a dict).
    Gold is small (one row per building and local day), so when anything changed
    the table is rewritten from ``known`` in one Delta commit.  Rows whose values
    did not change keep their computed_in_batch_id, which therefore always names
    the batch that last changed an indicator; a batch that changes nothing (e.g. a
    replay) writes nothing.
    """
    changed = [r for r in rows if _values(known.get((r["building_id"], r["local_date"]), {c: None for c in VALUE_COLUMNS})) != _values(r)]
    if not changed:
        return []
    for r in changed:
        known[(r["building_id"], r["local_date"])] = r.asDict() if hasattr(r, "asDict") else dict(r)
    table = [tuple(row[c] for c in GOLD_COLUMNS) for _, row in sorted(known.items())]
    spark.createDataFrame(table, GOLD_SCHEMA).write.format("delta").mode("overwrite").save(lake.path("gold"))
    return changed


def summarize_window(current: DataFrame, meter_id: str, interval_starts: list[datetime], threshold: float) -> dict:
    """Indicators over an explicit window of intervals (used for the guide's 4-interval example)."""
    starts = [F.lit(s).cast("timestamp") for s in interval_starts]
    rows = current.where((F.col("meter_id") == meter_id) & F.col("interval_start").isin(*starts)).select("kwh").collect()
    values = [r["kwh"] for r in rows]
    return {
        "total_kwh": round(sum(values), 6) if values else None,
        "accepted_intervals": len(values),
        "expected_intervals": len(interval_starts),
        "coverage_pct": round(100.0 * len(values) / len(interval_starts), 2),
        "spike_intervals": sum(1 for v in values if v > threshold),
    }
