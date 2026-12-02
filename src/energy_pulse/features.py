"""Features for AI: energy_features keyed by (meter_id, prediction_at).

Point-in-time rule: a feature row for prediction time T may only use a revision
whose interval had ended by T (interval_end <= T) *and* which was available in
the pipeline by T (available_at <= T).  Among those, the highest revision of
each interval is the value "as known at T".  Because available_at comes from
the append-only revision history, recomputing a row later gives the same answer
even after corrections or late readings arrive.

Rows are materialised once, when the pipeline clock first passes T, and are
never updated afterwards.

The next-hour target lives in a separate table (energy_targets), computed from
the final readings and never used to build features.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import DISPLAY_TZ, FEATURE_LOOKBACK_HOURS, INTERVAL_MINUTES, DatasetManifest
from .gold import with_operating_flag

FEATURE_SCHEMA = T.StructType(
    [
        T.StructField("meter_id", T.StringType()),
        T.StructField("prediction_at", T.TimestampType()),
        T.StructField("building_id", T.StringType()),
        T.StructField("prediction_at_local", T.StringType()),
        T.StructField("last_known_kwh", T.DoubleType()),
        T.StructField("last_known_interval_start", T.TimestampType()),
        T.StructField("minutes_since_last_known", T.DoubleType()),
        T.StructField("avg_kwh_last_4_intervals", T.DoubleType()),
        T.StructField("readings_in_last_4_intervals", T.IntegerType()),
        T.StructField("window_complete", T.BooleanType()),
        T.StructField("is_operating_hours", T.BooleanType()),
        T.StructField("local_hour", T.IntegerType()),
        T.StructField("local_weekday", T.StringType()),
        T.StructField("computed_in_batch_id", T.StringType()),
    ]
)
FEATURE_COLUMNS = [f.name for f in FEATURE_SCHEMA.fields]
FEATURE_VALUE_COLUMNS = FEATURE_COLUMNS[2:-1]  # what must not change when a row is recomputed

TARGET_SCHEMA = T.StructType(
    [
        T.StructField("meter_id", T.StringType()),
        T.StructField("prediction_at", T.TimestampType()),
        T.StructField("target_next_hour_kwh", T.DoubleType()),
        T.StructField("target_intervals", T.IntegerType()),
        T.StructField("target_complete", T.BooleanType()),
    ]
)


def prediction_times(manifest: DatasetManifest, after: datetime | None, until: datetime, every_minutes: int) -> list[datetime]:
    """Grid of prediction times in (after, until], inside the metering period."""
    first = manifest.trial_start_utc + timedelta(minutes=every_minutes)
    t = first
    out = []
    while t <= min(until, manifest.trial_end_utc):
        if after is None or t > after:
            out.append(t)
        t += timedelta(minutes=every_minutes)
    return out


def points_frame(spark: SparkSession, meter_ids: list[str], times: list[datetime]) -> DataFrame:
    schema = T.StructType([T.StructField("meter_id", T.StringType()), T.StructField("prediction_at", T.TimestampType())])
    return spark.createDataFrame([(m, t) for m in meter_ids for t in times], schema)


def readings_as_of(history: DataFrame, points: DataFrame) -> DataFrame:
    """For each prediction point, the value of every recent interval as known at that time."""
    h = history.select("meter_id", "interval_start", "interval_end", "revision", "kwh", "available_at")
    c = points.join(h, "meter_id").where(
        (F.col("available_at") <= F.col("prediction_at"))
        & (F.col("interval_end") <= F.col("prediction_at"))
        & (F.col("interval_start") >= F.col("prediction_at") - F.expr(f"INTERVAL {FEATURE_LOOKBACK_HOURS} HOURS"))
    )
    w = Window.partitionBy("meter_id", "prediction_at", "interval_start").orderBy(F.desc("revision"))
    return c.withColumn("_rk", F.row_number().over(w)).where("_rk = 1").drop("_rk")


def compute_features(
    history: DataFrame, registry: DataFrame, schedule: DataFrame, points: DataFrame, computed_in_batch_id: str
) -> DataFrame:
    asof = readings_as_of(history, points)
    keys = ["meter_id", "prediction_at"]
    last = asof.groupBy(*keys).agg(
        F.max("interval_start").alias("last_known_interval_start"),
        F.max_by("kwh", "interval_start").alias("last_known_kwh"),
    )
    window = (
        asof.where(F.col("interval_start") >= F.col("prediction_at") - F.expr(f"INTERVAL {4 * INTERVAL_MINUTES} MINUTES"))
        .groupBy(*keys)
        .agg(F.avg("kwh").alias("avg_kwh_last_4_intervals"), F.count("*").cast("int").alias("readings_in_last_4_intervals"))
    )
    local_ts = F.from_utc_timestamp("prediction_at", DISPLAY_TZ)
    out = (
        points.join(F.broadcast(registry.select("meter_id", "building_id")), "meter_id")
        .join(last, keys, "left")
        .join(window, keys, "left")
        .withColumn("readings_in_last_4_intervals", F.coalesce("readings_in_last_4_intervals", F.lit(0)))
        .withColumn("window_complete", F.col("readings_in_last_4_intervals") == 4)
        .withColumn(
            "minutes_since_last_known",
            (
                F.unix_timestamp("prediction_at")
                - F.unix_timestamp(F.col("last_known_interval_start") + F.expr(f"INTERVAL {INTERVAL_MINUTES} MINUTES"))
            ).cast("double")
            / 60.0,
        )
        .withColumn("prediction_at_local", F.date_format(local_ts, "yyyy-MM-dd HH:mm"))
        .withColumn("local_hour", F.hour(local_ts))
        .withColumn("local_weekday", F.date_format(local_ts, "E"))
        .withColumn("computed_in_batch_id", F.lit(computed_in_batch_id))
    )
    # building open at the start of the hour being predicted (published schedule)
    out = with_operating_flag(out, "prediction_at", schedule, "is_operating_hours")
    return out.select(FEATURE_COLUMNS)


def compute_targets(current: DataFrame, points: DataFrame) -> DataFrame:
    """Next-hour consumption from the final readings.  Separate table; never a feature input."""
    c = current.select("meter_id", "interval_start", "kwh")
    j = points.join(c, "meter_id").where(
        (F.col("interval_start") >= F.col("prediction_at"))
        & (F.col("interval_start") < F.col("prediction_at") + F.expr("INTERVAL 1 HOUR"))
    )
    agg = j.groupBy("meter_id", "prediction_at").agg(F.sum("kwh").alias("target_next_hour_kwh"), F.count("*").cast("int").alias("target_intervals"))
    return (
        points.join(agg, ["meter_id", "prediction_at"], "left")
        .withColumn("target_intervals", F.coalesce("target_intervals", F.lit(0)))
        .withColumn("target_complete", F.col("target_intervals") == 60 // INTERVAL_MINUTES)
        .select([f.name for f in TARGET_SCHEMA.fields])
    )
