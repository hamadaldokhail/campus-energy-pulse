"""Orchestration: reference load -> per batch (Bronze -> Silver -> Gold -> Features -> report) -> checkpoint."""
from __future__ import annotations

import csv
import time
from datetime import timedelta, timezone
from pathlib import Path
from typing import Callable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import features, gold, quality, silver
from .bronze import BRONZE_SCHEMA, ingest_batch
from .config import DEFAULT_BATCH_MINUTES, DEFAULT_LATE_AFTER_MINUTES, DatasetManifest, Lake
from .stream import Batch, Checkpoint, plan_batches

REGISTRY_SCHEMA = T.StructType(
    [
        T.StructField("meter_id", T.StringType()),
        T.StructField("building_id", T.StringType()),
        T.StructField("building_name", T.StringType()),
        T.StructField("building_type", T.StringType()),
        T.StructField("high_kwh_threshold", T.DoubleType()),
    ]
)
SCHEDULE_SCHEMA = T.StructType(
    [
        T.StructField("building_id", T.StringType()),
        T.StructField("weekday", T.StringType()),
        T.StructField("open_local", T.StringType()),
        T.StructField("close_local", T.StringType()),
    ]
)
WEEKDAYS = {"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}


def _nullable(schema: T.StructType) -> T.StructType:
    return T.StructType([T.StructField(f.name, f.dataType, True) for f in schema.fields])


TABLE_SCHEMAS = {
    "bronze": BRONZE_SCHEMA,
    "quarantine": silver.QUARANTINE_SCHEMA,
    "conflicts": silver.CONFLICT_SCHEMA,
    "history": silver.HISTORY_SCHEMA,
    "current": silver.CURRENT_SCHEMA,
    "gold": gold.GOLD_SCHEMA,
    "features": features.FEATURE_SCHEMA,
    "targets": features.TARGET_SCHEMA,
    "reports": quality.REPORT_SCHEMA,
}


class EnergyPulsePipeline:
    """One pipeline run over one dataset directory, writing Delta tables under ``lake_dir``.

    A new instance pointed at the same ``lake_dir`` resumes from the checkpoint.
    """

    def __init__(
        self,
        spark: SparkSession,
        dataset_dir: str | Path,
        lake_dir: str | Path,
        batch_minutes: int = DEFAULT_BATCH_MINUTES,
        late_after_minutes: int = DEFAULT_LATE_AFTER_MINUTES,
        feature_every_minutes: int | None = None,
        compact_every: int = 24,
        log: Callable[[str], None] | None = print,
    ):
        self.spark = spark
        self.dataset = Path(dataset_dir).resolve()
        self.lake = Lake(Path(lake_dir).resolve())
        self.manifest = DatasetManifest.load(self.dataset)
        self.batch_minutes = batch_minutes
        self.late_after_minutes = late_after_minutes
        self.feature_every_minutes = feature_every_minutes or batch_minutes
        self.compact_every = compact_every
        self.checkpoint = Checkpoint(self.lake.checkpoint_file)
        self.log = log or (lambda _msg: None)
        self._setup_done = False

    # -- setup ---------------------------------------------------------------
    def setup(self) -> None:
        for name, schema in TABLE_SCHEMAS.items():
            path = Path(self.lake.path(name))
            if not (path / "_delta_log").exists():
                self.spark.createDataFrame([], _nullable(schema)).write.format("delta").save(str(path))
        self._load_reference()
        # bookkeeping kept in memory between batches (re-read from the tables on every start)
        self.gold_rows = {(r["building_id"], r["local_date"]): r.asDict() for r in self.table("gold").collect()}
        last = self.table("features").agg(F.max("prediction_at").alias("t")).first()["t"]
        self.last_feature_time = last.replace(tzinfo=timezone.utc) if last is not None else None  # collected naive, in UTC
        self.batches = plan_batches(self.dataset / "meter_events.jsonl", self.dataset / "landing" / "meter_events", self.batch_minutes)
        self._setup_done = True

    def _load_reference(self) -> None:
        """Reference files are loaded in batch (whole file, overwrite) and checked."""
        with open(self.dataset / "building_schedule.csv", newline="", encoding="utf-8") as fh:
            sched_rows = list(csv.DictReader(fh))
        with open(self.dataset / "meter_registry.csv", newline="", encoding="utf-8") as fh:
            reg_rows = list(csv.DictReader(fh))
        for r in reg_rows:
            days = [s["weekday"] for s in sched_rows if s["building_id"] == r["building_id"]]
            if sorted(days) != sorted(WEEKDAYS):
                raise ValueError(f"schedule for {r['building_id']} must have exactly one row per weekday, got {days}")
        reg = self.spark.read.csv(str(self.dataset / "meter_registry.csv"), header=True, schema=REGISTRY_SCHEMA)
        sch = self.spark.read.csv(str(self.dataset / "building_schedule.csv"), header=True, schema=SCHEDULE_SCHEMA)
        reg.write.format("delta").mode("overwrite").save(self.lake.path("registry"))
        sch.write.format("delta").mode("overwrite").save(self.lake.path("schedule"))
        self.registry = self.spark.read.format("delta").load(self.lake.path("registry")).cache()
        self.schedule = self.spark.read.format("delta").load(self.lake.path("schedule")).cache()
        self.registry_rows = self.registry.collect()
        self.meter_ids = sorted(r["meter_id"] for r in self.registry_rows)
        self.trial_days = set(gold.trial_building_days(self.manifest, self.registry_rows))

    def table(self, name: str, version: int | None = None) -> DataFrame:
        reader = self.spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", version)
        return reader.load(self.lake.path(name))

    # -- running -------------------------------------------------------------
    def pending(self) -> list[Batch]:
        done = set(self.checkpoint.completed())
        return [b for b in self.batches if b.batch_id not in done]

    def run(self, max_batches: int | None = None, verbose_every: int = 24) -> list[dict]:
        """Process pending batches in order.  ``max_batches`` stops early (to test resume)."""
        if not self._setup_done:
            self.setup()
        reports = []
        todo = self.pending()
        if max_batches is not None:
            todo = todo[:max_batches]
        for i, batch in enumerate(todo, start=1):
            report = self.process(batch)
            reports.append(report)
            if self.compact_every and i % self.compact_every == 0:
                self.compact()
            if verbose_every and (i % verbose_every == 0 or i == len(todo)):
                self.log(f"{i}/{len(todo)} " + quality.format_report(report))
        return reports

    def compact(self) -> None:
        """Bin-pack the many small files that one-commit-per-batch creates (Delta OPTIMIZE)."""
        for name in ("bronze", "history", "current", "features", "reports"):
            DeltaTable.forPath(self.spark, self.lake.path(name)).optimize().executeCompaction()

    def replay(self, batch_id: str) -> dict:
        """Process an already completed batch again (acceptance test: replay must not double anything)."""
        if not self._setup_done:
            self.setup()
        batch = next(b for b in self.batches if b.batch_id == batch_id)
        return self.process(batch, run_type="replay")

    def process(self, batch: Batch, run_type: str = "normal") -> dict:
        t0 = time.perf_counter()
        source_file = str(batch.path.relative_to(self.dataset)).replace("\\", "/")

        # Delta idempotent-write version for this batch: increases with the pipeline clock
        txn_version = int(batch.processed_at.timestamp()) // 60

        steps: dict = {}
        clock = time.perf_counter()

        def lap(name: str) -> None:
            nonlocal clock
            now = time.perf_counter()
            steps[name] = round(now - clock, 3)
            clock = now

        # A. Bronze
        if run_type == "replay":
            before = self.table("bronze").count()
            ingest_batch(self.spark, self.lake, batch, source_file, txn_version)
            bronze_added = self.table("bronze").count() - before
        else:
            bronze_added = ingest_batch(self.spark, self.lake, batch, source_file, txn_version)
        lap("bronze")
        # B. Silver
        result = silver.process_batch(
            self.spark, self.lake, batch.batch_id, batch.processed_at, txn_version, self.registry, self.late_after_minutes
        )
        steps.update(result.timings)
        clock = time.perf_counter()
        # C. Gold: days touched by this batch + days that have started since
        self._refresh_gold(batch, result)
        lap("gold")
        # D. Features: prepare rows for every prediction time the clock has passed
        feature_rows = self._prepare_features(batch) if run_type == "normal" else 0
        lap("features")
        # E. Quality report
        report = quality.build_report(
            batch_id=batch.batch_id,
            run_type=run_type,
            source_file=source_file,
            window_start=batch.window_start,
            processed_at=batch.processed_at,
            result=result,
            bronze_rows_added=bronze_added,
            feature_rows_added=feature_rows,
            silver_current_version=quality.delta_version(self.lake.path("current")),
            gold_version=quality.delta_version(self.lake.path("gold")),
            wall_seconds=time.perf_counter() - t0,
            step_seconds=steps,
        )
        quality.save_report(self.spark, self.lake, report, txn_version)
        # Only now is the batch complete: every result above was saved.
        if run_type == "normal":
            self.checkpoint.mark_completed(batch)
        return report

    def _refresh_gold(self, batch: Batch, result: "silver.SilverResult") -> None:
        started = set(gold.trial_building_days(self.manifest, self.registry_rows, until=batch.processed_at))
        days = (set(result.affected_building_days) | (started - set(self.gold_rows))) & self.trial_days
        if not days:
            return
        schema = T.StructType([T.StructField("building_id", T.StringType()), T.StructField("local_date", T.DateType())])
        building_days = self.spark.createDataFrame(sorted(days), schema)
        rows = gold.compute_daily(
            self.table("current"), self.registry, self.schedule, building_days, self.manifest, batch.batch_id, batch.processed_at
        ).collect()
        gold.write_changed_days(self.spark, self.lake, rows, self.gold_rows)

    def _prepare_features(self, batch: Batch) -> int:
        times = features.prediction_times(self.manifest, self.last_feature_time, batch.processed_at, self.feature_every_minutes)
        if not times:
            return 0
        points = features.points_frame(self.spark, self.meter_ids, times)
        history = self.table("history").where(
            F.col("interval_start") >= F.lit(times[0] - timedelta(hours=features.FEATURE_LOOKBACK_HOURS)).cast("timestamp")
        )
        rows = features.compute_features(history, self.registry, self.schedule, points, batch.batch_id)
        silver.append_once(rows, self.lake.path("features"), "energy-features", int(times[-1].timestamp()) // 60)
        self.last_feature_time = times[-1]
        return len(times) * len(self.meter_ids)

    def finalize(self) -> None:
        """Next-hour targets from the final readings (kept apart from the features)."""
        m = self.manifest
        times = features.prediction_times(m, None, m.trial_end_utc - timedelta(hours=1), self.feature_every_minutes)
        points = features.points_frame(self.spark, self.meter_ids, times)
        targets = features.compute_targets(self.table("current"), points)
        targets.write.format("delta").mode("overwrite").save(self.lake.path("targets"))

    # -- helpers used by the notebook and the acceptance tests ----------------
    def recompute_features(self, meter_id: str, prediction_at, history_version: int | None = None) -> dict:
        points = features.points_frame(self.spark, [meter_id], [prediction_at])
        row = features.compute_features(self.table("history", history_version), self.registry, self.schedule, points, "recompute").first()
        return {c: row[c] for c in features.FEATURE_VALUE_COLUMNS}

    def stored_features(self, meter_id: str, prediction_at) -> dict:
        row = (
            self.table("features")
            .where((F.col("meter_id") == meter_id) & (F.col("prediction_at") == F.lit(prediction_at).cast("timestamp")))
            .first()
        )
        return {c: row[c] for c in features.FEATURE_VALUE_COLUMNS}

    def reports(self) -> DataFrame:
        return self.table("reports").orderBy("processed_at", "run_type")
