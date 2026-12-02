"""Bronze: keep every event exactly as it arrived (duplicates and errors included)."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from .config import EVENT_SOURCE, Lake
from .stream import Batch

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("batch_id", T.StringType(), False),
        T.StructField("line_no", T.IntegerType(), False),
        T.StructField("event_source", T.StringType(), False),
        T.StructField("source_file", T.StringType(), False),
        T.StructField("raw_payload", T.StringType(), False),
        T.StructField("payload_sha256", T.StringType(), False),
        T.StructField("parse_error", T.StringType(), True),
        # Payload fields as text, untouched (typing and validation happen in Silver).
        T.StructField("event_id", T.StringType(), True),
        T.StructField("meter_id", T.StringType(), True),
        T.StructField("interval_start", T.StringType(), True),
        T.StructField("received_at", T.StringType(), True),
        T.StructField("kwh", T.StringType(), True),
        T.StructField("revision", T.StringType(), True),
        T.StructField("batch_window_start", T.TimestampType(), False),
        T.StructField("batch_processed_at", T.TimestampType(), False),
        T.StructField("ingested_at_wall", T.TimestampType(), False),
    ]
)

PAYLOAD_FIELDS = ("event_id", "meter_id", "interval_start", "received_at", "kwh", "revision")


def _as_text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, (int, str)):
        return str(value)
    return json.dumps(value)


def parse_line(raw: str) -> tuple[str | None, dict]:
    """Lenient parse of one JSONL line into text fields. Never raises."""
    try:
        obj = json.loads(raw)
    except ValueError:
        return "INVALID_JSON", {}
    if not isinstance(obj, dict):
        return "NOT_A_JSON_OBJECT", {}
    return None, {f: _as_text(obj.get(f)) for f in PAYLOAD_FIELDS}


def batch_rows(batch: Batch, source_file: str, ingested_at_wall: datetime) -> list[tuple]:
    rows = []
    with open(batch.path, "r", encoding="utf-8", newline="") as fh:
        for line_no, line in enumerate(fh, start=1):
            raw = line.rstrip("\n")
            error, fields = parse_line(raw)
            rows.append(
                (
                    batch.batch_id,
                    line_no,
                    EVENT_SOURCE,
                    source_file,
                    raw,
                    hashlib.sha256(raw.encode("utf-8")).hexdigest(),
                    error,
                    *(fields.get(f) for f in PAYLOAD_FIELDS),
                    batch.window_start,
                    batch.processed_at,
                    ingested_at_wall,
                )
            )
    return rows


def ingest_batch(spark: SparkSession, lake: Lake, batch: Batch, source_file: str, txn_version: int) -> int:
    """Append the batch to Bronze once (Delta idempotent write keyed by the batch's
    txn_version), so re-ingesting the same batch file adds nothing.

    A redelivered event that arrives in a *different* batch is a different
    arrival, so it is stored again (its trace stays in the raw layer).
    Returns the number of lines in the batch file.
    """
    rows = batch_rows(batch, source_file, datetime.now(timezone.utc))
    (
        spark.createDataFrame(rows, BRONZE_SCHEMA)
        .write.format("delta")
        .mode("append")
        .option("txnAppId", "bronze-meter-events")
        .option("txnVersion", txn_version)
        .save(lake.path("bronze"))
    )
    return len(rows)


def read_bronze(spark: SparkSession, lake: Lake) -> DataFrame:
    return spark.read.format("delta").load(lake.path("bronze"))
