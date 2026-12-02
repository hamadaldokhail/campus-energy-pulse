"""Write the run's evidence files (small CSV/Markdown/JSON samples of the actual outputs)."""
from __future__ import annotations

import json
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from .pipeline import EnergyPulsePipeline


def _csv(df, path: Path) -> int:
    pdf = df.toPandas()
    pdf.to_csv(path, index=False)
    return len(pdf)


def export_tables(p: EnergyPulsePipeline, out: str | Path) -> dict:
    """Snapshot the Gold, feature, quality and quarantine outputs of the run."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    written = {
        "batch_reports.csv": _csv(p.reports(), out / "batch_reports.csv"),
        "building_energy_daily.csv": _csv(p.table("gold").orderBy("building_id", "local_date"), out / "building_energy_daily.csv"),
        "quarantine_log.csv": _csv(p.table("quarantine").orderBy("quarantined_at", "line_no"), out / "quarantine_log.csv"),
        "conflicts_log.csv": _csv(p.table("conflicts").orderBy("detected_at"), out / "conflicts_log.csv"),
        "energy_features.csv": _csv(p.table("features").orderBy("meter_id", "prediction_at"), out / "energy_features.csv"),
        "energy_targets.csv": _csv(p.table("targets").orderBy("meter_id", "prediction_at"), out / "energy_targets.csv"),
        "silver_readings_sample.csv": _csv(
            p.table("current").orderBy("interval_start", "meter_id").limit(60), out / "silver_readings_sample.csv"
        ),
    }
    multi = p.table("history").groupBy("meter_id", "interval_start").count().where("count > 1").select("meter_id", "interval_start")
    written["revision_history_multi_revision_keys.csv"] = _csv(
        p.table("history").join(multi, ["meter_id", "interval_start"]).orderBy("meter_id", "interval_start", "available_at"),
        out / "revision_history_multi_revision_keys.csv",
    )
    for name in ("current", "gold"):
        hist = (
            DeltaTable.forPath(p.spark, p.lake.path(name))
            .history()
            .select("version", "timestamp", "operation", F.to_json("operationMetrics").alias("operation_metrics"))
            .orderBy("version")
        )
        written[f"delta_history_{name}.csv"] = _csv(hist, out / f"delta_history_{name}.csv")
    return written


def markdown_table(pdf) -> str:
    cols = list(pdf.columns)
    lines = ["| " + " | ".join(map(str, cols)) + " |", "|" + "---|" * len(cols)]
    for row in pdf.itertuples(index=False):
        lines.append("| " + " | ".join(str(v) for v in row) + " |")
    return "\n".join(lines) + "\n"


def write_text(out: str | Path, name: str, text: str) -> None:
    Path(out, name).write_text(text, encoding="utf-8")


def write_json(out: str | Path, name: str, payload) -> None:
    Path(out, name).write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
