"""Shared constants, time helpers and storage layout for Campus Energy Pulse."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

# All timestamps are stored and compared in UTC.  Daily indicators and the
# building operating schedules are expressed in this display time zone.
# Asia/Riyadh is UTC+03:00 all year (no daylight saving), so every local day
# has exactly 96 fifteen-minute intervals.
DISPLAY_TZ = "Asia/Riyadh"

INTERVAL_MINUTES = 15
INTERVALS_PER_DAY = 24 * 60 // INTERVAL_MINUTES  # 96

# Provenance tag written on every Bronze row ("the event source").
EVENT_SOURCE = "campus-meter-provider/jsonl-stream (simulated)"

# Wire format of every timestamp in meter_events.jsonl, e.g. 2026-11-01T06:15:00Z
TIMESTAMP_FMT = "%Y-%m-%dT%H:%M:%SZ"
SPARK_TIMESTAMP_PATTERN = "yyyy-MM-dd'T'HH:mm:ssXXX"

REQUIRED_EVENT_FIELDS = ("event_id", "meter_id", "interval_start", "received_at", "kwh", "revision")

# A reading is "late" when it reaches the pipeline more than this many minutes
# after its interval ended.
DEFAULT_LATE_AFTER_MINUTES = 60
# Micro-batch size of the simulated stream (by received_at).  Features are prepared
# at the end of every batch run, so this is also the prediction cadence.
DEFAULT_BATCH_MINUTES = 180
# How far back "last known interval" may look.
FEATURE_LOOKBACK_HOURS = 48

# Delta tables, relative to the lake root.
TABLES = {
    "registry": "reference/meter_registry",
    "schedule": "reference/building_schedule",
    "bronze": "bronze/meter_events",
    "quarantine": "silver/quarantine",
    "conflicts": "silver/conflicts",
    "history": "silver/reading_revisions",
    "current": "silver/readings_current",
    "gold": "gold/building_energy_daily",
    "features": "features/energy_features",
    "targets": "features/energy_targets",
    "reports": "quality/batch_reports",
}


def parse_utc(value: str) -> datetime:
    """Parse a wire timestamp such as 2026-11-01T06:15:00Z into an aware UTC datetime."""
    return datetime.strptime(value, TIMESTAMP_FMT).replace(tzinfo=timezone.utc)


def format_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime(TIMESTAMP_FMT)


@dataclass(frozen=True)
class DatasetManifest:
    """Describes one dataset: where the trial (metering) period starts and ends."""

    name: str
    trial_start_utc: datetime  # first expected interval_start (inclusive)
    trial_end_utc: datetime  # end of the metering period (exclusive)
    display_tz: str = DISPLAY_TZ
    seed: int | None = None
    description: str = ""

    @classmethod
    def load(cls, dataset_dir: str | Path) -> "DatasetManifest":
        raw = json.loads((Path(dataset_dir) / "manifest.json").read_text(encoding="utf-8"))
        return cls(
            name=raw["name"],
            trial_start_utc=parse_utc(raw["trial_start_utc"]),
            trial_end_utc=parse_utc(raw["trial_end_utc"]),
            display_tz=raw.get("display_tz", DISPLAY_TZ),
            seed=raw.get("seed"),
            description=raw.get("description", ""),
        )

    def save(self, dataset_dir: str | Path) -> None:
        payload = {
            "name": self.name,
            "description": self.description,
            "seed": self.seed,
            "display_tz": self.display_tz,
            "trial_start_utc": format_utc(self.trial_start_utc),
            "trial_end_utc": format_utc(self.trial_end_utc),
            "interval_minutes": INTERVAL_MINUTES,
        }
        path = Path(dataset_dir) / "manifest.json"
        path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


@dataclass(frozen=True)
class Lake:
    """Locations of the Delta tables and the stream checkpoint for one pipeline run."""

    root: Path

    def path(self, table: str) -> str:
        return str(Path(self.root) / TABLES[table])

    @property
    def checkpoint_file(self) -> Path:
        return Path(self.root) / "_checkpoints" / "meter_events_stream.json"
