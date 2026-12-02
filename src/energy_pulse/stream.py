"""Simulated stream: cut meter_events.jsonl into small batch files, and keep a resume point.

A batch is every message whose ``received_at`` falls in one fixed window
(default one hour).  The batch is processed at the end of its window, so the
window end is the pipeline's logical clock (``processed_at``) for that batch:
it is the moment the batch's readings become available downstream.

Lines are copied byte-for-byte, so Bronze can keep events exactly as they arrived.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .config import DEFAULT_BATCH_MINUTES, format_utc, parse_utc


@dataclass(frozen=True)
class Batch:
    batch_id: str
    path: Path
    window_start: datetime
    processed_at: datetime  # window end: when the batch's data becomes available
    messages: int


def _window_start(ts: datetime, minutes: int) -> datetime:
    epoch = int(ts.timestamp())
    size = minutes * 60
    return datetime.fromtimestamp(epoch - epoch % size, tz=timezone.utc)


def plan_batches(events_file: str | Path, landing_dir: str | Path, batch_minutes: int = DEFAULT_BATCH_MINUTES) -> list[Batch]:
    """Split the stream into landing/<batch_id>.jsonl files (deterministic, safe to re-run)."""
    landing = Path(landing_dir)
    landing.mkdir(parents=True, exist_ok=True)
    groups: dict[datetime, list[str]] = {}
    window = None
    with open(events_file, "r", encoding="utf-8", newline="") as fh:
        for line in fh:
            raw = line.rstrip("\n")
            if not raw.strip():
                continue
            # received_at is transport metadata stamped on every message on arrival.
            # A line too broken to read it stays with the batch it arrived in.
            try:
                window = _window_start(parse_utc(json.loads(raw)["received_at"]), batch_minutes)
            except (ValueError, KeyError, TypeError):
                if window is None:
                    raise ValueError(f"cannot place the first stream line in a batch: {raw[:80]!r}")
            groups.setdefault(window, []).append(raw)

    batches = []
    for start in sorted(groups):
        batch_id = "b" + start.strftime("%Y%m%dT%H%MZ")
        path = landing / f"{batch_id}.jsonl"
        lines = groups[start]
        payload = "".join(f"{raw}\n" for raw in lines)
        if not path.exists() or path.read_text(encoding="utf-8") != payload:
            path.write_text(payload, encoding="utf-8", newline="\n")
        batches.append(Batch(batch_id, path, start, start + timedelta(minutes=batch_minutes), len(lines)))
    return batches


class Checkpoint:
    """Reusable resume point: the IDs of completed batches, saved atomically.

    A batch is only added after all of its results were written successfully.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def completed(self) -> list[str]:
        if not self.path.exists():
            return []
        return json.loads(self.path.read_text(encoding="utf-8"))["completed_batches"]

    def mark_completed(self, batch: Batch) -> None:
        done = self.completed()
        if batch.batch_id in done:
            return
        done.append(batch.batch_id)
        state = {
            "stream": "meter_events",
            "completed_batches": done,
            "last_completed_batch": batch.batch_id,
            "last_processed_at": format_utc(batch.processed_at),
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)  # atomic: never a half-written checkpoint
