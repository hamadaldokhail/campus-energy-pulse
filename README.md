# Campus Energy Pulse (نبض الحرم)

**Owner:** [@hamadaldokhail](https://github.com/hamadaldokhail)
**Course reference:** SDA-DSC-214 · Modern Data Engineering for AI Systems (SDAIA Academy), [@SDAIAAcademy](https://github.com/SDAIAAcademy) *optional enrichment challenge*.
Not graded, separate from the course repository and the lab submissions.

A batch-and-stream data pipeline for 15-minute electricity readings from three fictional campus buildings.
It answers *where* consumption rose, *when* it rose, and *whether a reading can be trusted*, and it prepares
leakage-free features for predicting next-hour consumption later.

```
simulated JSONL stream ─► Bronze (as received) ─► Silver (valid, current) ─► Gold (daily per building) ─► Features (as of prediction time)
                                └──────── quality report for every batch · trace from any indicator back to its message ────────┘
```

![Architecture](docs/architecture.svg)

## The problem

Meter readings arrive every 15 minutes, while building details and opening hours come from separate files. The stream is messy:

| Situation | What the pipeline does |
|---|---|
| The same message arrives twice | Dropped from processing by `event_id`; both copies stay in Bronze |
| A reading arrives hours late | Placed in the interval and local day it belongs to; that day is recomputed |
| The provider corrects a reading | Highest valid revision wins; the before/after is visible as two Delta versions |
| Same key + revision, different value | Logged as a conflict; the accepted value is kept |
| A missing or invalid reading | Quarantined with a reason (or simply absent); **never counted as zero** |

## Run it from a fresh environment

**Google Colab (what the evidence was produced with):** open
[`notebooks/campus_energy_pulse.ipynb`](notebooks/campus_energy_pulse.ipynb) in Colab
(`https://colab.research.google.com/github/hamadaldokhail/campus-energy-pulse/blob/main/notebooks/campus_energy_pulse.ipynb`)
and choose *Runtime → Run all*. The first cell clones this repository and installs `requirements.txt`.

**Locally (Linux/macOS, Python 3.13, Java 17 or 21):**

```bash
git clone https://github.com/hamadaldokhail/campus-energy-pulse.git
cd campus-energy-pulse
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q                       # rule tests + reference example + acceptance tests
jupyter notebook notebooks/campus_energy_pulse.ipynb   # or run the cells in any Jupyter
```

Delta Lake's jars are fetched from Maven Central the first time Spark starts. No credentials, keys or paid services are used.
(On Windows, Spark needs Hadoop's `winutils.exe`; use Colab or WSL instead.)

### Order of steps (what *Run all* does)

1. **Generate** the demo data with a fixed seed (`energy_pulse.generator`, seed 2026) into `data/demo/` (not committed).
2. **Plan the stream**: cut `meter_events.jsonl` into one batch file per 3 hours of `received_at` (`energy_pulse.stream`).
3. **Load reference files** in batch: `meter_registry.csv`, `building_schedule.csv` → Delta.
4. For **each batch**, in order: Bronze append → Silver checks, quarantine, de-duplication, revision merge, history →
   Gold recompute of the touched building-days → feature rows for prediction times the clock has passed →
   batch report → checkpoint (the batch is complete only now).
5. Build the next-hour **targets** (separate table).
6. Show the correction before/after, the late arrival, the chart, the feature leakage check, a trace and a batch replay.
7. Run the **acceptance tests** on the small test sets and the **pytest** suite.
8. Export the **evidence** files to `evidence/`.

## Repository layout

| Path | Content |
|---|---|
| `notebooks/campus_energy_pulse.ipynb` | main notebook, saved with the outputs of the evidence run |
| `src/energy_pulse/` | the pipeline: `generator`, `stream`, `bronze`, `silver`, `gold`, `features`, `quality`, `pipeline`, `acceptance`, `evidence`, `charts` |
| `tests/` | `test_rules.py` (one test per transformation rule), `test_reference_example.py`, `test_acceptance.py` |
| `data/test_set/` | small test sets with known results: `reference_example/` (the guide's example) and `acceptance/` |
| `docs/` | `architecture.svg`, `data_dictionary.md` (fields, keys, units), `transformation_rules.md` |
| `evidence/` | outputs of the actual Colab run: acceptance results, batch reports, daily table, features, quarantine log, trace, chart, Delta history |
| `requirements.txt` | pinned versions (PySpark 4.0.5, delta-spark 4.0.1, ...) |

Generated data (`data/demo/`), batch files and Delta tables (`lakehouse/`) are rebuilt by the notebook and are ignored by Git.

## Decisions

* **15-minute grain, kept as is.** The meter reports energy per 15-minute interval, so that interval is the unit of truth:
  it is the business key (`meter_id + interval_start`), the unit of coverage and the unit of a spike. Daily totals are
  aggregated from it; nothing is resampled, interpolated or filled.
* **Time.** Everything is stored and compared in UTC (Spark session and Python process pinned to UTC). Daily indicators and
  opening hours use **Asia/Riyadh** (UTC+03:00, no daylight saving, so every local day has 96 intervals). A reading belongs to the
  local date of its `interval_start`, not of its arrival.
* **Corrections.** Every valid revision is appended to `silver/reading_revisions` with `available_at` (when it first reached the
  pipeline). The current table holds the highest valid revision per key, updated by a MERGE guarded by `s.revision > t.revision`,
  so an older or invalid revision can never bring back an old value. Same key + same revision + different value is a conflict:
  logged, never applied. Gold rows of the affected building-days are recomputed; rows whose values did not change are left
  as they were (so `computed_in_batch_id` names the batch that last changed an indicator).
* **Duplicates.** A redelivery repeats the `event_id`; it is dropped in Silver and kept in Bronze. Every message is counted, but
  coverage counts unique valid intervals: *a message is not a reading*.
* **Missing ≠ zero.** Gold is built from the grid of *expected* intervals, so a day with no readings gets `total_kwh = NULL`
  and `day_status = NO_READINGS`, while a genuinely idle day has `0.0` and `COMPLETE`. Partial days carry a label such as
  `at least 512.30 kWh (partial: 84 of 96 intervals)`.
* **Spikes** are intervals strictly above the building's `high_kwh_threshold` (greater than, not equal to).
* **Closed day** in `building_schedule.csv`: the weekday row is present and `open_local` / `close_local` are both empty.
  `24:00` means end of day. The loader rejects a schedule without exactly 7 weekday rows per building.
* **Stream simulation.** One batch file per 3 hours of `received_at` (60 small batches of at most 62 messages); a batch is
  processed at the end of its window, which is the pipeline clock (`processed_at`) and the `available_at` of every revision it
  delivers. Features are prepared at the end of every batch run, so `prediction_at` is every 3 hours. A reading is *late* when
  it arrives more than 60 minutes after its interval ended. The hand-written test sets use 1-hour batches.
* **Idempotency without guesswork.** Rows a batch owns (Bronze, quarantine, conflicts, revision history, its report) are
  written with Delta idempotent writes (`txnAppId` + `txnVersion`), the current table with a guarded MERGE, and the checkpoint
  is written last. Replaying or retrying a batch therefore cannot double anything; the replay test shows it.
* **Features** are computed *as of* `prediction_at` from the revision history (`interval_end ≤ T` and `available_at ≤ T`) and
  written once, when the pipeline clock passes `T`. Recomputing any row later, after corrections and late readings, gives the
  same values (checked for every row). The next-hour target is a separate table, never a feature input.
* **Batch size and performance.** At this size Spark's fixed costs dominate: on a free Colab VM a trivial job takes ~0.3 s
  and a Delta commit ~0.7 s, whatever the row count. A first version with 1-hour batches measured ~16 s per batch (175 batches,
  ~45 min), mostly two MERGE statements. Now each batch's rows are collected once and reused, the current table is MERGEd from
  an in-memory source of winning revisions, the small Gold table is rewritten in one commit only when a value changed,
  Delta checksum files are off, small files are compacted every 24 batches, and batches cover 3 hours. Every batch report
  records the seconds spent in each step (`step_seconds`).

## Out of scope

Training a model (Extension C), real Kafka (Extension A), schema-change tests (Extension B), cloud deployment, dbt,
real university or personal data, alerting/dashboards, and per-revision Gold history beyond Delta time travel.

## Evidence

The `evidence/` folder holds the outputs of the actual run (see `evidence/run_manifest.json` for versions, timings and the
commit it ran from), and the notebook is committed with the same run's outputs.

<!-- EVIDENCE-SUMMARY -->

## Use of AI tools

The code, tests and documentation in this repository were written with an AI coding assistant (Claude Code), at the
owner's direction. Verification is by the automated checks committed here: the rule unit tests, the reference example and
the six acceptance tests, all executed in Google Colab, with their output saved in `evidence/` and in the notebook.
