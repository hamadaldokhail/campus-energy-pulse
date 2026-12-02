# Transformation rules

Each rule below is implemented in `src/energy_pulse/` and tested in Python under `tests/`
(rule unit tests in `tests/test_rules.py`, end-to-end cases in `tests/test_reference_example.py`
and `tests/test_acceptance.py`).

## Time

| # | Rule | Where | Test |
|---|---|---|---|
| T1 | Every timestamp is stored and compared in UTC. The Spark session time zone and the Python process are pinned to UTC. | `spark.py` | all |
| T2 | Daily indicators and opening hours use Asia/Riyadh (UTC+03:00, no DST). A reading belongs to the local date of its `interval_start`. | `silver.type_and_validate`, `gold` | `test_late_flag_and_local_dates` |
| T3 | `interval_end = interval_start + 15 min`. kWh is the energy of that interval, not a cumulative total. | `silver` | |

## A. Bronze

| # | Rule | Where | Test |
|---|---|---|---|
| A1 | Reference files are loaded in batch (whole file, overwrite). The schedule must have exactly 7 rows per building. | `pipeline._load_reference` | |
| A2 | The stream is cut into batch files by `received_at`, one per 3 hours (1 hour for the test sets); lines are copied byte for byte. A batch is processed at the end of its window (`processed_at`). | `stream.plan_batches` | `test_batches_copy_lines_exactly_and_checkpoint_resumes` |
| A3 | Every message is stored as received (duplicates and errors included) with `batch_id`, `line_no`, `event_source`, `source_file`, `raw_payload`, its hash and the batch times. Fields stay text. | `bronze` | `test_parse_line_keeps_text_and_never_raises` |
| A4 | A batch is appended to Bronze once; ingesting the same batch file again is a no-op. | `bronze.ingest_batch` | Replay acceptance case |
| A5 | Resume point = IDs of completed batches, written atomically, and only after every result of the batch was saved. | `stream.Checkpoint`, `pipeline.process` | Resume acceptance case |

## B. Silver

| # | Rule | Where | Test |
|---|---|---|---|
| B1 | Checks, first failure wins: readable JSON → required fields present (`event_id`, `meter_id`, `interval_start`, `received_at`, `kwh`, `revision`) → timestamps parse → `kwh` is a number → `revision` is an integer ≥ 1 → `interval_start` on a 15-minute boundary (minute % 15 = 0, second = 0) → meter is in the registry → `kwh ≥ 0`. | `silver.type_and_validate` | `test_validation_reason` (13 cases) |
| B2 | A rejected message goes to `silver/quarantine` with `rejection_reason`, `rejection_detail`, `batch_id`, `line_no` and the raw payload. It is never counted in totals or coverage. | `silver.process_batch` | Invalid record case |
| B3 | Redelivery: a message whose `event_id` was already delivered (earlier batch, or earlier line of the same batch) is dropped from processing. Its trace stays in Bronze. | `silver.first_deliveries`, `stage_messages` | `test_redelivery_is_dropped_but_first_delivery_kept` |
| B4 | Same key + same revision + different value = **conflict**: logged in `silver/conflicts`, the accepted reading is kept. Same value under a new `event_id` is ignored. | `silver.resolve_revisions` | `test_revision_precedence_conflicts_and_staleness` |
| B5 | The current table keeps the **highest valid revision** per key. An older revision (arriving late or re-sent) or an invalid one never overwrites it; the MERGE is guarded by `s.revision > t.revision`. | `silver.resolve_revisions`, `current_upserts`, `merge_current` | same test, `test_current_upserts_take_the_highest_accepted_revision` |
| B6 | Every valid new revision is appended to `silver/reading_revisions` with `available_at` = the `processed_at` of the batch that first delivered it. This is the as-of record used to rebuild what was known at any earlier time. | `silver.process_batch` | No future leakage case |
| B7 | A late reading is placed in the interval (and local date) it belongs to; the building-days of every key the batch touched are recomputed. `is_late` = arrived more than 60 minutes after the interval ended. | `silver`, `pipeline._refresh_gold` | Late arrival case |
| B8 | Incremental merge: only the keys a batch changed are MERGEd into the current table, and only those building-days are recomputed in Gold. | `silver.merge_current`, `gold.write_changed_days` | |
| B9 | Re-running a batch cannot double anything: batch-owned rows are written once per `batch_id`; events already stored are classified `ALREADY_PROCESSED`. | `silver.write_once` | Replay case |

## C. Gold

| # | Rule | Where | Test |
|---|---|---|---|
| C1 | Built from the grid of **expected** intervals: every 15-minute interval of the local day inside the metering period (96 for a full day), left-joined to the current readings. | `gold.expected_intervals` | |
| C2 | `total_kwh` = sum of known valid readings; NULL when none are known. | `gold.compute_daily` | `test_gold_zero_day_vs_no_readings_and_partial` |
| C3 | `spike_intervals` counts `kwh > high_kwh_threshold` (strictly greater; equal is not a spike). | `gold.compute_daily` | same test (20.0 vs 20.5) |
| C4 | `coverage_pct` = accepted unique valid intervals ÷ expected intervals × 100. Never ÷ messages. | `gold.compute_daily` | same test |
| C5 | `day_status`: `NO_READINGS` (0 accepted, total NULL) vs `COMPLETE` with `total_kwh = 0.0` (a real zero day) vs `PARTIAL`. | `gold.compute_daily` | same test |
| C6 | A partial total is shown as `at least X kWh (partial: a of e intervals)`. | `gold.compute_daily` | same test |
| C7 | Opening hours: `open_local ≤ local time < close_local` on that weekday; empty cells = closed all day; `24:00` = end of day. | `gold.with_operating_flag` | `test_schedule_closed_day_and_24h` |
| C8 | Only building-days whose values changed are updated (Gold is small, so it is rewritten in one commit when anything changed; a batch that changes nothing writes nothing), so `computed_in_batch_id` names the batch that last changed it. | `gold.write_changed_days` | Correct a reading case (unaffected building row identical) |

## D. Features

| # | Rule | Where | Test |
|---|---|---|---|
| D1 | Rows keyed by `meter_id + prediction_at`, one per meter per batch run (every 3 hours), written once when the pipeline clock passes `prediction_at`, never updated. | `features`, `pipeline._prepare_features` | |
| D2 | Only revisions with `interval_end ≤ prediction_at` **and** `available_at ≤ prediction_at` are used; per interval the highest such revision is the value known at that time. | `features.readings_as_of` | `test_features_use_only_what_was_available` |
| D3 | Features: last known interval kWh (+ its age), average of the readings available in the last 4 intervals, how many were available (`window_complete`), open hours from the schedule, local hour and weekday. | `features.compute_features` | same test |
| D4 | The next-hour target is a separate table built from final readings and never used to build features. | `features.compute_targets` | |

## E. Quality and traceability

| # | Rule | Where |
|---|---|---|
| E1 | One report per batch: messages received, duplicates, rejected (with reasons), new / corrected / stale readings, conflicts, late readings, affected building-days, Delta versions. | `quality.build_report` |
| E2 | Unit of counting: messages vs readings vs revisions vs intervals (see `data_dictionary.md`). | `quality` docstring |
| E3 | Any Gold indicator can be traced to its Silver reading, every revision of it, and the Bronze batch and line that delivered each revision. | `quality.trace_indicator` |
