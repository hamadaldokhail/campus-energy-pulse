# Data dictionary

All timestamps are **UTC** (`...Z` on the wire, `timestamp` in Delta). Local dates and opening hours use
**Asia/Riyadh (UTC+03:00, no daylight saving)**, so every local day has exactly 96 fifteen-minute intervals.
Energy is **kWh consumed during one 15-minute interval** (never a cumulative meter total).

## Units of counting

| Unit | Meaning | Example counters |
|---|---|---|
| message / event | one line of the stream as delivered; a redelivery is a second message | `events_received`, `duplicate_events`, `rejected_events` |
| reading | one business key `meter_id + interval_start` | `new_readings`, `corrected_readings`, `late_readings`, `accepted_intervals` |
| revision | one `meter_id + interval_start + revision` | rows of `silver/reading_revisions` |
| interval | one slot of the expected 15-minute grid | `expected_intervals`, coverage |

A message is not a unique reading: 2,007 messages in the demo stream carry 1,895 distinct valid readings.

## Sources

### `meter_events.jsonl` (stream, one JSON object per line)

| Field | Type | Unit / format | Notes |
|---|---|---|---|
| `event_id` | string | | identity of the message; a redelivery repeats it |
| `meter_id` | string | | must exist in the registry |
| `interval_start` | string | `YYYY-MM-DDTHH:MM:SSZ` (UTC) | must sit on a 15-minute boundary |
| `received_at` | string | `YYYY-MM-DDTHH:MM:SSZ` (UTC) | when the message reached the pipeline; decides its batch |
| `kwh` | number | kWh in that 15-minute interval | must be ≥ 0; `0.0` is a valid reading |
| `revision` | integer | 1, 2, 3, ... | the provider raises it when it corrects a reading |

Business key: `meter_id + interval_start`.

### `meter_registry.csv`

| Field | Type | Notes |
|---|---|---|
| `meter_id` | string | key |
| `building_id` | string | one meter per building |
| `building_name` | string | fictional |
| `building_type` | string | academic / library / residential |
| `high_kwh_threshold` | double, kWh per 15 min | an interval is a spike when `kwh > threshold` (strictly greater) |

### `building_schedule.csv`

| Field | Type | Notes |
|---|---|---|
| `building_id` | string | exactly 7 rows per building (checked on load) |
| `weekday` | string | `Sun` `Mon` `Tue` `Wed` `Thu` `Fri` `Sat` (local) |
| `open_local` | `HH:MM` local | inclusive |
| `close_local` | `HH:MM` local | exclusive; `24:00` = end of day |

**Closed day:** the row is present and both `open_local` and `close_local` are empty.

## Delta tables (`lakehouse/<dataset>/...`)

### `bronze/meter_events` — every message exactly as received

| Column | Type | Notes |
|---|---|---|
| `batch_id` | string | e.g. `b20261105T0600Z` = messages received 06:00–09:00 UTC (1-hour windows in the test sets) |
| `line_no` | int | position in the batch file; `batch_id + line_no` is the row key |
| `event_source` | string | provenance tag of the stream |
| `source_file` | string | landing file the line came from |
| `raw_payload` | string | the line, byte for byte |
| `payload_sha256` | string | hash of `raw_payload` |
| `parse_error` | string | `INVALID_JSON` / `NOT_A_JSON_OBJECT` or null |
| `event_id`, `meter_id`, `interval_start`, `received_at`, `kwh`, `revision` | string | payload fields as text, untyped |
| `batch_window_start` | timestamp | start of the receive window |
| `batch_processed_at` | timestamp | end of the window = pipeline clock for the batch |
| `ingested_at_wall` | timestamp | real clock time of the write (audit only) |

### `silver/quarantine` — rejected messages

`batch_id`, `line_no`, payload fields as text, `rejection_reason`, `rejection_detail`, `raw_payload`, `quarantined_at`.

Rejection reasons (first failing check wins): `MALFORMED_JSON`, `MISSING_FIELD:<field>`,
`INVALID_TIMESTAMP:<field>`, `INVALID_NUMBER:kwh`, `INVALID_REVISION`, `NOT_15_MIN_ALIGNED`, `UNKNOWN_METER`, `NEGATIVE_KWH`.

### `silver/reading_revisions` — revision history (append-only)

One row per `meter_id + interval_start + revision`.

| Column | Type | Notes |
|---|---|---|
| `meter_id`, `building_id` | string | |
| `interval_start`, `interval_end` | timestamp | UTC |
| `local_date` | date | Asia/Riyadh date of `interval_start` (the day the reading belongs to) |
| `revision` | int | |
| `kwh` | double | kWh |
| `event_id`, `batch_id`, `line_no` | | the message that delivered this revision (trace to Bronze) |
| `received_at` | timestamp | |
| `available_at` | timestamp | when this revision first became available in the pipeline (= `processed_at` of its batch) |
| `is_late` | boolean | `received_at > interval_end + 60 min` |
| `arrival_local_date` | date | local date of `received_at` |
| `outcome` | string | on arrival: `NEW_READING`, `CORRECTION`, `STALE_REVISION`, `SUPERSEDED_IN_BATCH` |

### `silver/readings_current` — one row per key, highest valid revision

Same reading columns as the history plus `first_available_at` (when the key was first known).
Updated with a MERGE guarded by `s.revision > t.revision`.

### `silver/conflicts`

`meter_id`, `interval_start`, `revision`, `accepted_event_id`, `accepted_kwh`, `accepted_batch_id`,
`conflicting_event_id`, `conflicting_kwh`, `batch_id`, `line_no`, `detected_at`.

### `gold/building_energy_daily` — one row per building and local date

| Column | Type | Meaning |
|---|---|---|
| `building_id`, `local_date` | key | local date in Asia/Riyadh |
| `building_name`, `building_type`, `meter_id`, `high_kwh_threshold` | | from the registry |
| `total_kwh` | double, kWh | sum of known valid readings; **NULL when there are none** |
| `total_is_partial` | boolean | `accepted_intervals < expected_intervals` |
| `total_kwh_label` | string | what to show a user, e.g. `at least 512.30 kWh (partial: 84 of 96 intervals)` |
| `spike_intervals` | int | intervals with `kwh > high_kwh_threshold` |
| `expected_intervals` | int | 15-minute intervals of that local day inside the metering period (96 for a full day) |
| `accepted_intervals` | int | unique valid intervals received |
| `missing_intervals` | int | expected − accepted |
| `coverage_pct` | double, % | accepted ÷ expected × 100 (never ÷ messages) |
| `day_status` | string | `NO_READINGS` (0 accepted), `PARTIAL`, `COMPLETE` |
| `operating_hours_kwh`, `off_hours_kwh` | double, kWh | split by the published schedule (NULL when none known) |
| `expected_operating_intervals`, `accepted_operating_intervals` | int | |
| `peak_interval_kwh`, `peak_interval_start_utc` | | highest interval of the day |
| `day_closed` | boolean | the pipeline clock has passed the end of the local day |
| `latest_source_batch_id` | string | newest batch that delivered a contributing reading |
| `computed_in_batch_id`, `computed_at` | | batch that last changed this row (pipeline clock) |

### `features/energy_features` — key `meter_id + prediction_at`

| Column | Type | Meaning |
|---|---|---|
| `meter_id`, `prediction_at` | key | UTC; the end of each batch window (every 3 hours: 00, 03, ..., 21 UTC) |
| `building_id`, `prediction_at_local` | | |
| `last_known_kwh` | double, kWh | value of the latest interval that had ended and was available at `prediction_at` (lookback 48 h) |
| `last_known_interval_start` | timestamp | |
| `minutes_since_last_known` | double, min | `prediction_at − end of that interval` |
| `avg_kwh_last_4_intervals` | double, kWh | average of the readings available for the 4 intervals before `prediction_at` |
| `readings_in_last_4_intervals` | int, 0–4 | how many of those 4 were available |
| `window_complete` | boolean | `readings_in_last_4_intervals = 4` |
| `is_operating_hours` | boolean | building scheduled open at `prediction_at` (start of the predicted hour) |
| `local_hour`, `local_weekday` | | calendar features (local) |
| `computed_in_batch_id` | string | batch run that wrote the row (rows are never updated) |

### `features/energy_targets` — separate table

`meter_id`, `prediction_at`, `target_next_hour_kwh` (sum of the final readings in `[prediction_at, +1 h)`),
`target_intervals`, `target_complete`. Never used to compute features.

### `quality/batch_reports` — one row per batch (and per replay)

`batch_id`, `run_type` (`normal` / `replay`), `source_file`, `batch_window_start`, `processed_at`,
`events_received`, `duplicate_events`, `rejected_events`, `valid_events` (messages);
`new_readings`, `corrected_readings`, `stale_revisions`, `same_value_redeliveries`, `conflicts`, `already_processed`,
`late_readings`, `late_readings_other_day`, `unique_readings_touched` (readings);
`rejection_reasons` (JSON), `affected_building_days`, `bronze_rows_added`, `feature_rows_added`,
`silver_current_version`, `gold_version` (Delta versions after the batch), `wall_seconds`, `step_seconds` (JSON: seconds per step).
