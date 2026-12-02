"""Acceptance tests from section 05 of the guide, run on the small test sets.

Each check records what was expected, what was observed and whether it passed.
The same functions back the pytest suite (tests/test_acceptance.py) and the
evidence file written by the notebook (evidence/acceptance_results.md).
"""
from __future__ import annotations

import json
import shutil
from dataclasses import asdict, dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import parse_utc
from .features import FEATURE_VALUE_COLUMNS, compute_features
from .gold import summarize_window
from .pipeline import EnergyPulsePipeline


# The hand-written test sets put one situation in each hour, so they are cut into 1-hour batches.
TEST_BATCH_MINUTES = 60


@dataclass
class Check:
    case: str
    check: str
    expected: str
    observed: str
    passed: bool


def _norm(value):
    return round(value, 9) if isinstance(value, float) else value


def _rows(df: DataFrame, drop: tuple = ()) -> list[tuple]:
    cols = [c for c in df.columns if c not in drop]
    return sorted((tuple(_norm(v) for v in r) for r in df.select(cols).collect()), key=repr)


def _same_features(a: dict, b: dict) -> bool:
    return {k: _norm(v) for k, v in a.items()} == {k: _norm(v) for k, v in b.items()}


def _versions(p: EnergyPulsePipeline) -> dict[str, dict]:
    rows = p.table("reports").where(F.col("run_type") == "normal").collect()
    return {r["batch_id"]: {"current": r["silver_current_version"], "gold": r["gold_version"]} for r in rows}


def _gold_row(p: EnergyPulsePipeline, building_id: str, local_date: str, version: int | None = None):
    return (
        p.table("gold", version)
        .where((F.col("building_id") == building_id) & (F.col("local_date") == F.lit(local_date).cast("date")))
        .first()
    )


def _kwh(p: EnergyPulsePipeline, meter_id: str, interval_start: str, version: int | None = None):
    row = (
        p.table("current", version)
        .where((F.col("meter_id") == meter_id) & (F.col("interval_start") == F.lit(parse_utc(interval_start)).cast("timestamp")))
        .first()
    )
    return None if row is None else row["kwh"]


def _snapshot(p: EnergyPulsePipeline) -> dict:
    cur = p.table("current").agg(F.count("*").alias("n"), F.round(F.sum("kwh"), 6).alias("kwh")).first()
    g = p.table("gold").agg(F.round(F.sum("total_kwh"), 6).alias("kwh"), F.sum("spike_intervals").alias("spikes")).first()
    return {
        "logical_readings": cur["n"],
        "silver_total_kwh": cur["kwh"],
        "gold_total_kwh": g["kwh"],
        "gold_spike_intervals": g["spikes"],
        "bronze_rows": p.table("bronze").count(),
        "quarantine_rows": p.table("quarantine").count(),
        "revision_rows": p.table("history").count(),
        "conflict_rows": p.table("conflicts").count(),
        "feature_rows": p.table("features").count(),
    }


def _fresh(path: Path) -> Path:
    if path.exists():
        shutil.rmtree(path)
    return path


# ---------------------------------------------------------------------------
def run_reference_example(spark: SparkSession, dataset_dir: str | Path, work_dir: str | Path) -> list[Check]:
    dataset_dir = Path(dataset_dir)
    exp = json.loads((dataset_dir / "expected.json").read_text(encoding="utf-8"))
    from .testset import REFERENCE_WINDOW

    window = [parse_utc(s) for s in REFERENCE_WINDOW]
    thr = exp["threshold_kwh"]
    p = EnergyPulsePipeline(spark, dataset_dir, _fresh(Path(work_dir) / "reference_example"), batch_minutes=TEST_BATCH_MINUTES, log=None)
    p.run()
    v = _versions(p)[exp["after_step_3"]["batch_id"]]["current"]
    mid = summarize_window(p.table("current", v), "M-T1", window, thr)
    end = summarize_window(p.table("current"), "M-T1", window, thr)
    q = p.table("quarantine").collect()
    f = exp["final"]
    case = "Reference example (4-interval window, 20 kWh)"
    return [
        Check(case, "before correction and late reading: total", "22 kWh", f"{mid['total_kwh']} kWh", mid["total_kwh"] == 22.0),
        Check(case, "before correction and late reading: coverage", "50% (2 of 4)", f"{mid['coverage_pct']}% ({mid['accepted_intervals']} of 4)", mid["coverage_pct"] == 50.0),
        Check(case, "final total", f"{f['total_kwh']} kWh", f"{end['total_kwh']} kWh", end["total_kwh"] == f["total_kwh"]),
        Check(case, "final coverage", f"{f['coverage_pct']}%", f"{end['coverage_pct']}%", end["coverage_pct"] == f["coverage_pct"]),
        Check(case, "spike intervals (> 20, not >=)", str(f["spike_intervals"]), str(end["spike_intervals"]), end["spike_intervals"] == f["spike_intervals"]),
        Check(
            case,
            "quarantined records",
            f"{f['quarantined_records']} (NEGATIVE_KWH)",
            f"{len(q)} ({', '.join(r['rejection_reason'] for r in q)})",
            len(q) == f["quarantined_records"] and q[0]["rejection_reason"] == "NEGATIVE_KWH",
        ),
    ]


def run_acceptance(spark: SparkSession, dataset_dir: str | Path, work_dir: str | Path) -> tuple[list[Check], dict]:
    dataset_dir, work_dir = Path(dataset_dir), Path(work_dir)
    exp = json.loads((dataset_dir / "expected.json").read_text(encoding="utf-8"))
    batches = exp["batches"]
    checks: list[Check] = []
    details: dict = {}

    full = EnergyPulsePipeline(spark, dataset_dir, _fresh(work_dir / "acceptance_full"), batch_minutes=TEST_BATCH_MINUTES, log=None)
    full.run()
    v = _versions(full)

    # -- Resume a run ---------------------------------------------------------
    case = "Resume a run"
    lake_r = _fresh(work_dir / "acceptance_resume")
    first = EnergyPulsePipeline(spark, dataset_dir, lake_r, batch_minutes=TEST_BATCH_MINUTES, log=None)
    first.run(max_batches=exp["resume_stop_after"])
    stopped_after = first.checkpoint.completed()
    second = EnergyPulsePipeline(spark, dataset_dir, lake_r, batch_minutes=TEST_BATCH_MINUTES, log=None)  # like a restarted process
    resumed = [r["batch_id"] for r in second.run()]
    checks.append(
        Check(case, "second run starts after the checkpoint", f"skips {exp['resume_stop_after']} completed batches",
              f"checkpoint {stopped_after}; resumed with {resumed}", resumed[0] not in stopped_after and len(stopped_after) == exp["resume_stop_after"])
    )
    for table, drop in [
        ("current", ()),
        ("history", ()),
        ("quarantine", ()),
        ("conflicts", ()),
        ("gold", ()),
        ("features", ()),
        ("bronze", ("ingested_at_wall",)),
    ]:
        same = _rows(full.table(table), drop) == _rows(second.table(table), drop)
        checks.append(Check(case, f"{table} equals the uninterrupted run", "identical rows", "identical" if same else "DIFFERENT", same))

    # -- Correct a reading ----------------------------------------------------
    case = "Correct a reading"
    c = exp["correction"]
    vb, va = v[batches["B"]], v[batches["C"]]
    before, after = _kwh(full, c["meter_id"], c["interval_start"], vb["current"]), _kwh(full, c["meter_id"], c["interval_start"], va["current"])
    checks.append(Check(case, f"key {c['meter_id']} @ {c['interval_start']} (Delta v{vb['current']} -> v{va['current']})",
                        f"{c['before_kwh']} -> {c['after_kwh']}", f"{before} -> {after}", (before, after) == (c["before_kwh"], c["after_kwh"])))
    gb, ga = _gold_row(full, c["building_id"], c["local_date"], vb["gold"]), _gold_row(full, c["building_id"], c["local_date"], va["gold"])
    delta = round(ga["total_kwh"] - gb["total_kwh"], 6)
    checks.append(Check(case, f"{c['building_id']} {c['local_date']} total_kwh changes by the correction",
                        f"+{c['after_kwh'] - c['before_kwh']}", f"{gb['total_kwh']} -> {ga['total_kwh']} ({delta:+})", delta == c["after_kwh"] - c["before_kwh"]))
    ub, ua = _gold_row(full, c["unaffected_building_id"], c["local_date"], vb["gold"]), _gold_row(full, c["unaffected_building_id"], c["local_date"], va["gold"])
    checks.append(Check(case, f"{c['unaffected_building_id']} {c['local_date']} row unchanged", "identical row",
                        "identical" if ub.asDict() == ua.asDict() else "DIFFERENT", ub.asDict() == ua.asDict()))
    final = _kwh(full, c["meter_id"], c["interval_start"])
    checks.append(Check(case, "old revision 1 re-sent later (batch D) does not bring back 12", str(c["after_kwh"]), str(final), final == c["after_kwh"]))
    s = exp["stale_revision"]
    got = _kwh(full, s["meter_id"], s["interval_start"])
    checks.append(Check(case, f"revision 1 arriving after revision 2 ({s['meter_id']} @ {s['interval_start']})", str(s["kwh"]), str(got), got == s["kwh"]))
    cf = exp["conflict"]
    got = _kwh(full, cf["meter_id"], cf["interval_start"])
    logged = full.table("conflicts").where(F.col("conflicting_kwh") == cf["rejected_kwh"]).count()
    checks.append(Check(case, "same key + revision, different value -> conflict logged, accepted kept",
                        f"kept {cf['kept_kwh']}, 1 conflict row", f"kept {got}, {logged} conflict row(s)", got == cf["kept_kwh"] and logged == 1))

    # -- Late arrival ---------------------------------------------------------
    case = "Late arrival"
    late = exp["late"]
    vd, ve = v[batches["D"]], v[batches["E"]]
    d_before, d_after = _gold_row(full, late["building_id"], late["belongs_to"], vd["gold"]), _gold_row(full, late["building_id"], late["belongs_to"], ve["gold"])
    checks.append(Check(case, f"coverage of {late['belongs_to']} improves when the late reading is accepted",
                        "+1 accepted interval", f"{d_before['accepted_intervals']} -> {d_after['accepted_intervals']} ({d_before['coverage_pct']}% -> {d_after['coverage_pct']}%)",
                        d_after["accepted_intervals"] == d_before["accepted_intervals"] + 1 and d_after["coverage_pct"] > d_before["coverage_pct"]))
    arrival = _gold_row(full, late["building_id"], late["arrives_on"], ve["gold"])
    on_arrival_day = full.table("current", ve["current"]).where(
        (F.col("meter_id") == late["meter_id"]) & (F.col("local_date") == F.lit(late["arrives_on"]).cast("date"))
    ).agg(F.sum("kwh").alias("s")).first()["s"]
    checks.append(Check(case, f"not counted on its arrival day {late['arrives_on']}", f"{late['arrives_on']} total excludes the 9.0 kWh",
                        f"{late['arrives_on']} total = {arrival['total_kwh']} (= {on_arrival_day} from that day's own intervals)",
                        arrival["total_kwh"] == on_arrival_day and arrival["total_kwh"] == 7.5))
    rep_e = full.table("reports").where((F.col("batch_id") == late["batch_id"]) & (F.col("run_type") == "normal")).first()
    checks.append(Check(case, "batch report flags it", "late_readings_other_day = 1", f"late_readings_other_day = {rep_e['late_readings_other_day']}", rep_e["late_readings_other_day"] == 1))

    # -- Invalid record -------------------------------------------------------
    case = "Invalid record"
    q = full.table("quarantine")
    reasons = {r["rejection_reason"]: r["count"] for r in q.groupBy("rejection_reason").count().collect()}
    checks.append(Check(case, "quarantined with a specific reason", json.dumps(exp["quarantine_reasons"], sort_keys=True),
                        json.dumps(reasons, sort_keys=True), reasons == exp["quarantine_reasons"]))
    leaked = [k for k in exp["never_counted_keys"] if _kwh(full, k[0], k[1]) is not None]
    checks.append(Check(case, "rejected keys are not in Silver", "none", str(leaked or "none"), not leaked))
    inv = exp["invalid_correction"]
    got = _kwh(full, inv["meter_id"], inv["interval_start"])
    checks.append(Check(case, "a negative revision 2 does not overwrite the valid revision 1", str(inv["kwh"]), str(got), got == inv["kwh"]))
    gold_rows = full.table("gold").collect()
    cur = full.table("current").groupBy("building_id", "local_date").agg(F.sum("kwh").alias("s"), F.count("*").alias("n")).collect()
    cur_map = {(r["building_id"], r["local_date"]): (round(r["s"], 6), r["n"]) for r in cur}
    ok = all(
        (round(g["total_kwh"], 6) if g["total_kwh"] is not None else None, g["accepted_intervals"])
        == cur_map.get((g["building_id"], g["local_date"]), (None, 0))
        for g in gold_rows
    )
    checks.append(Check(case, "counted in neither total nor coverage", "every Gold total/accepted count = valid Silver readings only",
                        "match for all building-days" if ok else "MISMATCH", ok))

    # -- No future leakage ----------------------------------------------------
    case = "No future leakage"
    lk = exp["leakage"]
    t = parse_utc(lk["prediction_at"])
    stored = full.stored_features(lk["meter_id"], t)
    recomputed = full.recompute_features(lk["meter_id"], t)
    checks.append(Check(case, f"stored row {lk['meter_id']} @ {lk['prediction_at']}", json.dumps(lk["expected"]),
                        json.dumps({k: stored[k] for k in lk["expected"]}), all(stored[k] == val for k, val in lk["expected"].items())))
    same = _same_features(stored, recomputed)
    checks.append(Check(case, "recomputed after the correction and the late reading, same prediction time", "identical row",
                        "identical" if same else f"DIFFERENT: {recomputed}", same))
    key = ["meter_id", "prediction_at"]
    stored_all = full.table("features")
    again = compute_features(full.table("history"), full.registry, full.schedule, stored_all.select(*key), "recompute")
    a = {tuple(r[k] for k in key): {c: r[c] for c in FEATURE_VALUE_COLUMNS} for r in stored_all.collect()}
    b = {tuple(r[k] for k in key): {c: r[c] for c in FEATURE_VALUE_COLUMNS} for r in again.collect()}
    mismatched = sum(1 for k in a if not _same_features(a[k], b.get(k, {})))
    checks.append(Check(case, "every stored feature row recomputed from the final history", f"{len(a)} identical",
                        f"{len(a) - mismatched} identical, {mismatched} different", mismatched == 0 and len(a) > 0))
    naive = full.table("current").where(
        (F.col("meter_id") == lk["meter_id"]) & (F.col("interval_end") <= F.lit(t).cast("timestamp"))
        & (F.col("interval_start") >= F.lit(t).cast("timestamp") - F.expr("INTERVAL 60 MINUTES"))
    ).agg(F.avg("kwh").alias("avg"), F.count("*").alias("n")).first()
    details["leakage_naive_vs_point_in_time"] = {
        "point_in_time": {k: stored[k] for k in lk["expected"]},
        "naive_from_final_table": {"avg_kwh_last_4_intervals": naive["avg"], "readings_in_last_4_intervals": naive["n"]},
    }

    # -- Replay the same batch (last, after the comparisons above) -------------
    case = "Replay the same batch"
    before = _snapshot(full)
    rep = full.replay(exp["replay_batch"])
    after = _snapshot(full)
    for k in before:
        checks.append(Check(case, f"{k} after replaying {exp['replay_batch']}", str(before[k]), str(after[k]), before[k] == after[k]))
    checks.append(Check(case, "replay report", "0 new, 0 corrected",
                        f"{rep['new_readings']} new, {rep['corrected_readings']} corrected, {rep['already_processed']} already processed",
                        rep["new_readings"] == 0 and rep["corrected_readings"] == 0))
    details["replay_report"] = {k: (str(val) if not isinstance(val, (int, float, str, type(None))) else val) for k, val in rep.items()}
    details["snapshot_before_replay"], details["snapshot_after_replay"] = before, after
    return checks, details


def to_markdown(checks: list[Check], header: str = "") -> str:
    lines = [header, ""] if header else []
    passed = sum(c.passed for c in checks)
    lines += [f"**{passed} of {len(checks)} checks passed.**", "", "| Case | Check | Expected | Observed | Result |", "|---|---|---|---|---|"]
    for c in checks:
        esc = lambda s: str(s).replace("|", "\\|")
        lines.append(f"| {c.case} | {esc(c.check)} | {esc(c.expected)} | {esc(c.observed)} | {'PASS' if c.passed else 'FAIL'} |")
    return "\n".join(lines) + "\n"


def to_json(checks: list[Check]) -> list[dict]:
    return [asdict(c) for c in checks]
