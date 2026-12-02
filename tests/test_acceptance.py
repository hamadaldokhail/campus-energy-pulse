"""The six acceptance cases of section 05, on the hand-written acceptance test set."""
import pytest

from energy_pulse.acceptance import run_acceptance

CASES = ["Replay the same batch", "Resume a run", "Correct a reading", "Late arrival", "Invalid record", "No future leakage"]


@pytest.fixture(scope="module")
def results(spark, test_set_dir, tmp_path_factory):
    checks, _details = run_acceptance(spark, test_set_dir / "acceptance", tmp_path_factory.mktemp("acceptance"))
    return checks


@pytest.mark.parametrize("case", CASES)
def test_acceptance_case(results, case):
    checks = [c for c in results if c.case == case]
    assert checks, f"no checks ran for {case}"
    failed = [c for c in checks if not c.passed]
    assert not failed, "\n".join(f"{c.check}: expected {c.expected}, observed {c.observed}" for c in failed)
