"""The guide's reference example, end to end through Bronze -> Silver -> Delta time travel."""
from energy_pulse.acceptance import run_reference_example


def test_reference_example(spark, test_set_dir, tmp_path):
    checks = run_reference_example(spark, test_set_dir / "reference_example", tmp_path)
    failed = [c for c in checks if not c.passed]
    assert not failed, "\n".join(f"{c.check}: expected {c.expected}, observed {c.observed}" for c in failed)
