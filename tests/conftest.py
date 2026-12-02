from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def spark():
    from energy_pulse.spark import get_spark

    session = get_spark("campus-energy-pulse-tests")
    yield session


@pytest.fixture(scope="session")
def test_set_dir() -> Path:
    return ROOT / "data" / "test_set"
