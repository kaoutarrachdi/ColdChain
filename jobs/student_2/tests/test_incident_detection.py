"""Tests unitaires simples sans Spark pour les règles sans données fictives."""

import os
os.environ.setdefault("DEMO", "1")
import pytest
try:
    import pyspark
except ImportError:
    pytest.skip("PySpark not available outside the Spark container", allow_module_level=True)

import importlib.util
from pathlib import Path
MODULE_PATH = Path(__file__).parents[1] / "streaming" / "incident_detection.py"
spec = importlib.util.spec_from_file_location("incident_detection", MODULE_PATH)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_stable_incident_id_is_deterministic():
    from datetime import datetime, timezone
    ts = datetime(2026, 11, 1, tzinfo=timezone.utc)
    a = module.stable_incident_id("V003", "arret_grp", ts)
    b = module.stable_incident_id("V003", "arret_grp", ts)
    assert a == b
    assert len(a) == 24


def test_stable_incident_id_changes_for_vehicle_and_type():
    from datetime import datetime, timezone
    ts = datetime(2026, 11, 1, tzinfo=timezone.utc)
    assert module.stable_incident_id("V003", "arret_grp", ts) != module.stable_incident_id("V004", "arret_grp", ts)
    assert module.stable_incident_id("V003", "arret_grp", ts) != module.stable_incident_id("V003", "porte_ouverte", ts)


def test_seconds_between_is_non_negative():
    from datetime import datetime, timedelta, timezone
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    assert module._seconds_between(start, start + timedelta(seconds=90)) == 90
    assert module._seconds_between(start + timedelta(seconds=90), start) == 0
