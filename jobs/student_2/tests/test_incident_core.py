"""Tests unitaires exécutables sans pytest ni Spark."""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "streaming"))
from incident_core import stable_incident_id, seconds_between, episode_transition


def test_stable_incident_id_is_deterministic():
    ts = datetime(2026, 11, 1, tzinfo=timezone.utc)
    assert stable_incident_id("V003", "arret_grp", ts) == stable_incident_id("V003", "arret_grp", ts)
    assert len(stable_incident_id("V003", "arret_grp", ts)) == 24


def test_stable_incident_id_changes():
    ts = datetime(2026, 11, 1, tzinfo=timezone.utc)
    assert stable_incident_id("V003", "arret_grp", ts) != stable_incident_id("V004", "arret_grp", ts)
    assert stable_incident_id("V003", "arret_grp", ts) != stable_incident_id("V003", "porte_ouverte", ts)


def test_seconds_between():
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    assert seconds_between(start, start + timedelta(seconds=90)) == 90
    assert seconds_between(start + timedelta(seconds=90), start) == 0


def test_duplicate_msg_id_kept_once():
    from incident_core import deduplicate_messages

    messages = [{"msg_id": "A", "temperature": 1}, {"msg_id": "A", "temperature": 2}, {"msg_id": "B", "temperature": 3}]
    result = deduplicate_messages(messages)
    assert len(result) == 2 and result[0]["temperature"] == 1


def test_incident_close_and_reopen():
    from incident_core import close_or_reopen

    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    state = {"start": start}
    closed = close_or_reopen(state, False, start + timedelta(minutes=11), 600)
    assert closed["status"] == "FERME"
    reopened = close_or_reopen(None, True, start + timedelta(minutes=20), 600)
    assert reopened["status"] == "OUVERT" and reopened["reopened"]


def test_short_door_episode_resets_start():
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    status, new_start = episode_transition(start, False, start + timedelta(minutes=9), 600)
    assert status is None
    assert new_start is None


def test_short_grp_episode_resets_start():
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    status, new_start = episode_transition(start, False, start + timedelta(minutes=9), 600)
    assert status is None
    assert new_start is None


if __name__ == "__main__":
    test_stable_incident_id_is_deterministic()
    test_stable_incident_id_changes()
    test_seconds_between()
    test_duplicate_msg_id_kept_once()
    test_incident_close_and_reopen()
    test_short_door_episode_resets_start()
    test_short_grp_episode_resets_start()
    print("7 tests unitaires incidents: PASS")
