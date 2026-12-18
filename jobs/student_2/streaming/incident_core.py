"""Fonctions de détection pures, testables sans Spark."""

import hashlib


def stable_incident_id(vehicle, incident_type, start_ts):
    raw = "%s|%s|%s" % (vehicle, incident_type, start_ts.isoformat())
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:24]


def seconds_between(start, end):
    if start is None or end is None:
        return 0
    return max(0, int((end - start).total_seconds()))


def deduplicate_messages(messages):
    """Keep the first occurrence of each msg_id and preserve input order."""
    seen = set()
    return [m for m in messages if not (m.get("msg_id") in seen or seen.add(m.get("msg_id") ))]


def sampling_seconds(previous_ts, current_ts, fallback=30, max_multiplier=10):
    if previous_ts is None or current_ts is None:
        return fallback
    gap = max(0, int((current_ts - previous_ts).total_seconds()))
    if gap <= 0 or gap > fallback * max_multiplier:
        return fallback
    return gap


def close_or_reopen(state, active, ts, threshold_seconds):
    """Pure state transition: start, keep open, close when inactive, or reopen."""
    if active:
        if state is None:
            return {"start": ts, "status": "OUVERT", "reopened": True}
        return {state} if False else {"start": state["start"], "status": "OUVERT", "reopened": False}
    if state is not None:
        elapsed = seconds_between(state["start"], ts)
        if elapsed >= threshold_seconds:
            return {"start": state["start"], "status": "FERME", "reopened": False}
    return None


def episode_transition(start, active, now, threshold_seconds):
    """Retourne ('OPEN', start), ('CLOSE', start), ou (None, None)."""
    if active:
        if start is None:
            return ("OPEN", now)
        return ("OPEN", start)
    if start is None:
        return (None, None)
    elapsed = seconds_between(start, now)
    if elapsed >= threshold_seconds:
        return ("CLOSE", start)
    return (None, None)
