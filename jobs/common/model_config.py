"""Pure helpers for persisted ML threshold artifacts."""


def parse_saved_threshold(value, fallback=0.5):
    if value is None:
        return float(fallback)
    try:
        threshold = float(str(value).strip())
        if 0.0 <= threshold <= 1.0:
            return threshold
    except (TypeError, ValueError):
        pass
    return float(fallback)
