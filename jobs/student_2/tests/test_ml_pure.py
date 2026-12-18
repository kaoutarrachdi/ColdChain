from datetime import datetime, timedelta, timezone
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parents[1] / "streaming"))
from incident_core import sampling_seconds


def test_sampling_gap_uses_real_gap_and_caps_holes():
    t0=datetime(2026,11,1,tzinfo=timezone.utc)
    assert sampling_seconds(t0,t0+timedelta(seconds=30),30)==30
    assert sampling_seconds(t0,t0+timedelta(seconds=45),30)==45
    assert sampling_seconds(t0,t0+timedelta(days=2),30)==30


def test_chronological_split_dates_are_contiguous_and_ordered():
    dates=[f"2026-11-{d:02d}" for d in range(1,29)]
    n_train=int(len(dates)*.60); n_val=int(len(dates)*.20)
    train=dates[:n_train]; val=dates[n_train:n_train+n_val]; test=dates[n_train+n_val:]
    assert train==dates[:16] and val==dates[16:21] and test==dates[21:]
    rows=[(d,1 if i%4==0 else 0) for i,d in enumerate(dates) for _ in range(4)]
    for name,split in (("train",train),("validation",val),("test",test)):
        labels=[label for date,label in rows if date in split]
        assert labels.count(0)>=2 and labels.count(1)>=2


def test_saved_threshold_string_is_parsed():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "common"))
    from model_config import parse_saved_threshold
    assert parse_saved_threshold("0.08",0.5)==0.08
    assert parse_saved_threshold("bad",0.5)==0.5
    assert parse_saved_threshold("1.5",0.5)==0.5
