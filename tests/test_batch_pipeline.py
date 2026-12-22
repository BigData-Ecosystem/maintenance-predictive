import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mapreduce.local_pipeline import clean, run_hadoop_streaming_local


def test_clean_removes_duplicates_missing_and_invalid():
    df = pd.DataFrame([
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:01:00", "temperature": None, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:02:00", "temperature": 500.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M002", "event_time": "2026-12-22 00:00:00", "temperature": 110.0, "vibration": 9.5, "pression": 2.0, "panne": 1},
    ])
    cleaned, summary = clean(df)
    assert summary["raw_rows"] == 5
    assert summary["valid_rows"] == 3
    assert summary["clean_rows"] == 2
    assert summary["duplicates_removed"] == 1
    assert summary["invalid_rows_removed"] == 2
    assert len(cleaned) == 2


def test_mapper_reducer_daily_stats():
    df = pd.DataFrame([
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:00", "temperature": 58.0, "vibration": 1.8, "pression": 5.2, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:10", "temperature": 62.0, "vibration": 2.2, "pression": 4.8, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:20", "temperature": 92.0, "vibration": 8.0, "pression": 2.5, "panne": 1},
    ])
    stats = run_hadoop_streaming_local(df)
    assert len(stats) == 1
    row = stats.iloc[0]
    assert row["machine_id"] == "M001"
    assert row["date"] == "2026-12-22"
    assert row["rows"] == 3
    assert row["temp_min"] == 58.0
    assert row["temp_max"] == 92.0
    assert row["panne_count"] == 1
    assert abs(row["panne_rate"] - 1 / 3) < 1e-4
