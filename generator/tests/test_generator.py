import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]


def test_generate_sample_schema_and_failures(tmp_path):
    out = tmp_path / "raw"
    summary = tmp_path / "summary.json"
    cmd = [
        sys.executable, str(ROOT / "generator" / "generate.py"),
        "--machines", "2", "--days", "1", "--interval", "60",
        "--output", str(out), "--summary", str(summary),
        "--ensure-failures", "--seed", "3", "--no-shuffle",
        "--duplicate-rate", "0.02", "--missing-rate", "0.01",
    ]
    subprocess.run(cmd, check=True)
    files = sorted(out.glob("raw_*.csv"))
    assert len(files) == 1
    df = pd.read_csv(files[0])
    assert list(df.columns) == ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]
    assert set(df["machine_id"]) == {"M001", "M002"}
    assert 1 in set(df["panne"])
    meta = json.loads(summary.read_text())
    assert meta["rows_total"] == len(df)
    assert meta["failure_events"] >= 1
    assert meta["expected_base_rows"] == 2 * 1440
    assert meta["duplicates_injected"] > 0
    assert meta["missing_cells_injected"] > 0


def test_generate_reproducible(tmp_path):
    summaries = []
    frames = []
    for i in range(2):
        out = tmp_path / f"run{i}"
        summary = tmp_path / f"s{i}.json"
        subprocess.run([
            sys.executable, str(ROOT / "generator" / "generate.py"),
            "--machines", "1", "--days", "1", "--interval", "120",
            "--output", str(out), "--summary", str(summary),
            "--ensure-failures", "--seed", "11", "--no-shuffle",
        ], check=True)
        summaries.append(json.loads(summary.read_text()))
        frames.append(pd.read_csv(out / "raw_01.csv"))
    assert summaries[0]["rows_total"] == summaries[1]["rows_total"]
    pd.testing.assert_frame_equal(frames[0], frames[1])
