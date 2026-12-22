import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "streaming"))
sys.path.insert(0, str(ROOT / "backend"))

import hbase_writer as hw  # noqa: E402


def test_reverse_timestamp_orders_newest_first():
    old = hw.reverse_ts_ms(1_700_000_000_000)
    new = hw.reverse_ts_ms(1_700_000_060_000)
    assert len(old) == 13 and len(new) == 13
    assert new < old
    assert hw.hbase_row_key("M001", 1_700_000_000_000) == f"M001#{old}"


def test_build_alert_record_detects_thresholds_and_severity():
    row = {
        "machine_id": "M001",
        "window_start": "2026-12-22 10:00:00",
        "window_end": "2026-12-22 10:05:00",
        "avg_temperature": 91.2,
        "max_temperature": 98.0,
        "avg_vibration": 8.1,
        "max_vibration": 9.2,
        "avg_pression": 2.7,
        "min_pression": 2.2,
        "max_panne": 0,
        "count": 30,
    }
    record = hw.build_alert_record(row)
    assert record["machine_id"] == "M001"
    assert record["severity"] == "avertissement"
    assert "Température moyenne 91.2" in record["message"]
    assert "Vibration 9.20" in record["message"]
    assert "Pression moyenne 2.70" in record["message"]
    assert record["window_start"] == "2026-12-22 10:00:00"
    assert record["window_end"] == "2026-12-22 10:05:00"
    assert record["key"].startswith("M001#")

    severe = dict(row, max_panne=1)
    assert hw.build_alert_record(severe)["severity"] == "critique"
    high_temp_only = dict(row, avg_temperature=96.0, avg_vibration=2.0, max_vibration=2.4, avg_pression=4.9)
    assert hw.build_alert_record(high_temp_only)["severity"] == "critique"


def test_artifact_writers_accumulate_and_summarize(tmp_path):
    out = str(tmp_path)
    hw.upsert_alerts(
        out,
        [
            {
                "key": "M001#0000000000001",
                "machine_id": "M001",
                "severity": "critique",
                "window_start": "2026-12-22 10:00:00",
                "window_end": "2026-12-22 10:05:00",
                "message": "Température moyenne 95.0 °C > 85 °C",
                "avg_temperature": 95.0,
                "max_temperature": 101.0,
                "avg_vibration": 8.0,
                "max_vibration": 9.0,
                "avg_pression": 2.6,
                "min_pression": 2.1,
                "max_panne": 1,
                "count": 30,
            }
        ],
    )
    # same key updated, new key added
    hw.upsert_alerts(
        out,
        [
            {
                "key": "M001#0000000000001",
                "machine_id": "M001",
                "severity": "critique",
                "window_start": "2026-12-22 10:00:00",
                "window_end": "2026-12-22 10:05:00",
                "message": "Température moyenne 96.0 °C > 85 °C",
                "avg_temperature": 96.0,
                "max_temperature": 103.0,
                "avg_vibration": 8.5,
                "max_vibration": 9.4,
                "avg_pression": 2.4,
                "min_pression": 2.0,
                "max_panne": 1,
                "count": 30,
            },
            {
                "key": "M002#0000000000002",
                "machine_id": "M002",
                "severity": "avertissement",
                "window_start": "2026-12-22 10:01:00",
                "window_end": "2026-12-22 10:06:00",
                "message": "Pression moyenne 3.0 bar < 3,2 bar",
                "avg_temperature": 62.0,
                "max_temperature": 65.0,
                "avg_vibration": 2.1,
                "max_vibration": 2.4,
                "avg_pression": 3.0,
                "min_pression": 2.8,
                "max_panne": 0,
                "count": 28,
            },
        ],
    )
    alerts = json.loads((tmp_path / "alerts.json").read_text())
    assert len(alerts) == 2
    assert alerts[0]["window_end"] >= alerts[1]["window_end"]

    # older state must not override a newer one
    hw.update_live_state(out, [{"machine_id": "M001", "event_time": "2026-12-22 10:05:00", "temperature": 90.0, "vibration": 8.0, "pression": 2.6, "panne": 1}])
    hw.update_live_state(out, [{"machine_id": "M001", "event_time": "2026-12-22 09:55:00", "temperature": 55.0, "vibration": 1.0, "pression": 6.0, "panne": 0}])
    states = json.loads((tmp_path / "live_state.json").read_text())
    assert states["M001"]["temperature"] == 90.0
    assert states["M001"]["panne"] == 1

    hw.upsert_predictions(
        out,
        [
            {"machine_id": "M001", "window_start": "2026-12-22 09:35:00", "window_end": "2026-12-22 10:05:00", "probability": 0.83, "prediction": 1, "risk_level": "élevé", "count": 180},
            {"machine_id": "M002", "window_start": "2026-12-22 09:36:00", "window_end": "2026-12-22 10:06:00", "probability": 0.21, "prediction": 0, "risk_level": "faible", "count": 180},
        ],
    )
    summary = hw.refresh_summary(out)
    assert summary["total_alerts"] == 2
    assert summary["critical_alerts"] == 1
    assert summary["live_machines"] == 1
    assert summary["machines_in_failure"] == 1
    assert summary["predictions"] == 2
    assert summary["high_risk_predictions"] == 1
    # files should be world-readable for the API container
    assert oct(os.stat(tmp_path / "alerts.json").st_mode & 0o777) == "0o644"


def test_realtime_api_endpoints(tmp_path, monkeypatch):
    hw.upsert_alerts(
        str(tmp_path),
        [
            {"key": "M001#1", "machine_id": "M001", "severity": "critique", "window_start": "2026-12-22 10:00:00", "window_end": "2026-12-22 10:05:00", "message": "Température moyenne 95.0 °C > 85 °C", "avg_temperature": 95.0, "max_temperature": 100.0, "avg_vibration": 8.1, "max_vibration": 9.0, "avg_pression": 2.5, "min_pression": 2.2, "max_panne": 1, "count": 30},
            {"key": "M002#2", "machine_id": "M002", "severity": "avertissement", "window_start": "2026-12-22 10:01:00", "window_end": "2026-12-22 10:06:00", "message": "Vibration 7.5 mm/s > 7 mm/s", "avg_temperature": 63.0, "max_temperature": 66.0, "avg_vibration": 7.5, "max_vibration": 8.0, "avg_pression": 4.8, "min_pression": 4.5, "max_panne": 0, "count": 26},
        ],
    )
    hw.update_live_state(
        str(tmp_path),
        [
            {"machine_id": "M001", "event_time": "2026-12-22 10:05:00", "temperature": 96.0, "vibration": 8.4, "pression": 2.6, "panne": 1},
            {"machine_id": "M002", "event_time": "2026-12-22 10:06:00", "temperature": 64.0, "vibration": 7.6, "pression": 4.8, "panne": 0},
            {"machine_id": "M003", "event_time": "2026-12-22 10:06:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        ],
    )
    hw.upsert_predictions(
        str(tmp_path),
        [
            {"machine_id": "M001", "window_start": "2026-12-22 09:35:00", "window_end": "2026-12-22 10:05:00", "probability": 0.91, "prediction": 1, "risk_level": "élevé", "count": 180},
            {"machine_id": "M003", "window_start": "2026-12-22 09:36:00", "window_end": "2026-12-22 10:06:00", "probability": 0.42, "prediction": 0, "risk_level": "moyen", "count": 180},
        ],
    )

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/alerts")
    assert res.status_code == 200
    payload = res.json()
    assert payload["total"] == 2
    assert payload["summary"]["critical_alerts"] == 1
    assert payload["alerts"][0]["window_end"] == "2026-12-22 10:06:00"

    res = client.get("/api/alerts?severity=critique&machine_id=M001")
    assert res.status_code == 200
    assert res.json()["total"] == 1

    res = client.get("/api/alerts?search=vibration")
    assert res.status_code == 200
    assert res.json()["total"] == 1

    res = client.get("/api/state")
    assert res.status_code == 200
    states = {s["machine_id"]: s for s in res.json()["machines"]}
    assert states["M001"]["status"] == "panne"
    assert states["M002"]["status"] == "alerte"
    assert states["M003"]["status"] == "surveillance"

    res = client.get("/api/stream/predictions")
    assert res.status_code == 200
    assert res.json()["total"] == 2
    assert res.json()["predictions"][0]["machine_id"] == "M001"

    res = client.get("/api/realtime")
    assert res.status_code == 200
    rt = res.json()
    assert rt["summary"]["total_alerts"] == 2
    assert rt["summary"]["predictions"] == 2
    assert rt["summary"]["high_risk_predictions"] == 1
    assert len(rt["states"]) == 3
    assert rt["thresholds"]["temperature_avg_c"] == 85.0


def test_realtime_api_empty_artifacts(tmp_path, monkeypatch):
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/realtime")
    assert res.status_code == 200
    body = res.json()
    assert body["alerts"] == []
    assert body["states"] == []
    assert body["summary"]["total_alerts"] == 0
