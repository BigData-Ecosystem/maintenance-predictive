"""Tests de l'import CSV web (slice V1 Data Platform & Quality — Insaf).

Couvre : validation du schéma et des lignes, découpage par jour dans data/raw,
résumé compatible avec l'audit qualité, dataset_info, endpoints /api/pipeline/uploads
et mode pipeline « upload » (sans régénération de données).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "backend", ROOT / "generator"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from app import uploads  # noqa: E402
from generator import quality_audit as qa  # noqa: E402


HEADER = "machine_id,event_time,temperature,vibration,pression,panne\n"


def _csv_text() -> str:
    rows = []
    for day in ("2026-01-01", "2026-01-02"):
        for machine in ("M001", "M002"):
            for minute in (0, 5, 10):
                panne = 1 if (day == "2026-01-02" and machine == "M001" and minute == 10) else 0
                rows.append(
                    f"{machine},{day} 00:{minute:02d}:00,65.0,2.5,5.0,{panne}\n"
                )
    return HEADER + "".join(rows)


def _dirs(tmp_path):
    raw = tmp_path / "raw"
    artifacts = tmp_path / "artifacts"
    uploads_dir = tmp_path / "uploads"
    return raw, artifacts, uploads_dir


def test_upload_csv_splits_by_day_and_passes_quality_audit(tmp_path):
    raw, artifacts, uploads_dir = _dirs(tmp_path)
    raw.mkdir()
    (raw / "raw_old.csv").write_text("old", encoding="utf-8")

    session = uploads.init_upload(uploads_dir)
    uploads.save_upload_bytes(
        session["upload_id"], "mon_export.csv", _csv_text().encode("utf-8"), uploads_dir
    )
    result = uploads.finalize_upload(session["upload_id"], uploads_dir, raw, artifacts)

    assert result["ok"] is True
    assert result["source"] == "upload"
    assert result["summary"]["mode"] == "upload"
    assert result["summary"]["rows_total"] == 12
    assert result["summary"]["machines"] == 2
    assert result["summary"]["days"] == 2
    assert result["summary"]["positive_panne_rows"] == 1
    assert result["summary"]["interval_seconds"] == 300
    assert "mon_export.csv" in result["summary"]["uploaded_files"]

    # data/raw ne contient plus que les jours importés (anciens fichiers remplacés).
    raw_names = sorted(p.name for p in raw.glob("raw_*.csv"))
    assert raw_names == ["raw_2026-01-01.csv", "raw_2026-01-02.csv"]
    assert not (raw / "raw_old.csv").exists()
    for path in raw.glob("raw_*.csv"):
        lines = path.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "machine_id,event_time,temperature,vibration,pression,panne"
        assert len(lines) == 7  # en-tête + 2 machines × 3 pas

    summary = json.loads((artifacts / "generator_summary.json").read_text(encoding="utf-8"))
    assert summary["source_dataset"] == "upload"

    # Le résumé produit par l'import passe l'audit qualité (mêmes contrôles que le générateur).
    audit = qa.audit_generator(
        summary=summary, raw_dir=raw, engine="local", run_raw=True
    )
    assert audit["valid"] is True, audit["issues"]
    assert audit["raw"]["rows"] == 12

    info = uploads.dataset_info(raw, artifacts)
    assert info["source"] == "upload"
    assert info["has_raw"] is True
    assert info["file_count"] == 2
    assert info["summary"]["uploaded_files"] == ["mon_export.csv"]


def test_upload_accepts_semicolon_and_utf8_bom(tmp_path):
    raw, artifacts, uploads_dir = _dirs(tmp_path)
    text = (
        "machine_id;event_time;temperature;vibration;pression;panne\n"
        "M010;2026-02-01 08:00:00;70,5;2,1;5,2;0\n"
        "M010;2026-02-01 08:01:00;71,0;2,2;5,1;1\n"
    )
    session = uploads.init_upload(uploads_dir)
    uploads.save_upload_bytes(
        session["upload_id"], "point_virgule.csv", b"\xef\xbb\xbf" + text.encode("utf-8"), uploads_dir
    )
    result = uploads.finalize_upload(session["upload_id"], uploads_dir, raw, artifacts)
    assert result["summary"]["rows_total"] == 2
    assert result["summary"]["positive_panne_rows"] == 1
    files = sorted(p.name for p in raw.glob("raw_*.csv"))
    assert files == ["raw_2026-02-01.csv"]
    content = (raw / "raw_2026-02-01.csv").read_text(encoding="utf-8")
    assert "70.5" in content and "2.1" in content


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ("a,b,c\n1,2,3\n", "colonnes manquantes"),
        (HEADER + "M001,2026-01-01 00:00:00,65,2,5,2\n", "panne invalide"),
        (HEADER + "X01,2026-01-01 00:00:00,65,2,5,0\n", "machine_id invalide"),
        (HEADER + "M001,2026-01-01 00:00:00,abc,2,5,0\n", "temperature non numérique"),
        (HEADER + "M001,2026-01-01 00:00:00,65,2,5\n", "colonne(s) au lieu"),
        (HEADER, "Aucune ligne de données valide"),
    ],
)
def test_upload_rejects_invalid_csv(tmp_path, payload, message):
    raw, artifacts, uploads_dir = _dirs(tmp_path)
    session = uploads.init_upload(uploads_dir)
    uploads.save_upload_bytes(session["upload_id"], "bad.csv", payload.encode("utf-8"), uploads_dir)
    with pytest.raises(uploads.UploadError) as excinfo:
        uploads.finalize_upload(session["upload_id"], uploads_dir, raw, artifacts)
    assert message in str(excinfo.value)
    assert not raw.exists()


def test_upload_rejects_non_csv_and_missing_session(tmp_path):
    _, _, uploads_dir = _dirs(tmp_path)
    session = uploads.init_upload(uploads_dir)
    with pytest.raises(uploads.UploadError, match="\\.csv"):
        uploads.save_upload_bytes(session["upload_id"], "data.txt", b"x", uploads_dir)
    with pytest.raises(uploads.UploadError, match="introuvable"):
        uploads.finalize_upload("0123456789abcdef", uploads_dir, tmp_path / "raw", tmp_path / "a")
    with pytest.raises(uploads.UploadError, match="Aucun fichier"):
        uploads.finalize_upload(session["upload_id"], uploads_dir, tmp_path / "raw", tmp_path / "a")


def test_dataset_info_source_detection(tmp_path):
    raw, artifacts, _ = _dirs(tmp_path)
    info = uploads.dataset_info(raw, artifacts)
    assert info["source"] == "none"
    assert info["has_raw"] is False

    raw.mkdir()
    artifacts.mkdir()
    (raw / "raw_01.csv").write_text(HEADER, encoding="utf-8")
    (artifacts / "generator_summary.json").write_text(
        json.dumps({"mode": "sample", "rows_total": 0, "machines": 0, "days": 1}),
        encoding="utf-8",
    )
    info = uploads.dataset_info(raw, artifacts)
    assert info["source"] == "sample"
    assert info["has_raw"] is True
    assert info["file_count"] == 1


def test_pipeline_steps_upload_mode():
    from app import tasks as registry

    steps = registry.pipeline_steps("upload")
    assert steps[0] == "quality_audit"
    assert "generate_sample" not in steps
    assert "generate_full" not in steps
    assert "ingest_hdfs" in steps and "ml_train" in steps and "streaming_job" in steps
    assert len(steps) == len(registry.FULL_PIPELINE) - 1
    assert registry.pipeline_steps("sample")[0] == "generate_sample"


def test_upload_api_roundtrip(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from app import uploads as uploads_module
    from app.main import app

    raw, artifacts, uploads_dir = _dirs(tmp_path)
    monkeypatch.setattr(uploads_module, "RAW_DIR", raw)
    monkeypatch.setattr(uploads_module, "ARTIFACTS_DIR", artifacts)
    monkeypatch.setattr(uploads_module, "UPLOADS_DIR", uploads_dir)

    client = TestClient(app)

    # Session multi-fichiers
    res = client.post("/api/pipeline/uploads/init")
    assert res.status_code == 200
    upload_id = res.json()["upload_id"]

    csv_bytes = _csv_text().encode("utf-8")
    res = client.post(
        f"/api/pipeline/uploads/{upload_id}/files",
        params={"filename": "export_1.csv"},
        content=csv_bytes,
        headers={"Content-Type": "text/csv"},
    )
    assert res.status_code == 200, res.text
    assert res.json()["bytes"] == len(csv_bytes)

    res = client.post(f"/api/pipeline/uploads/{upload_id}/finalize")
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["ok"] is True
    assert body["summary"]["rows_total"] == 12

    res = client.get("/api/pipeline/dataset")
    assert res.status_code == 200
    dataset = res.json()
    assert dataset["source"] == "upload"
    assert dataset["has_raw"] is True

    # Import en un appel (fichier unique) + rejet d'un CSV invalide.
    res = client.post(
        "/api/pipeline/uploads",
        params={"filename": "second.csv"},
        content=csv_bytes,
        headers={"Content-Type": "text/csv"},
    )
    assert res.status_code == 200
    assert res.json()["summary"]["rows_total"] == 12

    res = client.post(
        "/api/pipeline/uploads",
        params={"filename": "bad.csv"},
        content=(HEADER + "M001,2026-01-01 00:00:00,65,2,5,9\n").encode("utf-8"),
    )
    assert res.status_code == 400
    assert "panne invalide" in res.json()["detail"]
