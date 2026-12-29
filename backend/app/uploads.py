"""Import de jeux de données CSV personnalisés depuis la console web.

Responsabilités (slice V1 Data Platform & Quality — Insaf) :
  - sessions d'import temporaires sous ``data/runtime/uploads/<upload_id>`` ;
  - validation stricte du schéma et des lignes (machine, horodatage, capteurs,
    étiquette panne) sans charger tout le fichier en mémoire ;
  - découpage automatique par jour en ``data/raw/raw_<AAAA-MM-JJ>.csv`` pour
    rester compatible avec le manifeste d'ingestion, Pig, Spark et l'audit ;
  - écriture d'un résumé ``generator_summary.json`` au format attendu par
    l'audit qualité (mode ``upload``) ;
  - informations sur le jeu de données courant pour l'interface.

Aucune dépendance externe : uniquement la bibliothèque standard Python.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import re
import shutil
import time
import uuid
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Iterator

from app.artifacts import ARTIFACTS_DIR, DATA_DIR

SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]
SENSORS = ("temperature", "vibration", "pression")
MACHINE_ID_RE = re.compile(r"^M[0-9]+$")
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
UPLOAD_ID_RE = re.compile(r"^[a-f0-9]{12,32}$")
RAW_FILE_GLOB = "raw_*.csv"

RAW_DIR = DATA_DIR / "raw"
UPLOADS_DIR = DATA_DIR / "runtime" / "uploads"

MAX_FILES = 40
MAX_FILE_BYTES = 256 * 1024 * 1024  # 256 Mo par fichier CSV
STALE_UPLOAD_SECONDS = 12 * 3600


class UploadError(ValueError):
    """Erreur de validation ou de session d'import (message affichable)."""


# ---------------------------------------------------------------------------
# Session d'import (init / fichiers / finalisation)
# ---------------------------------------------------------------------------

def _uploads_root(uploads_dir: Path | str | None = None) -> Path:
    return Path(uploads_dir) if uploads_dir is not None else UPLOADS_DIR


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def _read_json(path: Path, default: Any = None) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def _prune_stale(root: Path) -> None:
    if not root.is_dir():
        return
    now = time.time()
    for entry in root.iterdir():
        if not entry.is_dir():
            continue
        try:
            if now - entry.stat().st_mtime > STALE_UPLOAD_SECONDS:
                shutil.rmtree(entry, ignore_errors=True)
        except OSError:
            continue


def init_upload(uploads_dir: Path | str | None = None) -> dict[str, Any]:
    """Crée une session d'import et retourne son identifiant."""
    root = _uploads_root(uploads_dir)
    root.mkdir(parents=True, exist_ok=True)
    _prune_stale(root)
    upload_id = uuid.uuid4().hex[:16]
    session = root / upload_id
    session.mkdir()
    _write_json(
        session / "meta.json",
        {"names": [], "created_at": time.strftime("%Y-%m-%d %H:%M:%S")},
    )
    return {"upload_id": upload_id}


def sanitize_filename(filename: str | None) -> str:
    name = Path(str(filename or "")).name.strip()
    if not name:
        raise UploadError("Nom de fichier manquant.")
    if not name.lower().endswith(".csv"):
        raise UploadError(f"{name} : seuls les fichiers .csv sont acceptés.")
    return name


def _session_dir(upload_id: str, uploads_dir: Path | str | None = None) -> Path:
    if not isinstance(upload_id, str) or not UPLOAD_ID_RE.match(upload_id):
        raise UploadError("Identifiant d'import invalide.")
    session = _uploads_root(uploads_dir) / upload_id
    if not (session / "meta.json").is_file():
        raise UploadError("Session d'import introuvable ou expirée — recommencez l'import.")
    return session


def begin_part(
    upload_id: str,
    filename: str | None,
    uploads_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Réserve un emplacement temporaire pour un fichier CSV."""
    session = _session_dir(upload_id, uploads_dir)
    original = sanitize_filename(filename)
    meta = _read_json(session / "meta.json", {"names": []})
    names = list(meta.get("names") or [])
    if len(names) >= MAX_FILES:
        raise UploadError(f"Trop de fichiers : maximum {MAX_FILES} CSV par import.")
    index = len(names)
    part_path = session / f"part_{index:03d}.csv"
    return {
        "session": session,
        "meta": meta,
        "index": index,
        "name": original,
        "path": part_path,
    }


def finish_part(part: dict[str, Any], size_bytes: int) -> dict[str, Any]:
    """Enregistre un fichier temporaire complètement écrit."""
    if size_bytes <= 0:
        part["path"].unlink(missing_ok=True)
        raise UploadError(f"{part['name']} : fichier vide.")
    meta = part["meta"]
    names = list(meta.get("names") or [])
    while len(names) < part["index"]:
        names.append(f"fichier_{len(names) + 1}.csv")
    names.append(part["name"])
    meta["names"] = names
    _write_json(part["session"] / "meta.json", meta)
    return {"ok": True, "index": part["index"], "name": part["name"], "bytes": size_bytes}


def save_upload_bytes(
    upload_id: str,
    filename: str | None,
    data: bytes,
    uploads_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Helper synchrone (tests / petits fichiers) : écrit un CSV dans la session."""
    if len(data) > MAX_FILE_BYTES:
        raise UploadError(
            f"{sanitize_filename(filename)} dépasse la taille maximale de "
            f"{MAX_FILE_BYTES // (1024 * 1024)} Mo."
        )
    part = begin_part(upload_id, filename, uploads_dir)
    try:
        part["path"].write_bytes(data)
        return finish_part(part, len(data))
    except Exception:
        part["path"].unlink(missing_ok=True)
        raise


def write_upload_stream(
    upload_id: str,
    filename: str | None,
    stream: Iterable[bytes],
    uploads_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Écrit un flux de chunks (utilisé par l'endpoint async) avec limite de taille."""
    part = begin_part(upload_id, filename, uploads_dir)
    total = 0
    try:
        with part["path"].open("wb") as fh:
            for chunk in stream:
                if not chunk:
                    continue
                total += len(chunk)
                if total > MAX_FILE_BYTES:
                    raise UploadError(
                        f"{part['name']} dépasse la taille maximale de "
                        f"{MAX_FILE_BYTES // (1024 * 1024)} Mo."
                    )
                fh.write(chunk)
        return finish_part(part, total)
    except Exception:
        part["path"].unlink(missing_ok=True)
        raise


async def write_upload_stream_async(
    upload_id: str,
    filename: str | None,
    stream: Any,
    uploads_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Écrit un flux asynchrone (``Request.stream()``) avec limite de taille."""
    part = begin_part(upload_id, filename, uploads_dir)
    total = 0
    try:
        with part["path"].open("wb") as fh:
            async for chunk in stream:
                if not chunk:
                    continue
                total += len(chunk)
                if total > MAX_FILE_BYTES:
                    raise UploadError(
                        f"{part['name']} dépasse la taille maximale de "
                        f"{MAX_FILE_BYTES // (1024 * 1024)} Mo."
                    )
                fh.write(chunk)
        return finish_part(part, total)
    except Exception:
        part["path"].unlink(missing_ok=True)
        raise


# ---------------------------------------------------------------------------
# Finalisation : validation, découpage par jour, résumé + data/raw
# ---------------------------------------------------------------------------

def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _detect_delimiter(header_line: str) -> str:
    counts = {delim: header_line.count(delim) for delim in (",", ";", "\t")}
    delim = max(counts, key=counts.get)
    if counts[delim] == 0:
        raise UploadError(
            "En-tête CSV introuvable : séparateur virgule (,) ou point-virgule (;) attendu."
        )
    return delim


def _parse_event_time(raw: str) -> datetime:
    text = raw.strip().replace("T", " ")
    if text.endswith("Z"):
        text = text[:-1]
    if " " not in text:
        raise ValueError("date et heure attendues")
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError("format attendu AAAA-MM-JJ HH:MM:SS") from exc
    if dt.tzinfo is not None:
        raise ValueError("horodatage sans fuseau horaire attendu")
    return dt


def _parse_float(raw: str) -> float:
    text = raw.strip()
    if "," in text and "." not in text:
        text = text.replace(",", ".")
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("valeur non finie")
    return value


def _parse_panne(raw: str) -> int:
    value = float(raw)
    if value not in (0.0, 1.0):
        raise ValueError("panne doit valoir 0 ou 1")
    return int(value)


def finalize_upload(
    upload_id: str,
    uploads_dir: Path | str | None = None,
    raw_dir: Path | str | None = None,
    artifacts_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Valide les CSV importés, remplace ``data/raw`` et écrit le résumé."""
    started = time.time()
    root = _uploads_root(uploads_dir)
    session = _session_dir(upload_id, uploads_dir)
    raw_path = Path(raw_dir) if raw_dir is not None else RAW_DIR
    artifacts_path = Path(artifacts_dir) if artifacts_dir is not None else ARTIFACTS_DIR
    meta = _read_json(session / "meta.json", {"names": []})
    names = [str(n) for n in (meta.get("names") or [])]
    parts = sorted(session.glob("part_*.csv"))

    stage = session / "stage"
    day_handles: dict[str, tuple[Any, csv.writer]] = {}
    day_rows: dict[str, int] = {}
    day_failures: dict[str, int] = {}

    machines: set[str] = set()
    last_dt: dict[str, datetime] = {}
    last_delta: dict[str, int] = {}
    min_dt: datetime | None = None
    max_dt: datetime | None = None
    total_rows = 0
    positive_rows = 0
    missing_cells = 0
    preview: list[dict[str, Any]] = []

    try:
        if not parts:
            raise UploadError("Aucun fichier reçu — sélectionnez au moins un CSV.")
        stage.mkdir(parents=True, exist_ok=True)

        for idx, part_path in enumerate(parts):
            original = names[idx] if idx < len(names) else part_path.name
            with part_path.open("r", encoding="utf-8-sig", newline="") as fh:
                first_line = fh.readline()
            if not first_line.strip():
                raise UploadError(f"{original} : fichier vide.")
            delimiter = _detect_delimiter(first_line)

            with part_path.open("r", encoding="utf-8-sig", newline="") as fh:
                reader = csv.reader(fh, delimiter=delimiter)
                try:
                    header = next(reader)
                except StopIteration as exc:
                    raise UploadError(f"{original} : en-tête CSV manquant.") from exc
                normalized = [str(c).strip().lower() for c in header]
                missing_cols = [c for c in SCHEMA if c not in normalized]
                if missing_cols:
                    raise UploadError(
                        f"{original} : colonnes manquantes {missing_cols} — en-tête attendu : "
                        + ",".join(SCHEMA)
                    )
                col_idx = {name: normalized.index(name) for name in SCHEMA}

                for row in reader:
                    line_no = reader.line_num
                    if not row or not any((cell or "").strip() for cell in row):
                        continue
                    if len(row) != len(header):
                        raise UploadError(
                            f"{original}, ligne {line_no} : {len(row)} colonne(s) au lieu de "
                            f"{len(header)}."
                        )

                    def cell(name: str) -> str:
                        return (row[col_idx[name]] or "").strip()

                    machine = cell("machine_id")
                    if not MACHINE_ID_RE.match(machine):
                        raise UploadError(
                            f"{original}, ligne {line_no} : machine_id invalide « {machine} » "
                            "(format attendu : M001, M002, …)."
                        )
                    raw_time = cell("event_time")
                    try:
                        dt = _parse_event_time(raw_time)
                    except ValueError as exc:
                        raise UploadError(
                            f"{original}, ligne {line_no} : event_time invalide « {raw_time} » "
                            f"({exc})."
                        ) from exc
                    norm_time = dt.strftime(TIME_FORMAT)

                    values: dict[str, str] = {}
                    for sensor in SENSORS:
                        raw_value = cell(sensor)
                        if raw_value == "":
                            missing_cells += 1
                            values[sensor] = ""
                        else:
                            try:
                                parsed = _parse_float(raw_value)
                            except ValueError as exc:
                                raise UploadError(
                                    f"{original}, ligne {line_no} : {sensor} non numérique "
                                    f"« {raw_value} »."
                                ) from exc
                            values[sensor] = str(parsed)
                    try:
                        panne = _parse_panne(cell("panne"))
                    except ValueError as exc:
                        raise UploadError(
                            f"{original}, ligne {line_no} : panne invalide « {cell('panne')} » "
                            "(0 ou 1 attendu)."
                        ) from exc

                    date_key = norm_time[:10]
                    fname = f"raw_{date_key}.csv"
                    if date_key not in day_handles:
                        out_fh = (stage / fname).open("w", encoding="utf-8", newline="")
                        writer = csv.writer(out_fh, lineterminator="\n")
                        writer.writerow(SCHEMA)
                        day_handles[date_key] = (out_fh, writer)
                        day_rows[fname] = 0
                        day_failures[fname] = 0
                    _, writer = day_handles[date_key]
                    row_out = [
                        machine,
                        norm_time,
                        values["temperature"],
                        values["vibration"],
                        values["pression"],
                        str(panne),
                    ]
                    writer.writerow(row_out)
                    day_rows[fname] += 1
                    day_failures[fname] += panne
                    total_rows += 1
                    positive_rows += panne
                    machines.add(machine)
                    if len(preview) < 5:
                        preview.append(dict(zip(SCHEMA, row_out)))

                    previous = last_dt.get(machine)
                    if previous is not None and dt > previous:
                        last_delta[machine] = int((dt - previous).total_seconds())
                    last_dt[machine] = dt
                    if min_dt is None or dt < min_dt:
                        min_dt = dt
                    if max_dt is None or dt > max_dt:
                        max_dt = dt

        if total_rows <= 0:
            raise UploadError("Aucune ligne de données valide dans les fichiers importés.")

        # Fermer tous les fichiers de jour avant de calculer tailles/empreintes.
        for out_fh, _ in day_handles.values():
            out_fh.close()
        day_handles.clear()

        files_info: dict[str, dict[str, Any]] = {}
        total_bytes = 0
        for fname in sorted(day_rows):
            path = stage / fname
            date_key = fname[len("raw_"):-len(".csv")]
            info = {
                "rows_including_duplicates": int(day_rows[fname]),
                "bytes": int(path.stat().st_size),
                "date": date_key,
                "sha256": _sha256_file(path),
                "failure_rows": int(day_failures.get(fname, 0)),
            }
            files_info[fname] = info
            total_bytes += info["bytes"]

        positive_deltas = Counter(v for v in last_delta.values() if v > 0)
        interval = int(positive_deltas.most_common(1)[0][0]) if positive_deltas else 0
        days = len(files_info)
        machines_count = len(machines)
        missing_rate = missing_cells / (3.0 * total_rows) if total_rows else 0.0

        summary: dict[str, Any] = {
            "source_dataset": "upload",
            "mode": "upload",
            "schema": list(SCHEMA),
            "machines": machines_count,
            "days": days,
            "interval_seconds": interval,
            "start_time": min_dt.strftime(TIME_FORMAT) if min_dt else "",
            "end_time": max_dt.strftime(TIME_FORMAT) if max_dt else "",
            "expected_base_rows": 0,
            "target_full_rows": 0,
            "rows_total": int(total_rows),
            "bytes_total": int(total_bytes),
            "failure_events": int(positive_rows),
            "positive_panne_rows": int(positive_rows),
            "missing_rate": missing_rate,
            "failure_rate_per_machine_day": positive_rows / max(machines_count * days, 1),
            "ensure_failures": False,
            "seed": None,
            "generation_seconds": round(time.time() - started, 3),
            "uploaded_files": names,
            "files": files_info,
        }

        # Remplacer data/raw de façon quasi atomique : le staging est validé
        # avant de toucher au répertoire courant.
        raw_path.mkdir(parents=True, exist_ok=True)
        for old in raw_path.glob(RAW_FILE_GLOB):
            if old.is_file():
                old.unlink()
        for path in sorted(stage.glob(RAW_FILE_GLOB)):
            shutil.move(str(path), str(raw_path / path.name))

        _write_json(artifacts_path / "generator_summary.json", summary)

        warnings: list[str] = []
        if positive_rows == 0:
            warnings.append(
                "Aucune panne (panne=1) détectée : l'entraînement ML aura besoin d'exemples de pannes."
            )
        elif positive_rows < 5:
            warnings.append(
                "Très peu de lignes panne=1 : le modèle ML peut manquer d'exemples positifs."
            )
        if days < 2:
            warnings.append("Un seul jour détecté : prévoyez plusieurs jours pour les features 30 min.")
        if total_rows < 500:
            warnings.append("Moins de 500 lignes : certaines étapes (ML, streaming) peuvent échouer.")

        return {
            "ok": True,
            "source": "upload",
            "upload_id": upload_id,
            "raw_dir": str(raw_path),
            "summary": summary,
            "files": [
                {
                    "name": fname,
                    "date": info["date"],
                    "rows": info["rows_including_duplicates"],
                    "bytes": info["bytes"],
                    "failure_rows": info["failure_rows"],
                    "sha256": info["sha256"],
                }
                for fname, info in files_info.items()
            ],
            "warnings": warnings,
            "preview": preview,
        }
    finally:
        for out_fh, _ in day_handles.values():
            try:
                out_fh.close()
            except Exception:  # noqa: BLE001
                pass
        shutil.rmtree(session, ignore_errors=True)


# ---------------------------------------------------------------------------
# Jeu de données courant (UI console)
# ---------------------------------------------------------------------------

def dataset_info(
    raw_dir: Path | str | None = None,
    artifacts_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Résumé léger du jeu courant dans data/raw + generator_summary."""
    raw_path = Path(raw_dir) if raw_dir is not None else RAW_DIR
    artifacts_path = Path(artifacts_dir) if artifacts_dir is not None else ARTIFACTS_DIR
    summary = _read_json(artifacts_path / "generator_summary.json", {})
    if not isinstance(summary, dict):
        summary = {}
    files_meta = summary.get("files") if isinstance(summary.get("files"), dict) else {}

    raw_files = sorted(p for p in raw_path.glob(RAW_FILE_GLOB) if p.is_file()) if raw_path.is_dir() else []
    files = []
    for path in raw_files:
        meta = files_meta.get(path.name) if isinstance(files_meta.get(path.name), dict) else {}
        files.append(
            {
                "name": path.name,
                "bytes": int(path.stat().st_size),
                "rows": int(meta.get("rows_including_duplicates", 0) or 0) or None,
            }
        )

    mode = str(summary.get("mode", "") or "")
    if not raw_files:
        source = "none"
    elif mode in ("upload", "sample", "full"):
        source = mode
    elif str(summary.get("source_dataset", "")) == "upload":
        source = "upload"
    else:
        source = "custom"

    return {
        "source": source,
        "has_raw": bool(raw_files),
        "raw_dir": str(raw_path),
        "file_count": len(files),
        "files": files,
        "summary": {
            "mode": mode,
            "source_dataset": str(summary.get("source_dataset", "") or ""),
            "machines": int(summary.get("machines", 0) or 0),
            "days": int(summary.get("days", 0) or 0),
            "rows_total": int(summary.get("rows_total", 0) or 0),
            "interval_seconds": int(summary.get("interval_seconds", 0) or 0),
            "start_time": str(summary.get("start_time", "") or ""),
            "end_time": str(summary.get("end_time", "") or ""),
            "positive_panne_rows": int(summary.get("positive_panne_rows", 0) or 0),
            "uploaded_files": list(summary.get("uploaded_files") or []),
        },
    }
