#!/usr/bin/env python3
"""Ingest pipeline: manifests, SHA-256 fingerprints, idempotent HDFS commits.

The HDFS shell wrappers stay thin: this module owns file fingerprinting,
chunk/temp upload paths, retries, remote verification and row-count gates.
"""
from __future__ import annotations

import argparse
import json
import shlex
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import contracts  # noqa: E402

HDFS_LAYOUT = [
    "/projet/raw",
    "/projet/clean",
    "/projet/stats",
    "/projet/warehouse",
    "/projet/model",
    "/projet/stream",
    "/projet/checkpoint",
]
DEFAULT_MANIFEST = "data/artifacts/ingest_manifest.json"
Runner = Callable[..., Any]


def _q(value: str) -> str:
    return shlex.quote(str(value))


def _run(
    cmd: list[str],
    runner: Runner = subprocess.run,
    retries: int = 3,
    retry_delay: float = 0.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    **kwargs: Any,
) -> Any:
    """Run a command with retries; raises RuntimeError after exhausting retries."""
    attempts = max(1, int(retries))
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            proc = runner(cmd, **kwargs)
            code = getattr(proc, "returncode", 0)
            if code not in (0, None):
                stderr = getattr(proc, "stderr", "") or ""
                raise subprocess.CalledProcessError(code, cmd, stderr=stderr)
            return proc
        except Exception as exc:  # noqa: BLE001 - retried and re-raised below
            last_error = exc
            if attempt < attempts:
                if retry_delay:
                    sleep_fn(retry_delay * attempt)
                continue
            raise RuntimeError(f"command failed after {attempts} attempt(s): {cmd}: {exc}") from exc
    raise RuntimeError(f"command failed: {cmd}: {last_error}")


def prepare_manifest(
    raw_dir: Path | str,
    hdfs_dir: str = "/projet/raw",
    pattern: str = contracts.RAW_FILE_GLOB,
    expected: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Build an ingest manifest for the CSV files in raw_dir."""
    root = Path(raw_dir)
    if not root.is_dir():
        raise FileNotFoundError(f"raw directory not found: {root}")
    paths = sorted(p for p in root.glob(pattern) if p.is_file() and not p.name.endswith(".tmp"))
    if not paths:
        raise FileNotFoundError(f"no files matching {pattern!r} in {root}")

    files = []
    for path in paths:
        fp = contracts.fingerprint_csv(path)
        fp["target"] = f"{hdfs_dir.rstrip('/')}/{path.name}"
        fp["staged_target"] = f"{hdfs_dir.rstrip('/')}/.{path.name}.tmp"
        files.append(fp)

    summary = contracts.summarize_files(files)
    summary["machines"] = max((f.get("machines", 0) for f in files), default=0)
    manifest: dict[str, Any] = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "schema": contracts.SCHEMA,
        "column_types": contracts.COLUMN_TYPES,
        "bounds": {k: list(v) for k, v in contracts.BOUNDS.items()},
        "raw_dir": str(root),
        "hdfs_dir": hdfs_dir,
        "pattern": pattern,
        "files": files,
        "summary": summary,
    }
    if expected:
        expected_rows = contracts.expected_raw_rows(
            expected["machines"], expected["days"], expected["interval_seconds"]
        )
        manifest["contract"] = {
            "expected_base_rows": expected_rows,
            "observed_rows": int(summary["rows"]),
            "rows_at_least_expected": bool(summary["rows"] >= expected_rows),
            "expected": {k: int(v) for k, v in expected.items()},
        }
    return manifest


def verify_local(manifest: dict[str, Any], raw_dir: Path | str) -> dict[str, Any]:
    """Re-fingerprint local files and compare them with the manifest."""
    root = Path(raw_dir)
    checks: list[dict[str, Any]] = []
    for item in manifest.get("files", []):
        name = item.get("name", "")
        path = root / name
        if not path.is_file():
            checks.append({"name": name, "ok": False, "detail": "missing local file"})
            continue
        actual = contracts.fingerprint_csv(path, validate=False)
        ok_sha = actual["sha256"] == item.get("sha256")
        ok_bytes = actual["bytes"] == int(item.get("bytes", -1))
        ok_rows = actual["rows"] == int(item.get("rows", -1))
        ok = ok_sha and ok_bytes and ok_rows
        detail = "ok" if ok else (
            f"mismatch sha256={ok_sha} bytes={ok_bytes} rows={ok_rows}"
        )
        checks.append(
            {
                "name": name,
                "ok": ok,
                "expected_sha256": item.get("sha256"),
                "actual_sha256": actual["sha256"],
                "expected_bytes": item.get("bytes"),
                "actual_bytes": actual["bytes"],
                "expected_rows": item.get("rows"),
                "actual_rows": actual["rows"],
                "detail": detail,
            }
        )
    shape_issues = contracts.validate_manifest_shape(manifest)
    return {
        "ok": not shape_issues and bool(checks) and all(c["ok"] for c in checks),
        "shape_issues": shape_issues,
        "checks": checks,
    }


def ensure_hdfs_layout(
    container: str,
    hdfs_layout: list[str] | None = None,
    runner: Runner = subprocess.run,
    retries: int = 3,
    retry_delay: float = 0.0,
) -> dict[str, Any]:
    dirs = list(hdfs_layout or HDFS_LAYOUT)
    mkdirs = " ".join(_q(d) for d in dirs)
    script = (
        f"hdfs dfs -mkdir -p {mkdirs} && "
        f"hdfs dfs -chmod -R 777 /projet"
    )
    _run(
        ["docker", "exec", container, "bash", "-c", script],
        runner=runner,
        retries=retries,
        retry_delay=retry_delay,
        capture_output=True,
        text=True,
    )
    return {"container": container, "dirs": dirs}


def clear_hdfs_dir(
    container: str,
    hdfs_dir: str,
    runner: Runner = subprocess.run,
    retries: int = 3,
    retry_delay: float = 0.0,
) -> None:
    """Remove all existing entries under an HDFS directory (ignore if empty)."""
    cmd = [
        "docker",
        "exec",
        container,
        "bash",
        "-c",
        f"hdfs dfs -rm -r -f {_q(hdfs_dir.rstrip('/') + '/*')} >/dev/null 2>&1 || true",
    ]
    _run(cmd, runner=runner, retries=retries, retry_delay=retry_delay, capture_output=True)


def _remote_sha256(
    container: str,
    remote_path: str,
    runner: Runner = subprocess.run,
    retries: int = 3,
    retry_delay: float = 0.0,
) -> str:
    cmd = ["docker", "exec", container, "hdfs", "dfs", "-cat", remote_path]
    if runner is subprocess.run:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        digest = __import__("hashlib").sha256()
        assert proc.stdout is not None
        for chunk in iter(lambda: proc.stdout.read(1024 * 1024), b""):
            digest.update(chunk)
        stderr = proc.stderr.read() if proc.stderr else b""
        code = proc.wait()
        if code != 0:
            raise RuntimeError(f"remote sha256 failed for {remote_path}: {stderr[:200]!r}")
        return digest.hexdigest()
    proc = _run(
        cmd,
        runner=runner,
        retries=retries,
        retry_delay=retry_delay,
        capture_output=True,
    )
    data = proc.stdout if isinstance(proc.stdout, (bytes, bytearray)) else str(proc.stdout).encode()
    return contracts.bytes_sha256(bytes(data))


def verify_remote_file(
    container: str,
    remote_path: str,
    expected_bytes: int,
    expected_sha256: str | None = None,
    runner: Runner = subprocess.run,
    retries: int = 3,
    retry_delay: float = 0.0,
) -> dict[str, Any]:
    cmd = [
        "docker",
        "exec",
        container,
        "bash",
        "-c",
        f"hdfs dfs -stat '%b' {_q(remote_path)}",
    ]
    proc = _run(
        cmd,
        runner=runner,
        retries=retries,
        retry_delay=retry_delay,
        capture_output=True,
    )
    raw_size = proc.stdout if hasattr(proc, "stdout") else b""
    text = raw_size.decode() if isinstance(raw_size, (bytes, bytearray)) else str(raw_size)
    actual_bytes = int(text.strip().splitlines()[-1]) if text.strip() else -1
    result = {
        "path": remote_path,
        "ok": actual_bytes == int(expected_bytes),
        "expected_bytes": int(expected_bytes),
        "actual_bytes": actual_bytes,
    }
    if expected_sha256:
        actual_sha = _remote_sha256(
            container, remote_path, runner=runner, retries=retries, retry_delay=retry_delay
        )
        result["expected_sha256"] = expected_sha256
        result["actual_sha256"] = actual_sha
        result["ok"] = bool(result["ok"] and actual_sha == expected_sha256)
    return result


def upload_to_hdfs(
    raw_dir: Path | str,
    hdfs_dir: str,
    container: str,
    manifest: dict[str, Any] | None = None,
    runner: Runner = subprocess.run,
    retries: int = 3,
    retry_delay: float = 0.0,
    verify_sha: bool = True,
    ensure_layout: bool = True,
    move_sent_dir: Path | str | None = None,
    replace_dir: bool = False,
) -> dict[str, Any]:
    """Upload files with docker cp -> HDFS temp upload -> atomic mv commit."""
    root = Path(raw_dir)
    if manifest is None:
        manifest = prepare_manifest(root, hdfs_dir=hdfs_dir)
    shape_issues = contracts.validate_manifest_shape(manifest)
    if shape_issues:
        raise contracts.ContractError("; ".join(shape_issues))

    report: dict[str, Any] = {
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "container": container,
        "hdfs_dir": hdfs_dir,
        "files": [],
        "ok": True,
    }
    if ensure_layout:
        ensure_hdfs_layout(container, runner=runner, retries=retries, retry_delay=retry_delay)
    if replace_dir:
        clear_hdfs_dir(container, hdfs_dir, runner=runner, retries=retries, retry_delay=retry_delay)

    sent_dir = Path(move_sent_dir) if move_sent_dir else None
    if sent_dir:
        sent_dir.mkdir(parents=True, exist_ok=True)

    for item in manifest["files"]:
        name = item["name"]
        source = root / name
        if not source.is_file():
            raise FileNotFoundError(f"manifest file missing locally: {source}")
        temp_dir = f"/tmp/mp_ingest_{uuid.uuid4().hex[:10]}"
        staged_remote = item["staged_target"]
        final_remote = item["target"]
        try:
            _run(
                ["docker", "exec", container, "bash", "-c", f"mkdir -p {_q(temp_dir)}"],
                runner=runner,
                retries=retries,
                retry_delay=retry_delay,
                capture_output=True,
            )
            _run(
                ["docker", "cp", str(source), f"{container}:{temp_dir}/{name}"],
                runner=runner,
                retries=retries,
                retry_delay=retry_delay,
                capture_output=True,
            )
            commit_script = (
                f"hdfs dfs -put -f {_q(temp_dir + '/' + name)} {_q(staged_remote)} && "
                f"hdfs dfs -mv -f {_q(staged_remote)} {_q(final_remote)} && "
                f"rm -rf {_q(temp_dir)}"
            )
            _run(
                ["docker", "exec", container, "bash", "-c", commit_script],
                runner=runner,
                retries=retries,
                retry_delay=retry_delay,
                capture_output=True,
            )
            remote = verify_remote_file(
                container,
                final_remote,
                expected_bytes=int(item["bytes"]),
                expected_sha256=item["sha256"] if verify_sha else None,
                runner=runner,
                retries=retries,
                retry_delay=retry_delay,
            )
            if not remote["ok"]:
                raise RuntimeError(f"remote verification failed for {final_remote}: {remote}")
            if sent_dir:
                shutil.move(str(source), str(sent_dir / name))
            report["files"].append(
                {
                    "name": name,
                    "target": final_remote,
                    "bytes": int(item["bytes"]),
                    "rows": int(item.get("rows", 0)),
                    "sha256": item["sha256"],
                    "verified": True,
                    "moved_to": str(sent_dir / name) if sent_dir else None,
                }
            )
        except Exception as exc:  # noqa: BLE001
            report["ok"] = False
            report["files"].append({"name": name, "target": final_remote, "verified": False, "error": str(exc)})
            raise
    report["finished_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    report["summary"] = {
        "files": len(report["files"]),
        "bytes": int(sum(f.get("bytes", 0) for f in report["files"])),
        "rows": int(sum(f.get("rows", 0) for f in report["files"])),
    }
    return report


def push_stream_once(
    stream_dir: Path | str,
    hdfs_dir: str = "/projet/stream",
    container: str = "mp-namenode",
    sent_dir: Path | str = "data/runtime/stream_sent",
    runner: Runner = subprocess.run,
    retries: int = 3,
    verify_sha: bool = True,
) -> dict[str, Any]:
    """Push complete stream files (.csv only) to HDFS, then move them to sent_dir."""
    root = Path(stream_dir)
    files = sorted(p for p in root.glob("*.csv") if p.is_file() and not p.name.endswith(".tmp"))
    if not files:
        return {"files": [], "count": 0, "ok": True}
    # Build a lightweight manifest for the files present in this pass.
    entries = []
    for path in files:
        entries.append(
            {
                "name": path.name,
                "bytes": path.stat().st_size,
                "rows": sum(1 for _ in path.open("rb")),
                "valid_rows": 0,
                "invalid_rows": 0,
                "failure_rows": 0,
                "machines": 0,
                "dates": [],
                "sha256": contracts.file_sha256(path),
                "target": f"{hdfs_dir.rstrip('/')}/{path.name}",
                "staged_target": f"{hdfs_dir.rstrip('/')}/.{path.name}.tmp",
            }
        )
    manifest = {
        "schema": contracts.SCHEMA,
        "raw_dir": str(root),
        "hdfs_dir": hdfs_dir,
        "files": entries,
        "summary": contracts.summarize_files(entries),
    }
    report = upload_to_hdfs(
        root,
        hdfs_dir=hdfs_dir,
        container=container,
        manifest=manifest,
        runner=runner,
        retries=retries,
        verify_sha=verify_sha,
        ensure_layout=True,
        move_sent_dir=sent_dir,
    )
    report["count"] = len(report.get("files", []))
    return report


def _parse_expected(args: argparse.Namespace) -> dict[str, int] | None:
    if args.machines and args.days and args.interval:
        return {
            "machines": args.machines,
            "days": args.days,
            "interval_seconds": args.interval,
        }
    return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Ingestion HDFS : manifestes, hachages, commits idempotents")
    sub = ap.add_subparsers(dest="command", required=True)

    p_manifest = sub.add_parser("manifest", help="calculer le manifeste et les empreintes SHA-256")
    p_manifest.add_argument("--raw-dir", default="data/raw")
    p_manifest.add_argument("--hdfs-dir", default="/projet/raw")
    p_manifest.add_argument("--manifest", default=DEFAULT_MANIFEST)
    p_manifest.add_argument("--pattern", default=contracts.RAW_FILE_GLOB)
    p_manifest.add_argument("--machines", type=int, default=0)
    p_manifest.add_argument("--days", type=int, default=0)
    p_manifest.add_argument("--interval", type=int, default=0)

    p_verify = sub.add_parser("verify", help="vérifier les fichiers locaux contre un manifeste")
    p_verify.add_argument("--raw-dir", default="data/raw")
    p_verify.add_argument("--manifest", default=DEFAULT_MANIFEST)

    p_upload = sub.add_parser("upload", help="envoyer vers HDFS via commit temporaire + mv atomique")
    p_upload.add_argument("--raw-dir", default="data/raw")
    p_upload.add_argument("--hdfs-dir", default="/projet/raw")
    p_upload.add_argument("--manifest", default=DEFAULT_MANIFEST)
    p_upload.add_argument("--container", default="mp-namenode")
    p_upload.add_argument("--retries", type=int, default=3)
    p_upload.add_argument("--retry-delay", type=float, default=1.0)
    p_upload.add_argument("--no-sha-verify", action="store_true")
    p_upload.add_argument("--generate-manifest", action="store_true",
                          help="recalculer le manifeste avant l'envoi")
    p_upload.add_argument("--replace", action="store_true",
                          help="vider le répertoire HDFS cible avant l'envoi")

    p_stream = sub.add_parser("push-stream", help="envoyer les CSV complets du flux vers HDFS")
    p_stream.add_argument("--stream-dir", default="data/stream")
    p_stream.add_argument("--hdfs-dir", default="/projet/stream")
    p_stream.add_argument("--container", default="mp-namenode")
    p_stream.add_argument("--sent-dir", default="data/runtime/stream_sent")
    p_stream.add_argument("--retries", type=int, default=3)
    p_stream.add_argument("--no-sha-verify", action="store_true")

    args = ap.parse_args(argv)

    try:
        if args.command == "manifest":
            manifest = prepare_manifest(
                args.raw_dir,
                hdfs_dir=args.hdfs_dir,
                pattern=args.pattern,
                expected=_parse_expected(args),
            )
            contracts.write_json_atomic(Path(args.manifest), manifest)
            s = manifest["summary"]
            print(
                f"[ingest] manifeste {len(manifest['files'])} fichier(s), {s['rows']:,} lignes, "
                f"{s['bytes'] / 1e6:.1f} Mo -> {args.manifest}"
            )
            contract = manifest.get("contract")
            if contract and not contract["rows_at_least_expected"]:
                print(
                    f"[ingest] ERREUR contrat: {contract['observed_rows']:,} < "
                    f"{contract['expected_base_rows']:,} lignes attendues",
                    file=sys.stderr,
                )
                return 3
            return 0

        if args.command == "verify":
            manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
            report = verify_local(manifest, args.raw_dir)
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0 if report["ok"] else 3

        if args.command == "upload":
            manifest_path = Path(args.manifest)
            if args.generate_manifest or not manifest_path.exists():
                manifest = prepare_manifest(args.raw_dir, hdfs_dir=args.hdfs_dir)
                contracts.write_json_atomic(manifest_path, manifest)
            else:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            report = upload_to_hdfs(
                args.raw_dir,
                hdfs_dir=args.hdfs_dir,
                container=args.container,
                manifest=manifest,
                retries=args.retries,
                retry_delay=args.retry_delay,
                verify_sha=not args.no_sha_verify,
                replace_dir=args.replace,
            )
            manifest["upload"] = {
                "finished_at": report.get("finished_at"),
                "ok": report.get("ok"),
                "files": len(report.get("files", [])),
                "bytes": report.get("summary", {}).get("bytes"),
                "rows": report.get("summary", {}).get("rows"),
                "verified_sha256": not args.no_sha_verify,
            }
            contracts.write_json_atomic(manifest_path, manifest)
            print(
                f"[ingest] {report['summary']['files']} fichier(s) envoyé(s) et vérifié(s) -> "
                f"{args.hdfs_dir} ({args.container})"
            )
            return 0

        if args.command == "push-stream":
            report = push_stream_once(
                args.stream_dir,
                hdfs_dir=args.hdfs_dir,
                container=args.container,
                sent_dir=args.sent_dir,
                retries=args.retries,
                verify_sha=not args.no_sha_verify,
            )
            if report.get("count"):
                print(f"[ingest] flux: {report['count']} fichier(s) poussé(s) -> {args.hdfs_dir}")
            return 0
    except Exception as exc:  # noqa: BLE001
        print(f"[ingest] ERREUR: {exc}", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
