#!/usr/bin/env python3
"""Backend stage orchestrator: ordering, preconditions, retries and artifacts.

Deterministic stage graph for the batch/streaming backend.  Commands are
executed only after preconditions hold; artifacts are validated after every
stage; failures map to explicit exit codes.
"""
from __future__ import annotations

import argparse
import glob
import json
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import contracts  # noqa: E402

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_PRECONDITION = 3
EXIT_COMMAND = 4
EXIT_ARTIFACT = 5
EXIT_RETRY_EXHAUSTED = 6


@dataclass(frozen=True)
class Stage:
    name: str
    title: str
    command: list[str]
    requires: tuple[str, ...] = ()
    artifacts: tuple[str, ...] = ()
    depends_on: tuple[str, ...] = ()
    description: str = ""


@dataclass
class StageResult:
    stage: str
    status: str
    attempts: int = 0
    exit_code: int = EXIT_OK
    detail: str = ""
    duration_ms: float = 0.0
    missing_preconditions: list[str] = field(default_factory=list)
    missing_artifacts: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "status": self.status,
            "attempts": self.attempts,
            "exit_code": self.exit_code,
            "detail": self.detail,
            "duration_ms": round(self.duration_ms, 1),
            "missing_preconditions": self.missing_preconditions,
            "missing_artifacts": self.missing_artifacts,
        }


STAGES: dict[str, Stage] = {
    "sample": Stage(
        "sample",
        "Générer l'échantillon calibré",
        ["python3", "generator/generate.py", "--machines", "12", "--days", "2",
         "--interval", "60", "--output", "data/raw", "--mode", "sample"],
        artifacts=("data/raw/raw_*.csv", "data/artifacts/generator_summary.json"),
        description="Génère data/raw (12 machines, 2 jours, 60 s) et le résumé générateur.",
    ),
    "ingest": Stage(
        "ingest",
        "Ingérer vers HDFS",
        ["bash", "deploy/scripts/load_hdfs.sh"],
        requires=("data/raw",),
        artifacts=("data/artifacts/ingest_manifest.json",),
        depends_on=("sample",),
        description="Manifeste SHA-256 + upload HDFS atomique et vérifié.",
    ),
    "pig": Stage(
        "pig",
        "Nettoyer avec Pig",
        ["bash", "deploy/scripts/run_pig.sh"],
        requires=("data/artifacts/ingest_manifest.json",),
        artifacts=("data/clean/clean.csv", "data/artifacts/cleaning_summary.json"),
        depends_on=("ingest",),
        description="Pig /projet/raw -> /projet/clean et export data/clean/clean.csv.",
    ),
    "mapreduce": Stage(
        "mapreduce",
        "Statistiques Hadoop Streaming",
        ["bash", "-c", "bash deploy/scripts/run_mapreduce.sh && bash deploy/scripts/export_batch_artifacts.sh"],
        requires=("data/clean/clean.csv",),
        artifacts=(
            "data/artifacts/cleaning_summary.json",
            "data/artifacts/daily_stats.csv",
            "data/artifacts/daily_stats.json",
            "data/artifacts/batch_summary.json",
        ),
        depends_on=("pig",),
        description="Mapper/reducer Hadoop Streaming puis export des artefacts batch.",
    ),
    "export_batch": Stage(
        "export_batch",
        "Exporter les artefacts batch",
        ["bash", "deploy/scripts/export_batch_artifacts.sh"],
        requires=("data/clean/clean.csv",),
        artifacts=(
            "data/artifacts/cleaning_summary.json",
            "data/artifacts/daily_stats.csv",
            "data/artifacts/daily_stats.json",
            "data/artifacts/batch_summary.json",
        ),
        depends_on=("mapreduce",),
        description="Exporte les sorties HDFS Pig/MapReduce vers data/artifacts.",
    ),
    "ml": Stage(
        "ml",
        "Entraîner le Random Forest",
        ["bash", "deploy/scripts/run_ml.sh"],
        requires=("data/clean/clean.csv",),
        artifacts=("data/artifacts/model_metrics.json", "data/artifacts/predictions.json"),
        depends_on=("pig",),
        description="Spark MLlib : features 30 min, split temporel, modèle + métriques.",
    ),
    "warehouse": Stage(
        "warehouse",
        "Construire l'entrepôt Parquet",
        ["bash", "deploy/scripts/run_warehouse.sh"],
        requires=("data/clean/clean.csv",),
        artifacts=(
            "data/artifacts/warehouse_summary.json",
            "data/artifacts/queries_results.json",
        ),
        depends_on=("pig",),
        description="Parquet partitionné dt + machine_daily + 6 requêtes SQL.",
    ),
    "validate_warehouse": Stage(
        "validate_warehouse",
        "Valider l'entrepôt Parquet",
        ["python3", "warehouse/validate.py", "--artifacts", "data/artifacts",
         "--warehouse", "data/warehouse", "--output", "data/artifacts/warehouse_validation.json"],
        requires=("data/artifacts/warehouse_summary.json", "data/artifacts/queries_results.json"),
        artifacts=(
            "data/artifacts/warehouse_validation.json",
            "data/artifacts/warehouse_summary.json",
            "data/artifacts/benchmark.json",
        ),
        depends_on=("warehouse", "benchmark"),
        description="Réconcilie schéma Hive, partitions, comptages et requêtes.",
    ),
    "benchmark": Stage(
        "benchmark",
        "Benchmark CSV / Parquet / partitionné",
        ["bash", "deploy/scripts/run_benchmark.sh"],
        requires=("data/clean/clean.csv", "data/artifacts/warehouse_summary.json"),
        artifacts=("data/artifacts/benchmark.json", "data/artifacts/plots/plots_meta.json"),
        depends_on=("warehouse",),
        description="Mesures répétées + checksums + graphiques PNG.",
    ),
    "stream": Stage(
        "stream",
        "Flux Spark Structured Streaming",
        ["bash", "deploy/scripts/run_streaming.sh"],
        requires=("data/stream", "data/artifacts/ingest_manifest.json"),
        artifacts=(
            "data/artifacts/alerts_summary.json",
            "data/artifacts/live_state.json",
            "data/artifacts/stream_predictions.json",
        ),
        depends_on=("ingest",),
        description="Watermark, fenêtres 5 min / 30 min, HBase + JSON de secours.",
    ),
}

DEFAULT_ORDER = [
    "ingest",
    "pig",
    "mapreduce",
    "warehouse",
    "benchmark",
    "ml",
    "validate_warehouse",
]


def resolve_stage(name: str) -> Stage:
    if name not in STAGES:
        raise KeyError(f"unknown stage {name!r}; known: {sorted(STAGES)}")
    return STAGES[name]


def stage_names() -> list[str]:
    return list(STAGES.keys())


def expand_order(names: list[str]) -> list[str]:
    """Resolve dependencies and keep the requested stages in stable order."""
    order: list[str] = []
    for name in names:
        stage = resolve_stage(name)
        for dep in stage.depends_on:
            if dep not in order and dep not in names:
                # Dependencies are executed only when explicitly requested unless
                # the caller uses `--with-deps`; `plan` reports them instead.
                pass
        if name not in order:
            order.append(name)
    return order


def missing_patterns(patterns: tuple[str, ...] | list[str]) -> list[str]:
    missing: list[str] = []
    for pattern in patterns:
        if not glob.glob(pattern):
            missing.append(pattern)
    return missing


def check_preconditions(stage: Stage | str) -> list[str]:
    st = resolve_stage(stage) if isinstance(stage, str) else stage
    missing = missing_patterns(st.requires)
    # A required directory that exists but is empty also fails the precondition.
    for pattern in st.requires:
        p = Path(pattern)
        if p.is_dir() and not any(p.iterdir()):
            if pattern not in missing:
                missing.append(pattern)
    return missing


def validate_stage_artifacts(stage: Stage | str) -> dict[str, Any]:
    st = resolve_stage(stage) if isinstance(stage, str) else stage
    missing = missing_patterns(st.artifacts)
    contract_issues: dict[str, list[str]] = {}
    for pattern in st.artifacts:
        if pattern in missing:
            continue
        for match in glob.glob(pattern):
            path = Path(match)
            if path.suffix == ".json" and path.name in contracts.ARTIFACT_CONTRACTS:
                ok, issues = contracts.validate_artifact_file(path.name, path)
                if not ok:
                    contract_issues[path.name] = issues
    return {
        "ok": not missing and not contract_issues,
        "missing": missing,
        "contract_issues": contract_issues,
    }


def build_plan(names: list[str] | None = None, with_deps: bool = False) -> list[dict[str, Any]]:
    names = list(names or DEFAULT_ORDER)
    resolved: list[str] = []
    if with_deps:
        def add(n: str) -> None:
            st = resolve_stage(n)
            for dep in st.depends_on:
                add(dep)
            if n not in resolved:
                resolved.append(n)

        for n in names:
            add(n)
        names = resolved
    plan = []
    for name in names:
        st = resolve_stage(name)
        plan.append(
            {
                "name": st.name,
                "title": st.title,
                "description": st.description,
                "command": st.command,
                "depends_on": list(st.depends_on),
                "requires": list(st.requires),
                "artifacts": list(st.artifacts),
                "missing_preconditions": check_preconditions(st),
            }
        )
    return plan


def run_stage(
    stage: Stage | str,
    runner: Callable[..., Any] = subprocess.run,
    retries: int = 1,
    retry_delay: float = 0.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    dry_run: bool = False,
) -> StageResult:
    st = resolve_stage(stage) if isinstance(stage, str) else stage
    t0 = time.perf_counter()
    missing = check_preconditions(st)
    if missing:
        return StageResult(
            st.name,
            "precondition_failed",
            exit_code=EXIT_PRECONDITION,
            detail=f"prérequis manquants: {missing}",
            missing_preconditions=missing,
            duration_ms=(time.perf_counter() - t0) * 1000,
        )
    if dry_run:
        return StageResult(
            st.name,
            "dry_run",
            exit_code=EXIT_OK,
            detail=" ".join(st.command),
            duration_ms=(time.perf_counter() - t0) * 1000,
        )

    attempts = max(1, int(retries))
    last_error = ""
    for attempt in range(1, attempts + 1):
        try:
            proc = runner(st.command, capture_output=True, text=True)
            code = getattr(proc, "returncode", 0)
            if code not in (0, None):
                last_error = f"commande code {code}: {getattr(proc, 'stderr', '')[:400]}"
                if attempt < attempts:
                    if retry_delay:
                        sleep_fn(retry_delay * attempt)
                    continue
                return StageResult(
                    st.name, "command_failed", attempts=attempt, exit_code=EXIT_COMMAND,
                    detail=last_error, duration_ms=(time.perf_counter() - t0) * 1000,
                )
            break
        except Exception as exc:  # noqa: BLE001
            last_error = str(exc)
            if attempt < attempts:
                if retry_delay:
                    sleep_fn(retry_delay * attempt)
                continue
            return StageResult(
                st.name, "command_failed", attempts=attempt, exit_code=EXIT_COMMAND,
                detail=last_error, duration_ms=(time.perf_counter() - t0) * 1000,
            )

    artifact_report = validate_stage_artifacts(st)
    if not artifact_report["ok"]:
        detail = f"artefacts manquants: {artifact_report['missing']}"
        if artifact_report["contract_issues"]:
            detail += f" | contrats: {artifact_report['contract_issues']}"
        return StageResult(
            st.name,
            "artifact_failed",
            attempts=attempt,
            exit_code=EXIT_ARTIFACT,
            detail=detail,
            missing_artifacts=artifact_report["missing"],
            duration_ms=(time.perf_counter() - t0) * 1000,
        )
    return StageResult(
        st.name,
        "ok",
        attempts=attempt,
        exit_code=EXIT_OK,
        detail="stage terminé et artefacts validés",
        duration_ms=(time.perf_counter() - t0) * 1000,
    )


def run_pipeline(
    stages: list[str] | None = None,
    runner: Callable[..., Any] = subprocess.run,
    retries: int = 1,
    retry_delay: float = 0.0,
    dry_run: bool = False,
    stop_on_failure: bool = True,
) -> dict[str, Any]:
    names = list(stages or DEFAULT_ORDER)
    results: list[StageResult] = []
    t0 = time.perf_counter()
    failed = False
    for name in names:
        try:
            resolve_stage(name)
        except KeyError as exc:
            res = StageResult(name, "usage_error", exit_code=EXIT_USAGE, detail=str(exc))
            results.append(res)
            failed = True
            continue
        if failed and stop_on_failure:
            results.append(StageResult(name, "skipped", exit_code=EXIT_OK, detail="étape précédente en échec"))
            continue
        res = run_stage(name, runner=runner, retries=retries, retry_delay=retry_delay, dry_run=dry_run)
        results.append(res)
        if res.exit_code != EXIT_OK:
            failed = True
            if stop_on_failure:
                continue
    final_code = EXIT_OK
    for res in results:
        if res.exit_code != EXIT_OK and res.status != "skipped":
            final_code = res.exit_code
            break
    return {
        "ok": final_code == EXIT_OK,
        "exit_code": final_code,
        "duration_seconds": round(time.perf_counter() - t0, 2),
        "stages": [r.to_dict() for r in results],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Orchestrateur déterministe du pipeline backend")
    sub = ap.add_subparsers(dest="command", required=True)

    p_plan = sub.add_parser("plan", help="afficher l'ordre, les préconditions et artefacts")
    p_plan.add_argument("--stages", default=",".join(DEFAULT_ORDER))
    p_plan.add_argument("--with-deps", action="store_true")

    p_run = sub.add_parser("run", help="exécuter les étapes demandées")
    p_run.add_argument("--stages", default=",".join(DEFAULT_ORDER))
    p_run.add_argument("--with-deps", action="store_true")
    p_run.add_argument("--retries", type=int, default=1)
    p_run.add_argument("--retry-delay", type=float, default=2.0)
    p_run.add_argument("--dry-run", action="store_true")
    p_run.add_argument("--continue-on-error", action="store_true")
    p_run.add_argument("--report", default="")

    p_check = sub.add_parser("check", help="vérifier les préconditions/artefacts d'une étape")
    p_check.add_argument("stage")

    args = ap.parse_args(argv)
    if args.command == "plan":
        names = [s.strip() for s in args.stages.split(",") if s.strip()]
        try:
            plan = build_plan(names, with_deps=args.with_deps)
        except KeyError as exc:
            print(f"[pipeline] {exc}", file=sys.stderr)
            return EXIT_USAGE
        print(json.dumps({"stages": plan}, indent=2, ensure_ascii=False))
        return EXIT_OK

    if args.command == "check":
        try:
            st = resolve_stage(args.stage)
        except KeyError as exc:
            print(f"[pipeline] {exc}", file=sys.stderr)
            return EXIT_USAGE
        pre = check_preconditions(st)
        art = validate_stage_artifacts(st)
        print(json.dumps({"stage": st.name, "preconditions_ok": not pre,
                          "missing_preconditions": pre, "artifacts": art}, indent=2, ensure_ascii=False))
        return EXIT_OK if not pre and art["ok"] else (EXIT_PRECONDITION if pre else EXIT_ARTIFACT)

    if args.command == "run":
        names = [s.strip() for s in args.stages.split(",") if s.strip()]
        try:
            if args.with_deps:
                ordered = [p["name"] for p in build_plan(names, with_deps=True)]
            else:
                ordered = names
        except KeyError as exc:
            print(f"[pipeline] {exc}", file=sys.stderr)
            return EXIT_USAGE
        report = run_pipeline(
            ordered,
            retries=args.retries,
            retry_delay=args.retry_delay,
            dry_run=args.dry_run,
            stop_on_failure=not args.continue_on_error,
        )
        if args.report:
            contracts.write_json_atomic(Path(args.report), report)
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return int(report["exit_code"])
    return EXIT_USAGE


if __name__ == "__main__":
    raise SystemExit(main())
