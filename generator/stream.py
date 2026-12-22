#!/usr/bin/env python3
"""Live-stream emitter: writes small CSV files atomically, only when complete.

Files are created as `<name>.tmp` then renamed to `<name>.csv` to mimic the
"fichiers déposés en continu, déplacés seulement une fois complets" mode.

A demo scenario can drive a target machine into progressive degradation then
failure so the Spark Structured Streaming job raises alerts and predictions.
"""
from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path

import numpy as np
import pandas as pd

SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Émetteur de flux CSV en direct")
    p.add_argument("--output", default="data/stream")
    p.add_argument("--machines", type=int, default=5)
    p.add_argument("--steps", type=int, default=120)
    p.add_argument("--batch-seconds", type=float, default=0.5,
                   help="intervalle réel entre deux lots (secondes)")
    p.add_argument("--sim-step-seconds", type=int, default=10,
                   help="temps simulé entre deux lots (secondes)")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--target-machine", default="M001")
    p.add_argument("--ramp-start-step", type=int, default=10)
    p.add_argument("--failure-step", type=int, default=32)
    p.add_argument("--late-every", type=int, default=15,
                   help="injecte une mesure ancienne (retard > watermark) tous N lots")
    p.add_argument("--metadata", default="")
    return p.parse_args()


def atomic_write_csv(df: pd.DataFrame, path: Path) -> None:
    tmp = path.with_suffix(".csv.tmp")
    df.to_csv(tmp, index=False, columns=SCHEMA, float_format="%.3f")
    tmp.replace(path)


def main() -> int:
    args = parse_args()
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(args.seed)

    machine_ids = [f"M{i + 1:03d}" for i in range(args.machines)]
    if args.target_machine not in machine_ids:
        machine_ids[0] = args.target_machine
    baselines = {
        m: {
            "temp": 60.0 + rng.normal(0, 2.0),
            "vib": 2.0 + rng.normal(0, 0.1),
            "pres": 5.0 + rng.normal(0, 0.1),
        }
        for m in machine_ids
    }

    start = pd.Timestamp.now().floor("s")
    emitted = 0
    rows_written = 0
    timeline = []

    for step in range(args.steps):
        sim_time = start + pd.Timedelta(seconds=step * args.sim_step_seconds)
        records = []
        target_state = "normal"
        for mid in machine_ids:
            b = baselines[mid]
            temp = b["temp"] + rng.normal(0, 1.0)
            vib = b["vib"] + rng.normal(0, 0.07)
            pres = b["pres"] + rng.normal(0, 0.05)
            panne = 0
            state = "normal"
            is_target = mid == args.target_machine
            if mid == args.target_machine:
                if args.ramp_start_step <= step < args.failure_step:
                    p = (step - args.ramp_start_step) / max(args.failure_step - args.ramp_start_step, 1)
                    smooth = p * p * (3 - 2 * p)
                    temp += 30.0 * smooth
                    vib += 6.0 * smooth
                    pres -= 2.0 * smooth
                    state = "ramp"
                elif step >= args.failure_step:
                    temp += 31.0
                    vib += 6.2
                    pres -= 2.05
                    panne = 1
                    state = "failure"
            if is_target:
                target_state = state
            records.append(
                {
                    "machine_id": mid,
                    "event_time": sim_time.strftime("%Y-%m-%d %H:%M:%S"),
                    "temperature": round(float(temp), 2),
                    "vibration": round(max(float(vib), 0.0), 3),
                    "pression": round(max(float(pres), 0.3), 3),
                    "panne": panne,
                }
            )

        df = pd.DataFrame(records)

        # duplicate one record occasionally
        if step % 7 == 0:
            df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
        # missing sensor cell occasionally
        if step % 11 == 0 and len(df):
            df.loc[df.index[-1], "temperature"] = np.nan
        # late event: old event_time arriving now (more than 10-min watermark)
        if args.late_every and step > 0 and step % args.late_every == 0:
            late_time = (sim_time - pd.Timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
            df = pd.concat(
                [
                    df,
                    pd.DataFrame(
                        [
                            {
                                "machine_id": machine_ids[-1],
                                "event_time": late_time,
                                "temperature": 61.0,
                                "vibration": 2.0,
                                "pression": 5.0,
                                "panne": 0,
                            }
                        ]
                    ),
                ],
                ignore_index=True,
            )

        filename = out / f"stream_{step:04d}_{sim_time.strftime('%Y%m%d%H%M%S')}.csv"
        atomic_write_csv(df, filename)
        emitted += 1
        rows_written += len(df)
        timeline.append({"step": step, "file": filename.name, "target_state": target_state})
        if step >= args.ramp_start_step and step <= args.failure_step + 3:
            print(f"[stream] step={step:03d} file={filename.name} target={args.target_machine} state={target_state} "
                  f"temp={df.loc[df.machine_id == args.target_machine, 'temperature'].iloc[0]:.1f}")
        if args.batch_seconds > 0:
            time.sleep(args.batch_seconds)

    meta = {
        "files": emitted,
        "rows": rows_written,
        "machines": args.machines,
        "target_machine": args.target_machine,
        "ramp_start_step": args.ramp_start_step,
        "failure_step": args.failure_step,
        "output": str(out),
        "timeline": timeline,
    }
    if args.metadata:
        Path(args.metadata).parent.mkdir(parents=True, exist_ok=True)
        Path(args.metadata).write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"[stream] terminé: {emitted} fichiers, {rows_written} lignes -> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
