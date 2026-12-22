#!/usr/bin/env python3
"""Hadoop Streaming reducer: daily per-machine min/max/mean + failure counts.

Input key: machine_id,date  (tab)  values: temperature,vibration,pression,panne
Output CSV (no header in Hadoop part files):
machine_id,date,rows,temp_min,temp_max,temp_mean,vib_min,vib_max,vib_mean,
pressure_min,pressure_max,pressure_mean,panne_count,panne_rate
"""
import sys


def emit(key: str, acc: dict) -> None:
    n = acc["n"]
    if n == 0:
        return
    machine_id, date = key.split(",", 1)
    print(
        ",".join(
            [
                machine_id,
                date,
                str(n),
                f"{acc['t_min']:.3f}",
                f"{acc['t_max']:.3f}",
                f"{acc['t_sum'] / n:.3f}",
                f"{acc['v_min']:.3f}",
                f"{acc['v_max']:.3f}",
                f"{acc['v_sum'] / n:.3f}",
                f"{acc['p_min']:.3f}",
                f"{acc['p_max']:.3f}",
                f"{acc['p_sum'] / n:.3f}",
                str(acc["panne"]),
                f"{acc['panne'] / n:.5f}",
            ]
        )
    )


def new_acc() -> dict:
    return {
        "n": 0,
        "t_min": float("inf"),
        "t_max": float("-inf"),
        "t_sum": 0.0,
        "v_min": float("inf"),
        "v_max": float("-inf"),
        "v_sum": 0.0,
        "p_min": float("inf"),
        "p_max": float("-inf"),
        "p_sum": 0.0,
        "panne": 0,
    }


def main() -> None:
    current_key = None
    acc = new_acc()
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line or "\t" not in line:
            continue
        key, value = line.split("\t", 1)
        if key != current_key:
            if current_key is not None:
                emit(current_key, acc)
            current_key = key
            acc = new_acc()
        parts = value.split(",")
        if len(parts) != 4:
            continue
        try:
            temp, vib, pres = float(parts[0]), float(parts[1]), float(parts[2])
            panne = int(parts[3])
        except ValueError:
            continue
        acc["n"] += 1
        acc["t_min"] = min(acc["t_min"], temp)
        acc["t_max"] = max(acc["t_max"], temp)
        acc["t_sum"] += temp
        acc["v_min"] = min(acc["v_min"], vib)
        acc["v_max"] = max(acc["v_max"], vib)
        acc["v_sum"] += vib
        acc["p_min"] = min(acc["p_min"], pres)
        acc["p_max"] = max(acc["p_max"], pres)
        acc["p_sum"] += pres
        acc["panne"] += panne
    if current_key is not None:
        emit(current_key, acc)


if __name__ == "__main__":
    main()
