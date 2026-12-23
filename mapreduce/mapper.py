#!/usr/bin/env python3
"""Hadoop Streaming mapper: (machine_id, date) -> sensor values + panne.

Applies the same identifier/timestamp/range contract as pig/clean.pig so the
MapReduce statistics stay valid even if run directly on a malformed input.
Python 3.5 compatible (cluster streaming image).
"""
import math
import re
import sys

MACHINE_ID_RE = re.compile(r"^M[0-9]+$")
EVENT_TIME_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}")
BOUNDS = {
    "temperature": (-20.0, 200.0),
    "vibration": (0.0, 100.0),
    "pression": (0.0, 20.0),
}


def _in_range(value, name):
    low, high = BOUNDS[name]
    return math.isfinite(value) and low <= value <= high


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        parts = line.split(",")
        if len(parts) != 6:
            continue
        machine_id, event_time, temp_s, vib_s, pres_s, panne_s = parts
        if machine_id == "machine_id" or not MACHINE_ID_RE.match(machine_id):
            continue
        if len(event_time) < 19 or not EVENT_TIME_RE.match(event_time):
            continue
        try:
            temp = float(temp_s)
            vib = float(vib_s)
            pres = float(pres_s)
            panne = int(float(panne_s))
        except ValueError:
            continue
        if panne not in (0, 1):
            continue
        if not (_in_range(temp, "temperature")
                and _in_range(vib, "vibration")
                and _in_range(pres, "pression")):
            continue
        date = event_time[:10]
        print("%s,%s\t%.4f,%.4f,%.4f,%d" % (machine_id, date, temp, vib, pres, panne))


if __name__ == "__main__":
    main()
