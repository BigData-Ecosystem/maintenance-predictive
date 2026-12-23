#!/usr/bin/env python3
"""Hadoop Streaming mapper: (machine_id, date) -> sensor values + panne."""
import sys


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        parts = line.split(",")
        if len(parts) != 6:
            continue
        machine_id, event_time, temp_s, vib_s, pres_s, panne_s = parts
        if machine_id == "machine_id" or not machine_id or len(event_time) < 10:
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
        date = event_time[:10]
        print("%s,%s\t%.4f,%.4f,%.4f,%d" % (machine_id, date, temp, vib, pres, panne))


if __name__ == "__main__":
    main()
