#!/usr/bin/env python3
"""Crée les tables HBase (machine_state, alerts, predictions) via happybase/Thrift."""
from __future__ import annotations

import argparse
import sys

TABLES = {
    "machine_state": {"cf": dict()},
    "alerts": {"cf": dict()},
    "predictions": {"cf": dict()},
}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="hbase")
    ap.add_argument("--port", type=int, default=9090)
    ap.add_argument("--list", action="store_true")
    args = ap.parse_args()
    try:
        import happybase  # type: ignore
    except ImportError:
        print("happybase manquant : pip install happybase", file=sys.stderr)
        return 2
    conn = happybase.Connection(args.host, port=args.port, timeout=5000)
    conn.open()
    existing = set(t.decode() if isinstance(t, bytes) else t for t in conn.tables())
    for name, families in TABLES.items():
        if name not in existing:
            conn.create_table(name, families)
            print(f"[hbase] table créée: {name}")
        else:
            print(f"[hbase] table déjà présente: {name}")
    if args.list:
        for t in sorted(existing | set(TABLES)):
            try:
                table = conn.table(t)
                print(f"  {t}: {sum(1 for _ in table.scan(limit=5))}+ lignes (aperçu)")
            except Exception:
                pass
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
