#!/usr/bin/env python3
"""Crée les tables HBase (machine_state, alerts, predictions) via happybase/Thrift.

``ensure_tables`` is pure Python and accepts any happybase-compatible
connection (including test doubles), so table bootstrap is unit-testable
without a live HBase/Thrift server.
"""
from __future__ import annotations

import argparse
import sys
import time
from typing import Any, Callable, Iterable

TABLES = {
    "machine_state": {"cf": dict()},
    "alerts": {"cf": dict()},
    "predictions": {"cf": dict()},
}
DEFAULT_HOST = "hbase"
DEFAULT_PORT = 9090
DEFAULT_TIMEOUT_MS = 5000


def _decode(name: Any) -> str:
    if isinstance(name, (bytes, bytearray)):
        return bytes(name).decode("utf-8", errors="replace")
    return str(name)


def ensure_tables(
    connection: Any,
    tables: dict[str, dict[str, dict[str, Any]]] | None = None,
    desired: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Create missing HBase tables/families on an open connection.

    Returns ``{"existing": [...], "created": [...], "present": [...]}``.
    """
    spec = dict(tables or TABLES)
    if desired is not None:
        wanted = [str(n) for n in desired]
        missing_spec = [n for n in wanted if n not in spec]
        if missing_spec:
            raise KeyError(f"unknown HBase table(s): {missing_spec}")
        spec = {name: spec[name] for name in wanted}

    existing = {_decode(t) for t in connection.tables()}
    created: list[str] = []
    for name, families in spec.items():
        if name not in existing:
            connection.create_table(name, families)
            created.append(name)
    return {
        "existing": sorted(existing),
        "created": sorted(created),
        "present": sorted(existing | set(spec)),
    }


def preview_tables(connection: Any, names: Iterable[str], limit: int = 5) -> dict[str, int | None]:
    """Count a few rows per table; ``None`` marks a table that could not be read."""
    previews: dict[str, int | None] = {}
    for name in names:
        try:
            table = connection.table(name)
            previews[name] = sum(1 for _ in table.scan(limit=limit))
        except Exception:  # noqa: BLE001 - preview is best effort
            previews[name] = None
    return previews


def setup_hbase(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    list_tables: bool = False,
    connection_factory: Callable[..., Any] | None = None,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
    tables: dict[str, dict[str, dict[str, Any]]] | None = None,
    retries: int = 1,
    retry_delay: float = 0.0,
) -> dict[str, Any]:
    """Connect over Thrift, create missing tables and optionally preview them.

    ``retries``/``retry_delay`` permettent d'attendre que le serveur Thrift
    HBase soit prêt (son démarrage peut dépasser le simple test TCP du port).
    """
    if connection_factory is None:
        try:
            import happybase  # type: ignore
        except ImportError as exc:
            raise RuntimeError("happybase manquant : pip install happybase") from exc
        connection_factory = happybase.Connection
    attempts = max(1, int(retries))
    last_exc: Exception | None = None
    for attempt in range(attempts):
        connection = connection_factory(host, port=int(port), timeout=int(timeout_ms))
        closer = getattr(connection, "close", None)
        try:
            opener = getattr(connection, "open", None)
            if callable(opener):
                opener()
            result = ensure_tables(connection, tables=tables)
            result.update({"host": host, "port": int(port)})
            if list_tables:
                result["preview"] = preview_tables(connection, result["present"])
            return result
        except Exception as exc:  # noqa: BLE001 - Thrift peut être encore en démarrage
            last_exc = exc
            if attempt + 1 >= attempts:
                raise
            if retry_delay > 0:
                time.sleep(retry_delay)
        finally:
            if callable(closer):
                try:
                    closer()
                except Exception:  # noqa: BLE001 - close should not mask setup result
                    pass
    assert last_exc is not None
    raise last_exc


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Bootstrap HBase tables for the streaming job")
    ap.add_argument("--host", default=DEFAULT_HOST)
    ap.add_argument("--port", type=int, default=DEFAULT_PORT)
    ap.add_argument("--timeout-ms", type=int, default=DEFAULT_TIMEOUT_MS)
    ap.add_argument("--retries", type=int, default=1, help="tentatives de connexion Thrift")
    ap.add_argument("--retry-delay", type=float, default=0.0, help="délai entre tentatives (s)")
    ap.add_argument("--list", action="store_true")
    args = ap.parse_args(argv)
    try:
        result = setup_hbase(
            args.host,
            args.port,
            list_tables=args.list,
            timeout_ms=args.timeout_ms,
            retries=args.retries,
            retry_delay=args.retry_delay,
        )
    except Exception as exc:  # noqa: BLE001 - CLI reports actionable error code
        print(f"[hbase] ERREUR: {exc}", file=sys.stderr)
        return 2
    for name in result["created"]:
        print(f"[hbase] table créée: {name}")
    existing_only = sorted(set(result["existing"]) & set(TABLES))
    for name in existing_only:
        if name not in result["created"]:
            print(f"[hbase] table déjà présente: {name}")
    for name, count in (result.get("preview") or {}).items():
        detail = "aperçu indisponible" if count is None else f"{count}+ lignes (aperçu)"
        print(f"  {name}: {detail}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
