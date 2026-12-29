"""Export the gold tables from Databricks SQL to JSON files for the live page.

GitHub Actions runs this script. It calls the Databricks SQL Statement Execution API, so the
connection starts from GitHub, not from Databricks. Free Edition may block outbound calls from
Databricks, but inbound calls to its SQL warehouse work.

Environment variables (stored as GitHub secrets):
    DATABRICKS_HOST          e.g. https://dbc-xxxx.cloud.databricks.com
    DATABRICKS_TOKEN         a personal access token
    DATABRICKS_WAREHOUSE_ID  the id at the end of the SQL warehouse HTTP path
    GOLD_SCHEMA              e.g. workspace.earthquake (optional)

Usage:
    python scripts/export_gold.py --out site/data

Nothing is written unless every table exports, so a failed run leaves the last good page in place.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

TABLES = [
    "gold_daily_summary",
    "gold_region_summary",
    "gold_magnitude_summary",
    "gold_events_last_30_days",
    "gold_pipeline_health",
]
TERMINAL_STATES = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
SCHEMA_PATTERN = re.compile(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")


class ExportError(RuntimeError):
    pass


def convert(value, type_name):
    """The API returns every value as text. Turn numbers and booleans back into real types."""
    if value is None:
        return None
    kind = (type_name or "STRING").upper()
    try:
        if kind in {"BYTE", "SHORT", "INT", "LONG"}:
            return int(value)
        if kind in {"FLOAT", "DOUBLE", "DECIMAL"}:
            return float(value)
        if kind == "BOOLEAN":
            return value.lower() == "true"
    except ValueError:
        return value
    return value


def rows_from_result(statement: dict) -> list:
    manifest = statement.get("manifest") or {}
    columns = (manifest.get("schema") or {}).get("columns") or []
    names = [c["name"] for c in columns]
    types = [c.get("type_name", "STRING") for c in columns]
    data = (statement.get("result") or {}).get("data_array") or []
    return [{name: convert(value, kind) for name, kind, value in zip(names, types, row)} for row in data]


def execute(session, host: str, token: str, warehouse_id: str, sql: str,
            *, sleep=time.sleep, max_polls: int = 60) -> dict:
    """Run one SQL statement and wait for it to finish. Returns the finished statement."""
    headers = {"Authorization": f"Bearer {token}"}
    body = {
        "statement": sql,
        "warehouse_id": warehouse_id,
        "wait_timeout": "30s",
        "on_wait_timeout": "CONTINUE",
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
    }
    resp = session.post(f"{host}/api/2.0/sql/statements", json=body, headers=headers, timeout=60)
    resp.raise_for_status()
    statement = resp.json()

    for _ in range(max_polls):
        state = statement["status"]["state"]
        if state == "SUCCEEDED":
            return statement
        if state in TERMINAL_STATES:
            message = (statement["status"].get("error") or {}).get("message", "no message")
            raise ExportError(f"{sql!r} ended as {state}: {message}")
        sleep(2)
        resp = session.get(f"{host}/api/2.0/sql/statements/{statement['statement_id']}",
                           headers=headers, timeout=60)
        resp.raise_for_status()
        statement = resp.json()
    raise ExportError(f"{sql!r} did not finish after {max_polls} checks")


def export_all(session, host: str, token: str, warehouse_id: str, schema: str, out_dir: Path,
               *, now: datetime | None = None, sleep=time.sleep) -> dict:
    if not SCHEMA_PATTERN.match(schema):
        raise ExportError(f"GOLD_SCHEMA must look like catalog.schema, got {schema!r}")
    if not host.startswith("https://"):
        raise ExportError("DATABRICKS_HOST must start with https://")
    host = host.rstrip("/")

    results = {}
    for table in TABLES:
        statement = execute(session, host, token, warehouse_id,
                            f"SELECT * FROM {schema}.{table}", sleep=sleep)
        results[table] = rows_from_result(statement)

    # Write only after every table succeeded, so the page never mixes old and new data.
    out_dir.mkdir(parents=True, exist_ok=True)
    for table, rows in results.items():
        (out_dir / f"{table}.json").write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
    meta = {
        "generated_at": (now or datetime.now(timezone.utc)).isoformat(timespec="seconds"),
        "source_schema": schema,
        "rows": {table: len(rows) for table, rows in results.items()},
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Export gold tables to JSON for the live page")
    parser.add_argument("--out", default="site/data", help="folder to write the JSON files into")
    args = parser.parse_args(argv)

    try:
        host = os.environ["DATABRICKS_HOST"]
        token = os.environ["DATABRICKS_TOKEN"]
        warehouse_id = os.environ["DATABRICKS_WAREHOUSE_ID"]
    except KeyError as missing:
        print(f"Missing environment variable {missing}. Add it as a repository secret.", file=sys.stderr)
        return 2
    schema = os.environ.get("GOLD_SCHEMA", "workspace.earthquake")

    try:
        meta = export_all(requests.Session(), host, token, warehouse_id, schema, Path(args.out))
    except (ExportError, requests.RequestException) as exc:
        print(f"Export failed, the live page keeps its last good data: {exc}", file=sys.stderr)
        return 1
    print(f"Exported {sum(meta['rows'].values())} rows from {len(TABLES)} tables at {meta['generated_at']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
