#!/usr/bin/env python3
"""Compare the append-only journal with kraken_eu.feed_events."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.parse
import urllib.request
import datetime as dt
from pathlib import Path


def journal_summary(path: Path) -> dict:
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        ["cargo", "run", "--quiet", "-p", "kraken-journal", "--bin", "journal-summary", "--", str(path)],
        cwd=root,
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "journal-summary failed")
    return json.loads(result.stdout)


def clickhouse_query(sql: str) -> str:
    host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
    port = os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")
    database = os.environ.get("CLICKHOUSE_DATABASE", "kraken_eu")
    query = f"{sql} FORMAT JSONEachRow"
    url = f"http://{host}:{port}/?{urllib.parse.urlencode({'database': database})}"
    request = urllib.request.Request(url, data=query.encode(), method="POST")
    user = os.environ.get("CLICKHOUSE_USER")
    password = os.environ.get("CLICKHOUSE_PASSWORD")
    if user is not None:
        import base64

        token = base64.b64encode(f"{user}:{password or ''}".encode()).decode()
        request.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(request, timeout=15) as response:
        return response.read().decode()


def _rows(rows: str) -> list[dict]:
    return [json.loads(line) for line in rows.splitlines() if line.strip()]


def clickhouse_summary() -> dict:
    # FINAL is required for correctness while ReplacingMergeTree background
    # merges are pending. It is harmless on legacy MergeTree installations.
    rows = clickhouse_query(
        "SELECT count() AS count, min(sequence) AS min_sequence, "
        "max(sequence) AS max_sequence FROM feed_events FINAL "
        "WHERE event_id LIKE 'journal-seq-%' AND event != 'live_validation'"
    )
    totals = _rows(rows)[0]
    grouped = clickhouse_query(
        "SELECT event, count() AS count FROM feed_events FINAL "
        "WHERE event_id LIKE 'journal-seq-%' AND event != 'live_validation' "
        "GROUP BY event ORDER BY event"
    )
    event_counts = {row["event"]: int(row["count"]) for row in _rows(grouped)}
    grouped = clickhouse_query(
        "SELECT symbol, count() AS count FROM feed_events FINAL "
        "WHERE event_id LIKE 'journal-seq-%' AND event != 'live_validation' "
        "GROUP BY symbol ORDER BY symbol"
    )
    symbol_counts = {row["symbol"]: int(row["count"]) for row in _rows(grouped)}
    # This is deliberately a raw-table diagnostic: FINAL would hide the
    # duplicate sequence values that must be called out during migration.
    collisions = clickhouse_query(
        "SELECT sequence, count() AS count FROM feed_events "
        "GROUP BY sequence HAVING count() > 1 ORDER BY sequence"
    )
    sequence_collisions = {
        str(row["sequence"]): int(row["count"]) for row in _rows(collisions)
    }
    total = totals
    return {
        "count": int(total["count"]),
        "min_sequence": int(total["min_sequence"]) if total["min_sequence"] is not None else None,
        "max_sequence": int(total["max_sequence"]) if total["max_sequence"] is not None else None,
        "event_counts": event_counts,
        "symbol_counts": symbol_counts,
        "raw_sequence_collisions": sequence_collisions,
        "deduplication": "feed_events counts/groupings use FINAL",
        "historical_sequence_collisions": (
            "Historical reset/duplicate sequence identities may remain; "
            "raw collisions are reported separately."
        ),
    }


def compare(left: dict, right: dict) -> list[str]:
    failures = []
    for key in ("count", "min_sequence", "max_sequence", "event_counts", "symbol_counts"):
        if left[key] != right[key]:
            failures.append(f"{key}: journal={left[key]!r} clickhouse={right[key]!r}")
    return failures


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("journal", type=Path)
    parser.add_argument("--json", action="store_true", help="emit machine-readable output")
    args = parser.parse_args()

    try:
        journal = journal_summary(args.journal)
        clickhouse = clickhouse_summary()
    except Exception as error:  # operational tool: retain actionable context
        print(f"reconciliation failed: {error}", file=sys.stderr)
        return 2

    failures = compare(journal, clickhouse)
    result = {"journal": journal, "clickhouse": clickhouse, "match": not failures, "differences": failures}
    result["observed_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    if args.json:
        print(json.dumps(result, sort_keys=True))
    else:
        print(json.dumps(result, indent=2, sort_keys=True))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
