#!/usr/bin/env python3
"""Safely migrate kraken_eu.feed_events to a ReplacingMergeTree table.

The tool inspects the existing table even in its default dry-run mode.  It
never removes the old table: an applied swap renames it to a timestamped
backup, which is intentionally retained for operator-managed cleanup.
"""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import os
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Iterable, Sequence


DATABASE_DEFAULT = "kraken_eu"
TABLE_NAME = "feed_events"
DEFAULT_HTTP_PORT = 8123
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_EXECUTION_SECONDS = 120
MAX_TIMEOUT_SECONDS = 300.0
MAX_EXECUTION_SECONDS = 300


class MigrationError(RuntimeError):
    """An expected, fail-closed migration error."""


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    default_kind: str
    default_expression: str
    position: int


@dataclass(frozen=True)
class Plan:
    replacement: str
    backup: str
    source_engine: str
    source_columns: tuple[Column, ...]
    statements: tuple[str, ...]


def quote_identifier(value: str) -> str:
    """Quote a ClickHouse identifier without accepting SQL syntax."""
    return "`" + value.replace("`", "``") + "`"


def quote_literal(value: str) -> str:
    """Quote a ClickHouse string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def table_ref(database: str, table: str) -> str:
    return f"{quote_identifier(database)}.{quote_identifier(table)}"


def select_statement(sql: str, max_execution_seconds: int) -> str:
    return (
        f"{sql} SETTINGS max_execution_time = {max_execution_seconds} "
        "FORMAT JSONEachRow"
    )


def parse_timeout(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("timeout must be a number") from exc
    if parsed <= 0 or parsed > MAX_TIMEOUT_SECONDS:
        raise argparse.ArgumentTypeError(
            f"timeout must be greater than zero and at most {MAX_TIMEOUT_SECONDS:g} seconds"
        )
    return parsed


def parse_execution_seconds(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("max execution time must be an integer") from exc
    if parsed <= 0 or parsed > MAX_EXECUTION_SECONDS:
        raise argparse.ArgumentTypeError(
            f"max execution time must be between 1 and {MAX_EXECUTION_SECONDS} seconds"
        )
    return parsed


def env_or_arg(value: str | None, env_name: str, default: str) -> str:
    if value is not None:
        return value
    return os.environ.get(env_name, default)


def validate_host(host: str) -> str:
    # A host containing URL syntax can accidentally expose credentials or alter
    # the endpoint.  IPv6 literals are allowed and bracketed only for the URL.
    if not host or any(char in host for char in "/?#@"):
        raise MigrationError("CLICKHOUSE_HOST must be a host name or IP address")
    return host


def host_for_url(host: str) -> str:
    if ":" in host and not host.startswith("["):
        return f"[{host}]"
    return host


class ClickHouseHTTP:
    def __init__(
        self,
        *,
        host: str,
        port: int,
        database: str,
        timeout: float,
        max_execution_seconds: int,
    ) -> None:
        self.host = validate_host(host)
        self.port = port
        self.database = database
        self.timeout = timeout
        self.max_execution_seconds = max_execution_seconds
        self.scheme = os.environ.get("CLICKHOUSE_SCHEME", "http").lower()
        if self.scheme not in {"http", "https"}:
            raise MigrationError("CLICKHOUSE_SCHEME must be http or https")
        self.user = os.environ.get("CLICKHOUSE_USER")
        self.password = os.environ.get("CLICKHOUSE_PASSWORD")
        if self.password is not None and self.user is None:
            raise MigrationError("CLICKHOUSE_PASSWORD requires CLICKHOUSE_USER")
        self.ssl_context = None
        if self.scheme == "https":
            ca_file = os.environ.get("CLICKHOUSE_CA_FILE")
            self.ssl_context = ssl.create_default_context(cafile=ca_file)

    def execute(self, sql: str, *, rows: bool) -> list[dict[str, Any]]:
        params = {
            "database": self.database,
            "max_execution_time": str(self.max_execution_seconds),
        }
        url = (
            f"{self.scheme}://{host_for_url(self.host)}:{self.port}/?"
            f"{urllib.parse.urlencode(params)}"
        )
        request = urllib.request.Request(
            url,
            data=sql.encode("utf-8"),
            method="POST",
            headers={"Content-Type": "text/plain; charset=utf-8"},
        )
        if self.user is not None:
            token = base64.b64encode(
                f"{self.user}:{self.password or ''}".encode("utf-8")
            ).decode("ascii")
            request.add_header("Authorization", f"Basic {token}")
        try:
            with urllib.request.urlopen(
                request, timeout=self.timeout, context=self.ssl_context
            ) as response:
                payload = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            # Do not print the server response: it can contain query text or
            # deployment-specific values that do not belong in an operator log.
            raise MigrationError(f"ClickHouse HTTP request failed with status {exc.code}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise MigrationError(f"ClickHouse HTTP request failed: {exc.reason if isinstance(exc, urllib.error.URLError) else type(exc).__name__}") from exc

        if not rows:
            return []
        parsed: list[dict[str, Any]] = []
        for line in payload.splitlines():
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except json.JSONDecodeError as exc:
                raise MigrationError("ClickHouse returned invalid JSONEachRow data") from exc
            if not isinstance(item, dict):
                raise MigrationError("ClickHouse returned a non-object JSONEachRow row")
            parsed.append(item)
        return parsed


def require_one_row(rows: Sequence[dict[str, Any]], description: str) -> dict[str, Any]:
    if len(rows) != 1:
        raise MigrationError(f"expected one row for {description}, received {len(rows)}")
    return rows[0]


def count_value(rows: Sequence[dict[str, Any]], description: str) -> int:
    row = require_one_row(rows, description)
    value = row.get("row_count")
    try:
        count = int(value)
    except (TypeError, ValueError) as exc:
        raise MigrationError(f"invalid count returned for {description}") from exc
    if count < 0:
        raise MigrationError(f"negative count returned for {description}")
    return count
def count_field(row: dict[str, Any], field: str, description: str) -> int:
    value = row.get(field)
    try:
        count = int(value)
    except (TypeError, ValueError) as exc:
        raise MigrationError(f"invalid {field} returned for {description}") from exc
    if count < 0:
        raise MigrationError(f"negative {field} returned for {description}")
    return count


def event_id_expression(columns: Sequence[Column]) -> str:
    names = {column.name for column in columns}
    if "event_id" in names:
        # Selecting event_id also evaluates a historical DEFAULT/ALIAS column,
        # so the cardinality check matches the values copied to the replacement.
        return quote_identifier("event_id")
    if "sequence" in names:
        return "concat('journal-seq-', toString(`sequence`))"
    raise MigrationError("source has neither event_id nor sequence for deterministic identity")




def inspect_source(client: ClickHouseHTTP, database: str) -> tuple[str, tuple[Column, ...]]:
    source = table_ref(database, TABLE_NAME)
    engine_sql = select_statement(
        "SELECT engine FROM system.tables "
        f"WHERE database = {quote_literal(database)} "
        f"AND name = {quote_literal(TABLE_NAME)}",
        client.max_execution_seconds,
    )
    engine_rows = client.execute(engine_sql, rows=True)
    if not engine_rows:
        raise MigrationError(f"source table {source} does not exist")
    engine = str(require_one_row(engine_rows, "source engine").get("engine", ""))
    if engine != "MergeTree":
        raise MigrationError(
            f"refusing source table {source}: engine is {engine!r}, expected MergeTree"
        )

    columns_sql = select_statement(
        "SELECT name, type, default_kind, default_expression, position "
        "FROM system.columns "
        f"WHERE database = {quote_literal(database)} "
        f"AND table = {quote_literal(TABLE_NAME)} "
        "ORDER BY position",
        client.max_execution_seconds,
    )
    rows = client.execute(columns_sql, rows=True)
    columns: list[Column] = []
    for row in rows:
        name = str(row.get("name", ""))
        column_type = str(row.get("type", ""))
        if not name or not column_type:
            raise MigrationError("system.columns returned an incomplete source column")
        try:
            position = int(row.get("position", 0))
        except (TypeError, ValueError) as exc:
            raise MigrationError(f"invalid position for source column {name!r}") from exc
        columns.append(
            Column(
                name=name,
                type=column_type,
                default_kind=str(row.get("default_kind") or ""),
                default_expression=str(row.get("default_expression") or ""),
                position=position,
            )
        )
    if not columns:
        raise MigrationError(f"source table {source} has no columns")
    names = [column.name for column in columns]
    if len(names) != len(set(names)):
        raise MigrationError("system.columns returned duplicate source column names")
    return engine, tuple(columns)


def render_column(column: Column) -> str:
    definition = f"{quote_identifier(column.name)} {column.type}"
    # event_id is deliberately made a regular insertable column in the
    # replacement.  This also handles an old DEFAULT/ALIAS/MATERIALIZED event_id
    # while copying the value selected from the source table.
    if column.name == "event_id":
        return definition
    if column.default_kind:
        if not column.default_expression:
            raise MigrationError(
                f"source column {column.name!r} has {column.default_kind} without an expression"
            )
        definition += f" {column.default_kind} {column.default_expression}"
    return definition


def make_names() -> tuple[str, str]:
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    suffix = f"{stamp}_{os.getpid()}"
    return f"feed_events_replacing_{suffix}", f"feed_events_backup_{suffix}"


def build_plan(
    *,
    database: str,
    columns: tuple[Column, ...],
    source_engine: str,
    replacement: str,
    backup: str,
    max_execution_seconds: int,
    swap: bool,
) -> Plan:
    source = table_ref(database, TABLE_NAME)
    destination = table_ref(database, replacement)
    backup_ref = table_ref(database, backup)
    has_event_id = any(column.name == "event_id" for column in columns)
    identity_expression = event_id_expression(columns)

    destination_columns = [render_column(column) for column in columns]
    insert_names = [column.name for column in columns]
    select_names = [quote_identifier(column.name) for column in columns]
    if not has_event_id:
        destination_columns.append("`event_id` String")
        insert_names.append("event_id")
        select_names.append(f"{identity_expression} AS `event_id`")

    create_sql = (
        f"CREATE TABLE {destination} (\n    "
        + ",\n    ".join(destination_columns)
        + "\n) ENGINE = ReplacingMergeTree() ORDER BY (`event_id`)"
    )
    insert_sql = (
        f"INSERT INTO {destination} ("
        + ", ".join(quote_identifier(name) for name in insert_names)
        + ") SELECT "
        + ", ".join(select_names)
        + f" FROM {source} SETTINGS max_execution_time = {max_execution_seconds}"
    )
    source_count_sql = select_statement(
        f"SELECT count() AS row_count, uniqExact({identity_expression}) AS unique_event_ids "
        f"FROM {source}",
        max_execution_seconds,
    )

    destination_count_sql = select_statement(
        f"SELECT count() AS row_count FROM {destination}", max_execution_seconds
    )
    destination_final_sql = select_statement(
        f"SELECT count() AS row_count, uniqExact(`event_id`) AS unique_event_ids "
        f"FROM {destination} FINAL",
        max_execution_seconds,
    )
    statements = [create_sql, insert_sql, source_count_sql, destination_count_sql, destination_final_sql]
    if swap:
        statements.append(
            f"RENAME TABLE {source} TO {backup_ref}, {destination} TO {source}"
        )
        statements.append(
            select_statement(
                f"SELECT count() AS row_count FROM {source} FINAL", max_execution_seconds
            )
        )
        statements.append(
            select_statement(
                f"SELECT count() AS row_count FROM {backup_ref}", max_execution_seconds
            )
        )
    return Plan(
        replacement=replacement,
        backup=backup,
        source_engine=source_engine,
        source_columns=columns,
        statements=tuple(statements),
    )


def print_plan(plan: Plan, *, apply: bool, swap: bool) -> None:
    mode = "apply" if apply else "dry-run"
    print(f"ClickHouse feed_events migration ({mode}; swap={'yes' if swap else 'no'})")
    print(f"source engine: {plan.source_engine}")
    print(f"replacement table: {plan.replacement}")
    print(f"backup table (retained): {plan.backup}")
    print("planned SQL (credentials are sent only in the HTTP Authorization header):")
    for index, statement in enumerate(plan.statements, start=1):
        print(f"-- {index}")
        print(statement.rstrip(";") + ";")


def existing_names(client: ClickHouseHTTP, database: str, names: Iterable[str]) -> set[str]:
    values = list(names)
    names_sql = ", ".join(quote_literal(name) for name in values)
    sql = select_statement(
        "SELECT name FROM system.tables "
        f"WHERE database = {quote_literal(database)} AND name IN ({names_sql})",
        client.max_execution_seconds,
    )
    return {str(row.get("name")) for row in client.execute(sql, rows=True)}


def run_apply(
    client: ClickHouseHTTP,
    plan: Plan,
    *,
    database: str,
    swap: bool,
) -> None:
    source = table_ref(database, TABLE_NAME)
    destination = table_ref(database, plan.replacement)
    backup = table_ref(database, plan.backup)
    source_count_sql, destination_count_sql, destination_final_sql = plan.statements[2:5]
    source_row = require_one_row(
        client.execute(source_count_sql, rows=True), "source count"
    )
    baseline = count_value([source_row], "source count")
    source_unique_ids = count_field(
        source_row, "unique_event_ids", "source deterministic event_id count"
    )
    client.execute(plan.statements[0], rows=False)
    client.execute(plan.statements[1], rows=False)
    copied = count_value(
        client.execute(destination_count_sql, rows=True), "replacement count"
    )
    final_rows = require_one_row(
        client.execute(destination_final_sql, rows=True), "replacement FINAL count"
    )
    deduplicated = count_value(
        [{"row_count": final_rows.get("row_count")}], "replacement FINAL count"
    )
    unique_ids = count_field(
        final_rows, "unique_event_ids", "replacement FINAL unique event_id count"
    )

    if source_unique_ids > baseline:
        raise MigrationError(
            "verification failed: source deterministic event_id cardinality exceeds "
            f"raw rows (raw={baseline}, unique_event_ids={source_unique_ids}); "
            f"leaving {destination} in place and {source} untouched"
        )
    if copied > baseline:
        raise MigrationError(
            "verification failed: replacement has more raw rows than the source "
            f"(source={baseline}, replacement={copied}); "
            f"leaving {destination} in place and {source} untouched"
        )
    if deduplicated > copied or unique_ids != deduplicated:
        raise MigrationError(
            "verification failed: replacement FINAL deduplication counts are inconsistent; "
            f"raw={copied}, final={deduplicated}, unique_event_ids={unique_ids}"
        )
    if source_unique_ids != deduplicated:
        raise MigrationError(
            "verification failed: replacement is missing deterministic event_id rows; "
            f"source unique_event_ids={source_unique_ids}, replacement FINAL={deduplicated}"
        )

    collision_rows = baseline - source_unique_ids
    print(
        f"verified copy: source rows={baseline}, source unique event_id values={source_unique_ids}, "
        f"replacement rows={copied}, replacement FINAL rows={deduplicated}, "
        f"unique event_id values={unique_ids}"
    )
    print(
        f"historical event_id collision rows: {collision_rows} "
        "(source raw rows beyond deterministic event_id cardinality)"
    )

    if not swap:
        print(f"copy complete; source remains {source} and replacement remains {destination}")
        return

    client.execute(plan.statements[5], rows=False)
    active_count = count_value(client.execute(plan.statements[6], rows=True), "active FINAL count")
    backup_count = count_value(client.execute(plan.statements[7], rows=True), "backup count")
    if active_count != deduplicated or backup_count != baseline:
        raise MigrationError(
            "post-swap verification failed; active and backup tables were not both preserved "
            f"(active FINAL={active_count}, expected FINAL={deduplicated}, "
            f"backup={backup_count}, expected backup={baseline})"
        )
    print(f"swap complete: active table is {source}; retained backup is {backup}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Migrate the legacy MergeTree feed_events table safely."
    )
    parser.add_argument("--apply", action="store_true", help="execute CREATE/INSERT (dry-run is default)")
    parser.add_argument(
        "--swap",
        action="store_true",
        help="with --apply, rename the old table to a retained backup and activate the replacement",
    )
    parser.add_argument("--host", help="ClickHouse HTTP host (default: CLICKHOUSE_HOST or 127.0.0.1)")
    parser.add_argument("--port", type=int, help="ClickHouse HTTP port (default: CLICKHOUSE_HTTP_PORT or 8123)")
    parser.add_argument("--database", help="database (default: CLICKHOUSE_DATABASE or kraken_eu)")
    parser.add_argument(
        "--timeout",
        type=parse_timeout,
        default=None,
        help="HTTP timeout in seconds, bounded to 300 (default: CLICKHOUSE_TIMEOUT_SECONDS or 30)",
    )
    parser.add_argument(
        "--max-execution-seconds",
        type=parse_execution_seconds,
        default=None,
        help="ClickHouse query execution limit, bounded to 300 (default: CLICKHOUSE_MAX_EXECUTION_SECONDS or 120)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.swap and not args.apply:
        parser.error("--swap requires --apply")

    try:
        host = env_or_arg(args.host, "CLICKHOUSE_HOST", "127.0.0.1")
        port = int(env_or_arg(str(args.port) if args.port is not None else None, "CLICKHOUSE_HTTP_PORT", str(DEFAULT_HTTP_PORT)))
        if port < 1 or port > 65535:
            raise MigrationError("ClickHouse HTTP port must be between 1 and 65535")
        database = env_or_arg(args.database, "CLICKHOUSE_DATABASE", DATABASE_DEFAULT)
        timeout = args.timeout
        if timeout is None:
            timeout = parse_timeout(os.environ.get("CLICKHOUSE_TIMEOUT_SECONDS", str(DEFAULT_TIMEOUT_SECONDS)))
        max_execution = args.max_execution_seconds
        if max_execution is None:
            max_execution = parse_execution_seconds(
                os.environ.get("CLICKHOUSE_MAX_EXECUTION_SECONDS", str(DEFAULT_MAX_EXECUTION_SECONDS))
            )

        client = ClickHouseHTTP(
            host=host,
            port=port,
            database=database,
            timeout=timeout,
            max_execution_seconds=max_execution,
        )
        source_engine, columns = inspect_source(client, database)
        replacement, backup = make_names()
        collisions = existing_names(client, database, (replacement, backup))
        if collisions:
            raise MigrationError(
                "refusing to use already-existing migration table name(s): "
                + ", ".join(sorted(collisions))
            )
        plan = build_plan(
            database=database,
            columns=columns,
            source_engine=source_engine,
            replacement=replacement,
            backup=backup,
            max_execution_seconds=max_execution,
            swap=args.swap,
        )
        print_plan(plan, apply=args.apply, swap=args.swap)
        if args.apply:
            run_apply(client, plan, database=database, swap=args.swap)
        else:
            print("dry-run only: no CREATE, INSERT, or RENAME was executed")
        return 0
    except (MigrationError, ValueError) as exc:
        print(f"migration refused: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("migration interrupted; no cleanup was attempted", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
