"""Tables that TimescaleDB splits by time."""

from collections.abc import Collection
from datetime import timedelta
from typing import Any

from psycopg import AsyncConnection

from pymarten.partitioning import ContinuousAggregate, Hypertable
from pymarten.schema.snapshot import TEMPORARY

EXTENSION = "timescaledb"


async def existing(connection: AsyncConnection[Any], schema: str) -> tuple[Collection[str], Collection[str]]:
    """The hypertables of a schema, and the views with their aggregates."""
    names = (
        "select hypertable_name::text from timescaledb_information.hypertables where hypertable_schema = %s",
        "select view_name::text from timescaledb_information.continuous_aggregates where view_schema = %s",
    )
    found = [{name for (name,) in await (await connection.execute(query, (schema,))).fetchall()} for query in names]
    return found[0], found[1]


def convert(table: str, column: str, options: Hypertable, functions: str) -> list[str]:
    """Turn a table of the temporary schema into a hypertable. `functions` is the schema of the extension."""
    name, quoted = _text(f"{TEMPORARY}.{quote(table)}"), quote(column)
    chunk = f", chunk_time_interval => {_interval(options.chunk)}" if options.chunk else ""
    # An index of its own would not be in the configuration, so the next migration would drop it.
    settings = f"{chunk}, if_not_exists => true, migrate_data => true, create_default_indexes => false"
    statements = [f"select {functions}.create_hypertable({name}, {_text(column)}{settings})"]
    if options.compress_after:
        order = options.compress_order_by or f"{quoted} DESC"
        compression = f"timescaledb.compress, timescaledb.compress_orderby = {_text(order)}"
        if options.segment_by:
            compression += f", timescaledb.compress_segmentby = {_text(', '.join(map(quote, options.segment_by)))}"
        statements += [
            f"alter table {TEMPORARY}.{quote(table)} set ({compression})",
            f"select {functions}.add_compression_policy({name}, {_interval(options.compress_after)},"
            " if_not_exists => true)",
        ]
    if options.retain_for:
        policy = f"{name}, {_interval(options.retain_for)}, if_not_exists => true"
        statements.append(f"select {functions}.add_retention_policy({policy})")
    return statements


def create_view(table: str, column: str, view: ContinuousAggregate, functions: str) -> str:
    groups = f", {view.group_by}" if view.group_by else ""
    bucket = f"{functions}.time_bucket(interval {_text(view.every)}, {quote(column)}) as bucket"
    # Whoever configures the store wrote this SQL.
    query = f"select {bucket}{groups}, {view.select} from {TEMPORARY}.{quote(table)} group by bucket{groups}"  # noqa: S608
    return f"create materialized view {TEMPORARY}.{view.name} with (timescaledb.continuous) as {query} with no data"


def drop_view(view: ContinuousAggregate) -> str:
    return f"drop materialized view if exists {TEMPORARY}.{view.name}"


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _interval(length: timedelta) -> str:
    return f"interval '{int(length.total_seconds())} seconds'"


def _text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"
