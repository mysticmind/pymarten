"""Creates what a Marten schema is missing.

The SQL is .NET Marten's own, exported by tests/compat/dotnet/SchemaExport.
"""

import re
from importlib.resources import files
from typing import Any, LiteralString

from psycopg import AsyncConnection, sql

from pymarten.options import StoreOptions, StreamIdentity, TenancyStyle

_APPLY_CHANGES_LOCK = 4004
"""The advisory lock .NET Marten takes while it changes a schema."""

# Everything in Marten's own schema. The unaccent extension keeps its place.
_PUBLIC = re.compile(r"\bpublic\b(?!\.unaccent\b)")


def _read(name: str, schema: str) -> str:
    script = files("pymarten.schema").joinpath("sql", f"{name}.sql").read_text("utf-8")
    return _PUBLIC.sub(schema, script)


def _event_script(options: StoreOptions) -> str:
    identity = "guid" if options.stream_identity is StreamIdentity.GUID else "string"
    tenancy = "conjoined" if options.tenancy is TenancyStyle.CONJOINED else "single"
    metadata = "_metadata" if options.event_metadata else ""
    return _read(f"{identity}_{tenancy}{metadata}", options.schema)


def _script(text: str) -> sql.SQL:
    # Not user input: the files above, with a schema name that StoreOptions has checked.
    return sql.SQL(text)


async def _exists(connection: AsyncConnection[Any], query: LiteralString, *values: str) -> bool:
    return await (await connection.execute(query, values)).fetchone() is not None


async def _begin(connection: AsyncConnection[Any], schema: str) -> None:
    await connection.execute("select pg_advisory_xact_lock(%s)", (_APPLY_CHANGES_LOCK,))
    if not await _exists(connection, "select 1 from pg_namespace where nspname = %s", schema):
        await connection.execute(sql.SQL("create schema {}").format(sql.Identifier(schema)))


async def table_exists(connection: AsyncConnection[Any], schema: str, table: str) -> bool:
    return await _exists(connection, "select 1 from pg_tables where schemaname = %s and tablename = %s", schema, table)


async def create_event_store(connection: AsyncConnection[Any], options: StoreOptions) -> None:
    """Create the event store in the current transaction, unless another process just did."""
    await _begin(connection, options.schema)
    if not await table_exists(connection, options.schema, "mt_streams"):
        await connection.execute(_script(_event_script(options)))


async def create_document_table(
    connection: AsyncConnection[Any], options: StoreOptions, table: str, statements: list[str], *, hilo: bool
) -> None:
    """Create a document table in the current transaction, with the functions it needs."""
    await _begin(connection, options.schema)
    functions = "select 1 from pg_proc where pronamespace = %s::regnamespace and proname = 'mt_immutable_timestamptz'"
    if not await _exists(connection, functions, options.schema):
        helpers, _, _ = _event_script(options).partition("CREATE TABLE")
        await connection.execute(_script(helpers))
    if hilo and not await table_exists(connection, options.schema, "mt_hilo"):
        await connection.execute(_script(_read("hilo", options.schema)))
    if not await table_exists(connection, options.schema, table):
        await connection.execute(_script(";\n".join(statements)))


async def create_table(connection: AsyncConnection[Any], schema: str, table: str, statements: list[str]) -> None:
    """Create any other table in the current transaction, unless another process just did."""
    await _begin(connection, schema)
    if not await table_exists(connection, schema, table):
        await connection.execute(_script(";\n".join(statements)))
