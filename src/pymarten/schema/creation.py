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

_HILO = """
create table if not exists {schema}.mt_hilo (
    entity_name varchar not null,
    hi_value bigint null default 0,
    constraint pkey_mt_hilo_entity_name primary key (entity_name)
);
create or replace function {schema}.mt_get_next_hi(entity varchar) returns bigint as
$$
declare
    next_value bigint;
begin
    update {schema}.mt_hilo set hi_value = hi_value + 1 where entity_name = entity returning hi_value into next_value;
    if not found then
        insert into {schema}.mt_hilo (entity_name, hi_value) values (entity, 0)
        on conflict (entity_name) do update set hi_value = {schema}.mt_hilo.hi_value + 1
        returning hi_value into next_value;
    end if;
    return next_value;
end
$$
language plpgsql;
"""


def _event_script(options: StoreOptions) -> str:
    identity = "guid" if options.stream_identity is StreamIdentity.GUID else "string"
    tenancy = "conjoined" if options.tenancy is TenancyStyle.CONJOINED else "single"
    metadata = "_metadata" if options.event_metadata else ""
    script = files("pymarten.schema").joinpath("sql", f"{identity}_{tenancy}{metadata}.sql").read_text("utf-8")
    return _PUBLIC.sub(options.schema, script)


def _script(text: str) -> sql.SQL:
    # Not user input: the files above, with a schema name that StoreOptions has checked.
    return sql.SQL(text)


async def _exists(connection: AsyncConnection[Any], query: LiteralString, *values: str) -> bool:
    return await (await connection.execute(query, values)).fetchone() is not None


async def _begin(connection: AsyncConnection[Any], options: StoreOptions) -> None:
    await connection.execute("select pg_advisory_xact_lock(%s)", (_APPLY_CHANGES_LOCK,))
    if not await _exists(connection, "select 1 from pg_namespace where nspname = %s", options.schema):
        await connection.execute(sql.SQL("create schema {}").format(sql.Identifier(options.schema)))


async def table_exists(connection: AsyncConnection[Any], schema: str, table: str) -> bool:
    return await _exists(connection, "select 1 from pg_tables where schemaname = %s and tablename = %s", schema, table)


async def create_event_store(connection: AsyncConnection[Any], options: StoreOptions) -> None:
    """Create the event store in the current transaction, unless another process just did."""
    await _begin(connection, options)
    if not await table_exists(connection, options.schema, "mt_streams"):
        await connection.execute(_script(_event_script(options)))


async def create_document_table(
    connection: AsyncConnection[Any], options: StoreOptions, table: str, statements: list[str], *, hilo: bool
) -> None:
    """Create a document table in the current transaction, with the functions it needs."""
    await _begin(connection, options)
    functions = "select 1 from pg_proc where pronamespace = %s::regnamespace and proname = 'mt_immutable_timestamptz'"
    if not await _exists(connection, functions, options.schema):
        helpers, _, _ = _event_script(options).partition("CREATE TABLE")
        await connection.execute(_script(helpers))
    if hilo and not await table_exists(connection, options.schema, "mt_hilo"):
        await connection.execute(_script(_HILO.format(schema=options.schema)))
    if not await table_exists(connection, options.schema, table):
        await connection.execute(_script(";\n".join(statements)))
