"""Checks that a database has the event store schema the options expect."""

from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import tuple_row

from pymarten.errors import SchemaMismatchError
from pymarten.options import StoreOptions, StreamIdentity, TenancyStyle

APPEND_FUNCTION = "mt_quick_append_events"

_REQUIRED = {"stream", "stream_type", "tenantid", "event_ids", "event_types", "dotnet_types", "bodies", "bdatas"}
_METADATA = {"causation_ids", "correlation_ids", "headers", "user_names"}
_SUPPORTED = _REQUIRED | _METADATA | {"timestamps", "expected_version"}


@dataclass(frozen=True, slots=True)
class EventSchema:
    """What the append function accepts. It depends on how the .NET store is configured."""

    append_parameters: frozenset[str]


async def check_can_update(connection: AsyncConnection[Any], options: StoreOptions) -> None:
    """Refuse to update an event store if that would destroy what PyMarten does not know, or give streams other ids."""
    query = """
        select p.proargnames, format_type(p.proargtypes[0], null) from pg_proc p
        join pg_namespace n on n.oid = p.pronamespace where n.nspname = %s and p.proname = %s
    """
    functions = await (await connection.execute(query, (options.schema, APPEND_FUNCTION))).fetchall()
    problems = []
    if extra := {name for names, _ in functions for name in names} - _SUPPORTED:
        problems.append(f"{APPEND_FUNCTION} needs unsupported features: {', '.join(sorted(extra))}")
    if functions and options.stream_identity.value not in (types := {kind for _, kind in functions}):
        problems.append(f"stream ids are {StreamIdentity(types.pop()).name}, not {options.stream_identity.name}")
    if problems:
        raise SchemaMismatchError(f"schema {options.schema!r} cannot be updated: {'; '.join(problems)}")


async def inspect_schema(connection: AsyncConnection[Any], options: StoreOptions) -> EventSchema | None:
    """Read the event store schema, or explain why it cannot be used. The result is `None` if there is none at all."""
    async with connection.cursor(row_factory=tuple_row) as cursor:
        await cursor.execute(
            """
            select p.proargnames, format_type(p.proargtypes[0], null)
            from pg_proc p join pg_namespace n on n.oid = p.pronamespace
            where n.nspname = %s and p.proname = %s
            """,
            (options.schema, APPEND_FUNCTION),
        )
        functions = await cursor.fetchall()

        await cursor.execute(
            """
            select c.relname, c.relkind = 'p', coalesce(
                (select array_agg(a.attname::text) from pg_index i
                 join pg_attribute a on a.attrelid = c.oid and a.attnum = any(i.indkey)
                 where i.indrelid = c.oid and i.indisprimary), '{}')
            from pg_class c join pg_namespace n on n.oid = c.relnamespace
            where n.nspname = %s and c.relname in ('mt_streams', 'mt_events') and c.relkind in ('r', 'p')
            """,
            (options.schema,),
        )
        tables = {name: (partitioned, set(key)) for name, partitioned, key in await cursor.fetchall()}

    if not tables and not functions:
        return None
    missing = [name for name in ("mt_streams", "mt_events") if name not in tables]
    if missing or not functions:
        names = ", ".join([*missing, *([] if functions else [APPEND_FUNCTION])])
        raise SchemaMismatchError(f"schema {options.schema!r} has no complete Marten 10 event store: missing {names}")
    if len(functions) > 1:
        raise SchemaMismatchError(f"schema {options.schema!r} has {len(functions)} versions of {APPEND_FUNCTION}")

    [(names, stream_type)] = functions
    parameters = frozenset(names)
    problems = []
    if stream_type != options.stream_identity.value:
        actual = StreamIdentity(stream_type).name
        problems.append(f"stream ids are {actual}, not {options.stream_identity.name}")
    conjoined = "tenant_id" in tables["mt_streams"][1]
    if conjoined != (options.tenancy is TenancyStyle.CONJOINED):
        actual = (TenancyStyle.CONJOINED if conjoined else TenancyStyle.SINGLE).name
        problems.append(f"event tenancy is {actual}, not {options.tenancy.name}")
    if any(partitioned for partitioned, _ in tables.values()):
        problems.append("partitioned event tables are not supported yet")
    if absent := _REQUIRED - parameters:
        problems.append(f"{APPEND_FUNCTION} has no parameter {', '.join(sorted(absent))}")
    if extra := parameters - _SUPPORTED:
        problems.append(f"{APPEND_FUNCTION} needs unsupported features: {', '.join(sorted(extra))}")
    if options.event_metadata and not parameters >= _METADATA:
        problems.append("it does not record event metadata")
    if problems:
        raise SchemaMismatchError(f"schema {options.schema!r} does not fit the store options: {'; '.join(problems)}")

    return EventSchema(append_parameters=parameters)
