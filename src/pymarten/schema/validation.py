"""Checks that a database has the event store schema the options expect."""

import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import tuple_row

from pymarten.errors import SchemaMismatchError
from pymarten.events.tags import TagTypes
from pymarten.metadata import EVENT_METADATA
from pymarten.options import StoreOptions, StreamIdentity, TagStorage, TenancyStyle
from pymarten.schema.partitions import BY_ARCHIVED, BY_TENANT
from pymarten.schema.tags import HSTORE_PARAMETER

APPEND_FUNCTION = "mt_quick_append_events"

_REQUIRED = {"stream", "stream_type", "tenantid", "event_ids", "event_types", "dotnet_types", "bodies", "bdatas"}
_SUPPORTED = _REQUIRED | {parameter for parameter, _ in EVENT_METADATA.values()} | {"timestamps", "expected_version"}
_TAGS = re.compile(r"tag_(\w+)_values|tag_hstores")


@dataclass(frozen=True, slots=True)
class EventSchema:
    """What the append function accepts. It depends on how the .NET store is configured."""

    append_parameters: frozenset[str]
    partitioned: bool = False
    """Whether archived streams have partitions of their own."""

    @property
    def tag_parameters(self) -> frozenset[str]:
        """Those for the tags of events."""
        return frozenset(filter(_TAGS.fullmatch, self.append_parameters))


def unknown_tags(parameters: Iterable[str], known: TagTypes, options: StoreOptions) -> str | None:
    """What to tell somebody whose event store has tags that nobody has registered here."""
    hstore = options.tag_storage is TagStorage.HSTORE
    expected = {HSTORE_PARAMETER} if hstore else {tag_type.parameter for tag_type in known}
    problems = []
    for parameter in sorted(set(parameters) - expected):
        if parameter == HSTORE_PARAMETER or hstore:
            storage = TagStorage.TABLES if hstore else TagStorage.HSTORE
            return f"the event store needs StoreOptions(tag_storage=TagStorage.{storage.name})"
        suffix = parameter.removeprefix("tag_").removesuffix("_values")
        problems.append(f"store.events.register_tag(..., {suffix!r})")
    return f"the event store has tag types that are not registered: call {' and '.join(problems)}" if problems else None


async def check_can_update(connection: AsyncConnection[Any], options: StoreOptions, tags: TagTypes) -> None:
    """Refuse to update an event store if that would destroy what PyMarten does not know, or give streams other ids."""
    query = """
        select p.proargnames, format_type(p.proargtypes[0], null) from pg_proc p
        join pg_namespace n on n.oid = p.pronamespace where n.nspname = %s and p.proname = %s
    """
    functions = await (await connection.execute(query, (options.schema_of_events, APPEND_FUNCTION))).fetchall()
    problems = []
    parameters = {name for names, _ in functions for name in names} - _SUPPORTED
    if problem := unknown_tags(filter(_TAGS.fullmatch, parameters), tags, options):
        problems.append(problem)
    if extra := {name for name in parameters if not _TAGS.fullmatch(name)}:
        problems.append(f"{APPEND_FUNCTION} needs unsupported features: {', '.join(sorted(extra))}")
    if functions and options.stream_identity.value not in (types := {kind for _, kind in functions}):
        problems.append(f"stream ids are {StreamIdentity(types.pop()).name}, not {options.stream_identity.name}")
    if problems:
        raise SchemaMismatchError(f"schema {options.schema_of_events!r} cannot be updated: {'; '.join(problems)}")


async def inspect_schema(connection: AsyncConnection[Any], options: StoreOptions) -> EventSchema | None:
    """Read the event store schema, or explain why it cannot be used. The result is `None` if there is none at all."""
    async with connection.cursor(row_factory=tuple_row) as cursor:
        await cursor.execute(
            """
            select p.proargnames, format_type(p.proargtypes[0], null)
            from pg_proc p join pg_namespace n on n.oid = p.pronamespace
            where n.nspname = %s and p.proname = %s
            """,
            (options.schema_of_events, APPEND_FUNCTION),
        )
        functions = await cursor.fetchall()

        await cursor.execute(
            """
            select c.relname, pg_get_partkeydef(c.oid), coalesce(
                (select array_agg(a.attname::text) from pg_index i
                 join pg_attribute a on a.attrelid = c.oid and a.attnum = any(i.indkey)
                 where i.indrelid = c.oid and i.indisprimary), '{}')
            from pg_class c join pg_namespace n on n.oid = c.relnamespace
            where n.nspname = %s and c.relname in ('mt_streams', 'mt_events') and c.relkind in ('r', 'p')
            """,
            (options.schema_of_events,),
        )
        tables = {name: (partition_key, set(key)) for name, partition_key, key in await cursor.fetchall()}

    if not tables and not functions:
        return None
    missing = [name for name in ("mt_streams", "mt_events") if name not in tables]
    if missing or not functions:
        names = ", ".join([*missing, *([] if functions else [APPEND_FUNCTION])])
        raise SchemaMismatchError(
            f"schema {options.schema_of_events!r} has no complete Marten 10 event store: missing {names}"
        )
    if len(functions) > 1:
        raise SchemaMismatchError(
            f"schema {options.schema_of_events!r} has {len(functions)} versions of {APPEND_FUNCTION}"
        )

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
    partition_keys = {partition_key for partition_key, _ in tables.values()}
    if options.partition_events_by_tenant != (partition_keys == {BY_TENANT}):
        problems.append(
            f"it has {'no ' if options.partition_events_by_tenant else ''}partitions for the events of each tenant"
        )
    elif partition_keys not in ({None}, {BY_ARCHIVED}, {BY_TENANT}):
        problems.append(f"the event tables have unknown partitions: {', '.join(map(str, partition_keys))}")
    if absent := _REQUIRED - parameters:
        problems.append(f"{APPEND_FUNCTION} has no parameter {', '.join(sorted(absent))}")
    if extra := {name for name in parameters - _SUPPORTED if not _TAGS.fullmatch(name)}:
        problems.append(f"{APPEND_FUNCTION} needs unsupported features: {', '.join(sorted(extra))}")
    wanted = [EVENT_METADATA[kind] for kind in options.recorded_event_metadata]
    if unrecorded := sorted(column for parameter, column in wanted if parameter not in parameters):
        problems.append(f"it does not record the {', '.join(unrecorded)} of events")
    if problems:
        raise SchemaMismatchError(
            f"schema {options.schema_of_events!r} does not fit the store options: {'; '.join(problems)}"
        )

    return EventSchema(append_parameters=parameters, partitioned=partition_keys == {BY_ARCHIVED})
