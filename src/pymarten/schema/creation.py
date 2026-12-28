"""What the database of a store needs, apart from the tables of documents and projections.

The SQL is .NET Marten's own, exported by tests/compat/dotnet/SchemaExport.
"""

import re
from collections.abc import Iterable, Mapping
from functools import cache
from importlib.resources import files
from typing import Any

from psycopg import AsyncConnection

from pymarten.events.tags import TagTypes
from pymarten.metadata import EVENT_METADATA
from pymarten.options import StoreOptions, StreamIdentity, TagStorage, TenancyStyle
from pymarten.schema.migration import SchemaPart
from pymarten.schema.partitions import (
    EVENT_TABLES,
    IDENTITIES,
    REGISTRY,
    fill_identities,
    tenant_partitions,
    with_partitions,
    with_strict_ids,
    with_tenants,
)
from pymarten.schema.snapshot import TEMPORARY
from pymarten.schema.tags import TAG_INDEX, with_tags
from pymarten.schema.tenants import TENANTS_TABLE, tenant_bounds, tenant_registry

# Everything in Marten's own schema. The unaccent extension keeps its place.
_PUBLIC = re.compile(r"\bpublic\b(?!\.unaccent\b)")


@cache
def _read(name: str) -> str:
    return files("pymarten.schema").joinpath("sql", f"{name}.sql").read_text("utf-8")


_FIRST_TABLE = "CREATE TABLE"


def _event_script(options: StoreOptions) -> str:
    identity = "guid" if options.stream_identity is StreamIdentity.GUID else "string"
    tenancy = "conjoined" if options.tenancy is TenancyStyle.CONJOINED else "single"
    metadata = "_metadata" if options.event_metadata else ""
    # Without the parts that create the schema, and the functions that documents need too.
    _, first, rest = _read(f"{identity}_{tenancy}{metadata}").partition(_FIRST_TABLE)
    script = first + rest
    return _without_metadata(script, options) if options.event_metadata else script


def _without_metadata(script: str, options: StoreOptions) -> str:
    """Take from the append function what is not to be recorded. The columns are always there."""
    for kind in EVENT_METADATA.keys() - options.recorded_event_metadata:
        parameter, column = EVENT_METADATA[kind]
        for pattern in (rf", {parameter} \w+\[\]", rf"(?<=, is_archived)(.*), {column}\b", rf", {parameter}\[index\]"):
            script, count = re.subn(pattern, lambda found: found[1] if found.lastindex else "", script)
            if count != 1:
                raise AssertionError(f"{pattern} occurs {count} times")
    return script


_DEAD_LETTERS = re.compile(r"CREATE TABLE IF NOT EXISTS public\.mt_doc_deadletterevent \(.*?\n\);\n", re.DOTALL)
"""These are documents, so the settings for all documents decide about their table."""


def event_store(
    options: StoreOptions, tags: TagTypes, key_tables: Iterable[str] = (), tenants: Mapping[str, str] | None = None
) -> SchemaPart:
    """The event store. It needs `document_functions` too, for queries.

    `key_tables` are those of natural keys. `tenants` are those with partitions, and the ends of the names of these.
    """
    hstore = bool(tags) and options.tag_storage is TagStorage.HSTORE
    script = with_tags(_DEAD_LETTERS.sub("", _event_script(options)), options, tags)
    fills, archived = {}, {}
    if options.partition_archived_streams:
        script = with_partitions(script, options, tags, key_tables)
        if not hstore:
            events = _PUBLIC.sub(TEMPORARY, "public.mt_events")
            flag = f"(select e.is_archived from {events} e where e.seq_id = old.seq_id)"  # noqa: S608
            archived = {tag.table: flag for tag in tags}
    if options.has_strict_stream_ids:
        script = with_strict_ids(script, options)
        fills[IDENTITIES] = _PUBLIC.sub(TEMPORARY, fill_identities(options))
    own: list[str] = []
    if options.partition_events_by_tenant:
        script = with_tenants(script)
        own = tenant_partitions(TEMPORARY, tenant_bounds(tenants or {}), (tenants or {}).values())
    script = _PUBLIC.sub(TEMPORARY, script + _optional_indexes(options))
    for schema in tenant_registry(options):
        script = script.replace(
            REGISTRY, f"{TEMPORARY if schema == options.schema_of_events else schema}.{TENANTS_TABLE}"
        )
    return SchemaPart(
        (script, *own),
        schema=options.schema_of_events,
        tenant_tables=EVENT_TABLES if options.partition_events_by_tenant else frozenset(),
        fills=fills,
        archived=archived,
        ignored_indexes=options.ignored_event_indexes,
        concurrent_indexes=frozenset({TAG_INDEX}) if options.build_tag_index_concurrently else frozenset(),
        extensions=frozenset({"hstore"}) if hstore else frozenset(),
    )


def _optional_indexes(options: StoreOptions) -> str:
    script = ""
    if options.unique_event_ids:
        # PostgreSQL wants what decides about partitions in there.
        columns = ["id"]
        columns += ["is_archived"] if options.partition_archived_streams else []
        columns += ["tenant_id"] if options.partition_events_by_tenant else []
        script += f"\nCREATE UNIQUE INDEX idx_mt_events_event_id ON public.mt_events ({', '.join(columns)});"
    if options.index_event_types:
        script += "\nCREATE INDEX idx_mt_events_event_type_seq_id ON public.mt_events (type, seq_id);"
    return script


def document_functions(options: StoreOptions) -> SchemaPart:
    """The functions in the indexes and queries of documents. Those of all schemas use the ones of the store."""
    functions, *_ = _read("guid_single").partition("$$;")[2].partition(_FIRST_TABLE)
    extensions = options.extensions | ({"unaccent"} if options.ngrams_without_accents else set())
    return SchemaPart((_PUBLIC.sub(TEMPORARY, functions),), is_shared=True, extensions=extensions)


def numeric_ids() -> SchemaPart:
    return SchemaPart((_PUBLIC.sub(TEMPORARY, _read("hilo")),))


async def table_exists(connection: AsyncConnection[Any], schema: str, table: str) -> bool:
    query = "select from pg_tables where schemaname = %s and tablename = %s"
    return await (await connection.execute(query, (schema, table))).fetchone() is not None
