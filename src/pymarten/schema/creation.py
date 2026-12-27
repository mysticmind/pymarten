"""What the database of a store needs, apart from the tables of documents and projections.

The SQL is .NET Marten's own, exported by tests/compat/dotnet/SchemaExport.
"""

import re
from functools import cache
from importlib.resources import files
from typing import Any

from psycopg import AsyncConnection

from pymarten.events.tags import TagTypes
from pymarten.options import StoreOptions, StreamIdentity, TagStorage, TenancyStyle
from pymarten.schema.migration import SchemaPart
from pymarten.schema.snapshot import TEMPORARY
from pymarten.schema.tags import with_tags

# Everything in Marten's own schema. The unaccent extension keeps its place.
_PUBLIC = re.compile(r"\bpublic\b(?!\.unaccent\b)")


@cache
def _read(name: str) -> str:
    return files("pymarten.schema").joinpath("sql", f"{name}.sql").read_text("utf-8")


def _event_script(options: StoreOptions) -> str:
    identity = "guid" if options.stream_identity is StreamIdentity.GUID else "string"
    tenancy = "conjoined" if options.tenancy is TenancyStyle.CONJOINED else "single"
    metadata = "_metadata" if options.event_metadata else ""
    # Without the part that creates the schema.
    return _read(f"{identity}_{tenancy}{metadata}").partition("$$;")[2]


def event_store(options: StoreOptions, tags: TagTypes) -> SchemaPart:
    """The event store, with the functions that documents need as well."""
    hstore = bool(tags) and options.tag_storage is TagStorage.HSTORE
    return SchemaPart(
        (_PUBLIC.sub(TEMPORARY, with_tags(_event_script(options), options, tags)),),
        ignored_indexes=options.ignored_event_indexes,
        extensions=frozenset({"hstore"}) if hstore else frozenset(),
    )


def document_functions(options: StoreOptions) -> SchemaPart:
    functions, *_ = _event_script(options).partition("CREATE TABLE")
    return SchemaPart((_PUBLIC.sub(TEMPORARY, functions),), extensions=options.extensions)


def numeric_ids() -> SchemaPart:
    return SchemaPart((_PUBLIC.sub(TEMPORARY, _read("hilo")),))


async def table_exists(connection: AsyncConnection[Any], schema: str, table: str) -> bool:
    query = "select from pg_tables where schemaname = %s and tablename = %s"
    return await (await connection.execute(query, (schema, table))).fetchone() is not None
