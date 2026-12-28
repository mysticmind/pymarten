"""Empties the database, for example between tests."""

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from psycopg import AsyncConnection, sql
from pydantic import BaseModel

from pymarten.documents.mapping import DocumentRegistry
from pymarten.errors import ConfigurationError, StreamId
from pymarten.liveness import OwnConnection
from pymarten.naming import Location
from pymarten.options import StoreOptions
from pymarten.row_security import access_of, apply_access, settings_in_use
from pymarten.schema.migration import lock_schema
from pymarten.schema.partitions import tenant_sequence
from pymarten.schema.tenants import TENANTS_TABLE, delete_tenant, registered_tenants, tenant_registry

_DOCUMENTS = r"mt\_doc\_%"
_EVENTS = (
    "mt_events",
    "mt_streams",
    "mt_streams_identity",
    "mt_event_progression",
    "mt_high_water_skips",
    "mt_high_water_late_events",
    "mt_parked_identities",
    "mt_dcb_tag_version",
)
"""The tables of the event store. Those that refer to them are emptied too."""

_INDEXES = "mt_slice_index_"
_MARKS = "mt_event_range_marks"

_TABLES = """
select schemaname, tablename from pg_tables where schemaname = any(%(schemas)s) and tablename like %(pattern)s
order by 1, 2
"""
_DROP_ALL = r"""
select format('drop table if exists %%I.%%I cascade', schemaname, tablename)
from pg_tables where schemaname = any(%(schemas)s) and tablename like 'mt\_%%'
union all
select format('drop function if exists %%I.%%I(%%s)', nspname, proname, pg_get_function_identity_arguments(p.oid))
from pg_proc p join pg_namespace n on n.oid = pronamespace where nspname = any(%(schemas)s) and proname like 'mt\_%%'
union all
select format('drop sequence if exists %%I.%%I', schemaname, sequencename)
from pg_sequences where schemaname = any(%(schemas)s) and sequencename like 'mt\_%%'
"""


class DatabaseCleaner:
    """Deletes everything of some kind for good, for all tenants, no matter who stored it::

        await store.clean.delete_all_documents()
        await store.clean.delete_all_event_data()

    No daemon of this store can be running meanwhile. Stop those of other processes too, because they remember how far
    they had come.
    """

    def __init__(
        self,
        conninfo: str,
        options: StoreOptions,
        documents: DocumentRegistry,
        prepare: Callable[[], Awaitable[None]],
        changed: Callable[[], Awaitable[None]],
        delete_stream: Callable[[StreamId, str | None], Awaitable[None]],
    ) -> None:
        self._conninfo = conninfo
        self._options = options
        self._documents = documents
        self._prepare = prepare
        """Checks that nothing is under way."""
        self._changed = changed
        self._delete_stream = delete_stream

    async def delete_all_documents(self) -> None:
        """Delete the documents of all types, also those that are not registered."""
        await self._prepare()
        async with await OwnConnection.connect(self._conninfo) as connection:
            await self._truncate(connection, await self._find_tables(connection))

    async def delete_documents(self, *models: type[BaseModel]) -> None:
        """Delete all documents of these types, with those of their subclasses.

        Documents that refer to them go as well, unless a type shares its table with other classes. Then the foreign
        keys decide, as for any deletion.
        """
        await self._prepare()
        mappings = [self._documents.mapping_for(model) for model in models]
        whole = {mapping.location for mapping in mappings if mapping.narrowed_to is None}
        async with await OwnConnection.connect(self._conninfo) as connection:
            found = await self._find_tables(connection)
            await self._truncate(connection, [table for table in found if table in whole])
            for mapping in mappings:
                if mapping.narrowed_to is not None and mapping.location in {*found} - whole:
                    await self._delete_classes(connection, mapping.location, mapping.narrowed_to)

    async def delete_documents_except(self, *models: type[BaseModel]) -> None:
        """Delete the documents of all registered types but these. Any that refer to deleted ones go as well."""
        await self._prepare()
        kept: dict[Location, list[str] | None] = {}
        for mapping in map(self._documents.mapping_for, models):
            earlier = kept.get(mapping.location, [])
            classes = mapping.narrowed_to
            kept[mapping.location] = None if earlier is None or classes is None else [*earlier, *classes]
        others = {self._table_of(model) for model in self._documents.models} - {*kept}
        async with await OwnConnection.connect(self._conninfo) as connection:
            found = await self._find_tables(connection)
            await self._truncate(connection, [table for table in found if table in others])
            for table, classes in kept.items():
                if classes is not None and table in found:
                    await self._delete_classes(connection, table, classes, others=True)

    async def delete_all_event_data(self) -> None:
        """Delete all events and streams, and what is known about the progress of projections.

        Sequence numbers start from 1 again. Documents that were built from events stay, so delete them too: fetching an
        async snapshot without its stream is refused, and a new stream with the same id could be taken for the old one.
        """
        await self._prepare()
        async with await OwnConnection.connect(self._conninfo) as connection:
            schema = self._options.schema_of_events
            names = [name for found, name in await self._find_tables(connection, r"mt\_%") if found == schema]
            emptied = [(schema, name) for name in names if name in _EVENTS or name.startswith(_INDEXES)]
            await self._truncate(connection, emptied)
            if _MARKS in names:
                # These indexes start again. As in .NET, other marks and the floors of projections stay.
                marks = sql.Identifier(schema, _MARKS)
                await connection.execute(sql.SQL("delete from {} where name like 'slice-index:%'").format(marks))
            sequence = sql.Identifier(schema, "mt_events_sequence")
            await connection.execute(sql.SQL("alter sequence if exists {} restart with 1").format(sequence))
            if self._options.partition_events_by_tenant:
                for suffix in set((await registered_tenants(connection, self._options)).values()):
                    sequence = sql.Identifier(schema, tenant_sequence(suffix))
                    await connection.execute(sql.SQL("alter sequence if exists {} restart with 1").format(sequence))

    async def delete_single_event_stream(self, stream_id: StreamId, *, tenant: str | None = None) -> None:
        """Delete one stream and all of its events, with their tags. The store must be open for this.

        Without a `tenant`, this happens to the streams with this id of all tenants.
        Documents that were built from it stay. To do this together with other changes, use
        `session.events.tombstone_stream`.
        """
        await self._delete_stream(stream_id, tenant)

    async def delete_all_tenant_data(self, tenant: str) -> None:
        """Delete all documents, events and streams of a tenant, whoever stored them, and its partition if it has one.

        This only looks at the tables of Marten in the schemas of this store, so not at those of flat table projections.
        The daemon does not notice: documents that it builds from several tenants keep what they have.
        """
        await self._prepare()
        tenant = self._options.tenant_id_style.correct(tenant)
        async with await OwnConnection.connect(self._conninfo) as connection:
            await lock_schema(connection)
            if not await delete_tenant(connection, self._options, self._documents.schemas, tenant):
                schemas = " and ".join(map(repr, self._documents.schemas))
                raise ConfigurationError(f"schema {schemas} has no tables with tenants")

    async def completely_remove(self, *models: type[BaseModel]) -> None:
        """Drop the tables of these types. They are created again when needed, if the options allow."""
        await self._prepare()
        async with await OwnConnection.connect(self._conninfo) as connection:
            for location in {self._table_of(model) for model in models}:
                table = sql.Identifier(*location)
                await connection.execute(sql.SQL("drop table if exists {} cascade").format(table))
        await self._changed()

    async def completely_remove_all(self) -> None:
        """Drop every table, function and sequence of Marten in the schemas of this store.

        These are the ones whose names start with ``mt_``.
        """
        await self._prepare()
        async with await OwnConnection.connect(self._conninfo) as connection:
            for (statement,) in await (
                await connection.execute(_DROP_ALL, {"schemas": self._documents.schemas})
            ).fetchall():
                await connection.execute(sql.SQL(statement))
            for schema in tenant_registry(self._options):
                table = sql.Identifier(schema, TENANTS_TABLE)
                await connection.execute(sql.SQL("drop table if exists {}").format(table))
        await self._changed()

    def _table_of(self, model: type[BaseModel]) -> Location:
        return self._documents.mapping_for(model).location

    async def _find_tables(self, connection: AsyncConnection[Any], pattern: str = _DOCUMENTS) -> list[Location]:
        values = {"schemas": self._documents.schemas, "pattern": pattern}
        return await (await connection.execute(_TABLES, values)).fetchall()

    async def _truncate(self, connection: AsyncConnection[Any], tables: Sequence[Location]) -> None:
        if tables:
            names = sql.SQL(", ").join(sql.Identifier(*table) for table in tables)
            await connection.execute(sql.SQL("truncate {} cascade").format(names))

    async def _delete_classes(
        self, connection: AsyncConnection[Any], location: Location, classes: list[str], *, others: bool = False
    ) -> None:
        """Delete the documents of some classes that share a table, or of the others."""
        # With row level security, PostgreSQL then refuses instead of leaving out the documents of tenants.
        await apply_access(connection, access_of(await settings_in_use(connection, self._documents.schemas), None))
        condition = sql.SQL("mt_doc_type <> all(%s)" if others else "mt_doc_type = any(%s)")
        table = sql.Identifier(*location)
        await connection.execute(sql.SQL("delete from {} where {}").format(table, condition), (classes,))
