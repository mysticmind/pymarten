"""Empties the database, for example between tests."""

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from psycopg import AsyncConnection, sql
from pydantic import BaseModel

from pymarten.documents.mapping import DocumentRegistry
from pymarten.errors import ConfigurationError
from pymarten.liveness import OwnConnection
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

_TABLES = "select tablename from pg_tables where schemaname = %(schema)s and tablename like %(pattern)s order by 1"
_DROP_ALL = r"""
select format('drop table if exists %%I.%%I cascade', schemaname, tablename)
from pg_tables where schemaname = %(schema)s and tablename like 'mt\_%%'
union all
select format('drop function if exists %%I.%%I(%%s)', nspname, proname, pg_get_function_identity_arguments(p.oid))
from pg_proc p join pg_namespace n on n.oid = pronamespace where nspname = %(schema)s and proname like 'mt\_%%'
union all
select format('drop sequence if exists %%I.%%I', schemaname, sequencename)
from pg_sequences where schemaname = %(schema)s and sequencename like 'mt\_%%'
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
    ) -> None:
        self._conninfo = conninfo
        self._options = options
        self._documents = documents
        self._prepare = prepare
        """Checks that nothing is under way."""
        self._changed = changed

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
        whole = {mapping.table for mapping in mappings if mapping.narrowed_to is None}
        async with await OwnConnection.connect(self._conninfo) as connection:
            found = await self._find_tables(connection)
            await self._truncate(connection, [name for name in found if name in whole])
            for mapping in mappings:
                if mapping.narrowed_to is not None and mapping.table in {*found} - whole:
                    await self._delete_classes(connection, mapping.table, mapping.narrowed_to)

    async def delete_documents_except(self, *models: type[BaseModel]) -> None:
        """Delete the documents of all registered types but these. Any that refer to deleted ones go as well."""
        await self._prepare()
        kept: dict[str, list[str] | None] = {}
        for mapping in map(self._documents.mapping_for, models):
            earlier = kept.get(mapping.table, [])
            classes = mapping.narrowed_to
            kept[mapping.table] = None if earlier is None or classes is None else [*earlier, *classes]
        names = {self._table_of(model) for model in self._documents.models} - {*kept}
        async with await OwnConnection.connect(self._conninfo) as connection:
            found = await self._find_tables(connection)
            await self._truncate(connection, [name for name in found if name in names])
            for name, classes in kept.items():
                if classes is not None and name in found:
                    await self._delete_classes(connection, name, classes, others=True)

    async def delete_all_event_data(self) -> None:
        """Delete all events and streams, and what is known about the progress of projections.

        Sequence numbers start from 1 again. Documents that were built from events stay, so delete them too: fetching an
        async snapshot without its stream is refused, and a new stream with the same id could be taken for the old one.
        """
        await self._prepare()
        async with await OwnConnection.connect(self._conninfo) as connection:
            tables = await self._find_tables(connection, r"mt\_%")
            await self._truncate(connection, [name for name in tables if name in _EVENTS or name.startswith(_INDEXES)])
            if _MARKS in tables:
                # These indexes start again. As in .NET, other marks and the floors of projections stay.
                marks = sql.Identifier(self._options.schema, _MARKS)
                await connection.execute(sql.SQL("delete from {} where name like 'slice-index:%'").format(marks))
            sequence = sql.Identifier(self._options.schema, "mt_events_sequence")
            await connection.execute(sql.SQL("alter sequence if exists {} restart with 1").format(sequence))
            if self._options.partition_events_by_tenant:
                for suffix in set((await registered_tenants(connection, self._options)).values()):
                    sequence = sql.Identifier(self._options.schema, tenant_sequence(suffix))
                    await connection.execute(sql.SQL("alter sequence if exists {} restart with 1").format(sequence))

    async def delete_all_tenant_data(self, tenant: str) -> None:
        """Delete all documents, events and streams of a tenant, whoever stored them, and its partition if it has one.

        This only looks at the tables of Marten in the schema of this store, so not at those of flat table projections.
        The daemon does not notice: documents that it builds from several tenants keep what they have.
        """
        await self._prepare()
        tenant = self._options.tenant_id_style.correct(tenant)
        async with await OwnConnection.connect(self._conninfo) as connection:
            await lock_schema(connection)
            if not await delete_tenant(connection, self._options, tenant):
                raise ConfigurationError(f"schema {self._options.schema!r} has no tables with tenants")

    async def completely_remove(self, *models: type[BaseModel]) -> None:
        """Drop the tables of these types. They are created again when needed, if the options allow."""
        await self._prepare()
        async with await OwnConnection.connect(self._conninfo) as connection:
            for name in {self._table_of(model) for model in models}:
                table = sql.Identifier(self._options.schema, name)
                await connection.execute(sql.SQL("drop table if exists {} cascade").format(table))
        await self._changed()

    async def completely_remove_all(self) -> None:
        """Drop every table, function and sequence of Marten in the schema of this store.

        These are the ones whose names start with ``mt_``.
        """
        await self._prepare()
        async with await OwnConnection.connect(self._conninfo) as connection:
            for (statement,) in await (
                await connection.execute(_DROP_ALL, {"schema": self._options.schema})
            ).fetchall():
                await connection.execute(sql.SQL(statement))
            for schema in tenant_registry(self._options):
                table = sql.Identifier(schema, TENANTS_TABLE)
                await connection.execute(sql.SQL("drop table if exists {}").format(table))
        await self._changed()

    def _table_of(self, model: type[BaseModel]) -> str:
        return self._documents.mapping_for(model).table

    async def _find_tables(self, connection: AsyncConnection[Any], pattern: str = _DOCUMENTS) -> list[str]:
        cursor = await connection.execute(_TABLES, {"schema": self._options.schema, "pattern": pattern})
        return [name for (name,) in await cursor.fetchall()]

    async def _truncate(self, connection: AsyncConnection[Any], names: Sequence[str]) -> None:
        if names:
            tables = sql.SQL(", ").join(sql.Identifier(self._options.schema, name) for name in names)
            await connection.execute(sql.SQL("truncate {} cascade").format(tables))

    async def _delete_classes(
        self, connection: AsyncConnection[Any], name: str, classes: list[str], *, others: bool = False
    ) -> None:
        """Delete the documents of some classes that share a table, or of the others."""
        # With row level security, PostgreSQL then refuses instead of leaving out the documents of tenants.
        await apply_access(connection, access_of(await settings_in_use(connection, self._options.schema), None))
        condition = sql.SQL("mt_doc_type <> all(%s)" if others else "mt_doc_type = any(%s)")
        table = sql.Identifier(self._options.schema, name)
        await connection.execute(sql.SQL("delete from {} where {}").format(table, condition), (classes,))
