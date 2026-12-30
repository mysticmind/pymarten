"""Keeps the database in step with the configuration of the store."""

from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection, sql

from pymarten.documents.mapping import DocumentMapping, DocumentRegistry
from pymarten.documents.table import document_parts, document_table
from pymarten.errors import ConfigurationError, SchemaMigrationError, SchemaMismatchError
from pymarten.events.context import find_tag_types
from pymarten.events.flat_tables import TableProjection
from pymarten.events.natural_keys import LookupKey
from pymarten.events.projections import AggregateSource, ProjectionRegistry, members_of
from pymarten.events.registry import EventRegistry
from pymarten.events.slice_index import slice_index_name
from pymarten.events.subscriptions import DeadLetterEvent, Subscription
from pymarten.events.tags import TagTypes
from pymarten.liveness import OwnConnection
from pymarten.options import AutoCreate, StoreOptions
from pymarten.partitioning import ManagedTenantPartitions, RollingPartitions, TenantTable
from pymarten.schema.concurrent import build
from pymarten.schema.creation import document_functions, event_store
from pymarten.schema.flat_tables import flat_table, tenant_table
from pymarten.schema.migration import Migration, SchemaPart, apply, bring_up_to_date, lock_schema, lock_tenants, plan
from pymarten.schema.natural_keys import key_table
from pymarten.schema.partitions import EVENT_TABLES, tenant_sequence
from pymarten.schema.slice_index import slice_index_table
from pymarten.schema.snapshot import TEMPORARY
from pymarten.schema.tenants import (
    check_can_partition,
    check_reserved,
    check_suffixes,
    check_tenant_name,
    continue_sequences,
    drop_partitions,
    lacks_partitions,
    lost_partitions,
    missing_partitions,
    missing_sequences,
    open_registry,
    register_tenants,
    registered_tenants,
    tables_of_tenants,
    tenant_registry,
    with_default_tenant,
    with_suffixes,
)
from pymarten.schema.validation import check_can_update
from pymarten.serialization import JsonSerializer

_PARTITIONS = """
select c.relname from pg_inherits join pg_class c on c.oid = inhrelid join pg_class p on p.oid = inhparent
where p.relnamespace = (select oid from pg_namespace where nspname = %s) and p.relname = %s order by 1
"""


async def update_event_store(
    connection: AsyncConnection[Any],
    options: StoreOptions,
    documents: DocumentRegistry,
    tags: TagTypes,
    natural_keys: Iterable[LookupKey],
) -> None:
    """Create or update the event store as far as the options allow, in the current transaction."""
    if options.auto_create in (AutoCreate.CREATE_OR_UPDATE, AutoCreate.ALL):
        await check_can_update(connection, options, tags)
        await check_can_partition(connection, options)
    tenants = await open_registry(connection, options, options.auto_create)
    parts = _event_parts(options, documents, tags, natural_keys, tenants)
    await bring_up_to_date(connection, options.schema, parts, options.auto_create, options.schema_role)


def _event_parts(
    options: StoreOptions,
    documents: DocumentRegistry,
    tags: TagTypes,
    natural_keys: Iterable[LookupKey],
    tenants: Mapping[str, str],
) -> list[SchemaPart]:
    keys = list(natural_keys)
    return [
        document_functions(options),
        event_store(options, tags, [key.table for key in keys], tenants),
        document_table(documents, documents.mapping_for(DeadLetterEvent), JsonSerializer(options.json), tenants),
        *(key_table(key.table, key.column_type, options) for key in keys),
        *([_definitions_table(options)] if options.track_definitions else []),
    ]


def _definitions_table(options: StoreOptions) -> SchemaPart:
    """The table of .NET that remembers how projections were defined."""
    name, now = "mt_projection_definitions", "timestamp with time zone not null default (transaction_timestamp())"
    columns = (
        "name varchar not null",
        "version integer not null",
        "scheme integer not null default 0",
        "clean jsonb not null",
        "current jsonb not null",
        "history jsonb not null",
        "registered_by varchar",
        "revision integer not null default 1",
        f"created_at {now}",
        f"changed_at {now}",
        f"clean_at {now}",
        f"constraint pk_{name} primary key (name, version)",
    )
    statement = f"create table {TEMPORARY}.{name} ({', '.join(columns)})"
    return SchemaPart((statement,), schema=options.schema_of_events, table=name)


class MartenStorage:
    """Compares the database with what the store needs, and updates it.

    This covers the document types that are registered or have a projection, the tables of projections, and the event
    store if there are event types, tag types, projections or subscriptions. So register everything first.
    """

    def __init__(
        self,
        conninfo: str,
        options: StoreOptions,
        documents: DocumentRegistry,
        events: EventRegistry,
        projections: ProjectionRegistry,
        changed: Callable[[], Awaitable[None]],
    ) -> None:
        self._conninfo = conninfo
        self._options = options
        self._documents = documents
        self._events = events
        self._projections = projections
        self._changed = changed

    async def create_migration(self) -> Migration:
        """Find out how the database differs, without changing it. The result is false if it does not."""
        async with self._connect() as connection:
            return await self._plan(connection, AutoCreate.CREATE_OR_UPDATE)

    async def apply_all_configured_changes_to_database(self, auto_create: AutoCreate | None = None) -> Migration:
        """Create and update everything at once, or fail and change nothing. Returns what was done.

        Indexes with `concurrent=True` on tables that exist come after that, one by one. This is the only thing that
        builds them. It takes until every transaction has ended that began before, in any schema of the database.

        `auto_create` replaces that of the store options. `AutoCreate.NONE` counts as `CREATE_OR_UPDATE` here, so that
        an application can leave its schema alone, and be deployed with a script that calls this.
        """
        allowed = auto_create or self._options.auto_create
        if allowed is AutoCreate.NONE:
            allowed = AutoCreate.CREATE_OR_UPDATE
        migration = await self._apply(allowed)
        if migration.indexes:
            async with await OwnConnection.connect(self._conninfo, autocommit=True) as connection:
                await build(connection, migration.indexes, migration.role)
        if migration:
            await self._changed()
        return migration

    def own_objects(self) -> Sequence[object]:
        """What users have declared, for the store and for projections."""
        return (*self._options.schema_objects, *self._projections.schema_objects)

    async def create_own_objects(self) -> None:
        """Do that for SQL of the user, which can need any of `StoreOptions.schema_objects`, if the options allow."""
        if self._options.auto_create is AutoCreate.CREATE_ONLY:
            await self._apply(AutoCreate.CREATE_ONLY)
        elif self._options.auto_create is not AutoCreate.NONE:
            await self._apply(AutoCreate.CREATE_OR_UPDATE)

    async def _apply(self, allowed: AutoCreate) -> Migration:
        async with self._connect() as connection:
            await lock_schema(connection)
            replace = AutoCreate.ALL if allowed is AutoCreate.ALL else AutoCreate.CREATE_OR_UPDATE
            migration = await self._plan(connection, replace)
            if allowed is AutoCreate.CREATE_ONLY and not migration.creates_only:
                raise SchemaMigrationError(
                    f"AutoCreate.CREATE_ONLY does not allow these changes:\n{migration.update_sql}"
                )
            await apply(connection, migration)
        return migration

    async def apply_rolling_partitions(self) -> list[str]:
        """Add the partitions that `RollingPartitions` need by now, and drop those that are too old.

        Call this regularly, for example once a day. The documents in the dropped partitions are gone. Returns the
        names of these.
        """
        await self.roll_partitions_forward()
        return await self.drop_aged_partitions()

    async def roll_partitions_forward(self) -> None:
        """Only add the partitions that `RollingPartitions` need by now.

        Like any migration, this updates the tables of these document types if their configuration has changed.
        """
        if mappings := [mapping for mapping, _ in self._rolling()]:
            async with self._connect() as connection:
                await self._update(connection, mappings)

    async def drop_aged_partitions(self) -> list[str]:
        """Only drop the partitions that are too old for `RollingPartitions`, with their documents.

        This leaves alone what does not have the name of one, such as those of another kind of period.
        """
        dropped = []
        async with self._connect() as connection:
            await lock_schema(connection)
            for mapping, partitions in self._rolling():
                cursor = await connection.execute(_PARTITIONS, mapping.location)
                for (name,) in await cursor.fetchall():
                    start = partitions.period.start_in(name.removeprefix(f"{mapping.table}_"))
                    if start is not None and start < partitions.oldest:
                        table = sql.Identifier(mapping.schema, name)
                        await connection.execute(sql.SQL("drop table {}").format(table))
                        dropped.append(name)
        return dropped

    async def add_tenants(self, tenants: Iterable[str | UUID] | Mapping[str, str] | Mapping[UUID, str]) -> None:
        """Give tenants partitions of their own. Those that have some keep them.

        This is for `ManagedTenantPartitions`, and for events with `partition_events_by_tenant`, where a tenant gets a
        sequence too.

        Partitions are named after the tenants. If these are not made of letters, digits and _, or if some should share
        a partition, give a mapping instead: ``{"tenant-1": "tenant_1"}``. The names for UUIDs lack the hyphens.

        This also brings the tables that have such partitions up to date, whatever `auto_create` says. With events,
        that is the whole event store. If there are global projections, their events get a partition as well.

        Tables of document types that are not registered here get the partitions too, if they are in a schema of this
        store. So a program that adds tenants need not know what an application stores.
        """
        await self._add_tenants(with_suffixes(self._options, tenants))

    async def provide_tenant(self, tenant: str) -> None:
        """Give a tenant of a `DatabasePool` its partitions if they are missing. These are named as .NET does there."""
        check_tenant_name(tenant)
        self._managed()
        async with self._connect() as connection:
            if tenant in await registered_tenants(connection, self._options):
                sequence = sql.Identifier(self._options.schema_of_events, tenant_sequence(tenant)).as_string(connection)
                found = await connection.execute("select to_regclass(%s) is not null", (sequence,))
                complete = not self._options.partition_events_by_tenant or await found.fetchone() == (True,)
                if complete and not await lacks_partitions(connection, self._documents.schemas, tenant):
                    return
        await self._add_tenants({tenant: tenant}, any_character=True)

    async def _add_tenants(self, wanted: dict[str, str], *, any_character: bool = False) -> None:
        check_reserved(wanted)
        if self._options.partition_events_by_tenant and self._projections.global_aggregates:
            wanted = with_default_tenant(wanted)
        managed = self._managed()
        tables = [mapping.location for mapping in managed]
        tables += [(self._options.schema, found.table.name) for found in self._tenant_tables]
        if by_events := self._options.partition_events_by_tenant:
            names = (*EVENT_TABLES, tenant_sequence("").removesuffix("_"))
            tables += [(self._options.schema_of_events, name) for name in names]
        check_suffixes(wanted.values(), [name for _, name in tables], any_character=any_character)
        async with self._connect() as connection:
            await lock_tenants(connection, self._options.schema)
            await lock_schema(connection)
            await open_registry(connection, self._options, AutoCreate.CREATE_OR_UPDATE)
            if by_events:
                await check_can_update(connection, self._options, self._tags)
                await check_can_partition(connection, self._options)
            await register_tenants(connection, self._options, wanted, tables)
            role, schemas = self._options.schema_role, self._documents.schemas
            lost = await lost_partitions(connection, self._options, schemas)
            await apply(connection, Migration(updates=tuple(lost), role=role))
            if by_events:
                tenants = await registered_tenants(connection, self._options)
                made = await missing_sequences(connection, self._options, tenants)
                parts = _event_parts(
                    self._options, self._documents, self._tags, self._projections.natural_keys, tenants
                )
                await bring_up_to_date(connection, self._options.schema, parts, AutoCreate.CREATE_OR_UPDATE, role)
                await continue_sequences(connection, self._options, made)
            await self._update(connection, managed)
            known = [self._documents.mapping_for(model).location for model in self._documents.models]
            updates = await missing_partitions(connection, self._options, schemas, [*known, *tables])
            await apply(connection, Migration(updates=tuple(updates), role=role))

    async def remove_tenants(self, suffixes: Iterable[str]) -> None:
        """Drop the partitions that `add_tenants` made, **with all documents and events in them**, and their tenants.

        These are the names of partitions, which are not always those of tenants. To delete the rest that a tenant has
        too, such as documents in tables without partitions, use `store.clean.delete_all_tenant_data()`.
        """
        self._managed()
        async with self._connect() as connection:
            await lock_schema(connection)
            tables = await tables_of_tenants(connection, self._options, self._documents.schemas)
            await open_registry(connection, self._options, AutoCreate.NONE)
            await drop_partitions(connection, self._options, list(suffixes), tables)

    @property
    def _tenant_tables(self) -> list[TenantTable]:
        return [found for found in self._options.schema_objects if isinstance(found, TenantTable)]

    def _managed(self) -> list[DocumentMapping[Any]]:
        if not tenant_registry(self._options):
            raise ConfigurationError(
                "this needs StoreOptions with partition_tenants=ManagedTenantPartitions() or"
                " partition_events_by_tenant=True"
            )
        mappings = [self._documents.mapping_for(model) for model in self._documents.models]
        return [mapping for mapping in mappings if isinstance(mapping.partitions, ManagedTenantPartitions)]

    async def _update(self, connection: AsyncConnection[Any], mappings: Iterable[DocumentMapping[Any]]) -> None:
        """Bring the tables of some documents up to date."""
        tenants = await registered_tenants(connection, self._options)
        parts = [tenant_table(found, tenants) for found in self._tenant_tables]
        serializer = JsonSerializer(self._options.json)
        for mapping in mappings:
            for part in document_parts(self._documents, mapping, self._options, serializer, tenants):
                if part not in parts:
                    parts.append(part)
        await bring_up_to_date(
            connection, self._options.schema, parts, AutoCreate.CREATE_OR_UPDATE, self._options.schema_role
        )

    def _rolling(self) -> list[tuple[DocumentMapping[Any], RollingPartitions]]:
        mappings = [self._documents.mapping_for(model) for model in self._documents.models]
        return [(found, found.partitions) for found in mappings if isinstance(found.partitions, RollingPartitions)]

    async def assert_database_matches_configuration(self) -> None:
        """Fail with `SchemaMismatchError`, which lists the changes that are missing, if the database differs."""
        if migration := await self.create_migration():
            obstacles = "".join(f"{obstacle}\n" for obstacle in migration.obstacles)
            raise SchemaMismatchError(f"the database needs these changes:\n{obstacles}{migration.update_sql}")

    async def write_migration_file(self, path: str | Path) -> None:
        """Write the changes the database needs as an SQL script, and next to it one that undoes them.

        For ``1.orders.sql``, that is ``1.orders.drop.sql``. It cannot bring back data that was dropped.
        """
        migration = await self.create_migration()
        if migration.obstacles:
            raise SchemaMigrationError(f"no script can update the schema: {'; '.join(migration.obstacles)}")
        path = Path(path)
        path.write_text(migration.update_sql, encoding="utf-8")
        path.with_name(f"{path.stem}.drop{path.suffix}").write_text(migration.rollback_sql, encoding="utf-8")

    async def to_database_script(self) -> str:
        """The SQL that creates everything in an empty database."""
        async with self._connect() as connection:
            return (await self._plan(connection, AutoCreate.CREATE_OR_UPDATE, from_nothing=True)).update_sql

    @asynccontextmanager
    async def _connect(self) -> AsyncGenerator[AsyncConnection[Any]]:
        # Not from the pool, which is only there while the store is open.
        async with await OwnConnection.connect(self._conninfo) as connection:
            yield connection

    async def _plan(
        self, connection: AsyncConnection[Any], auto_create: AutoCreate, *, from_nothing: bool = False
    ) -> Migration:
        if self._has_events and not from_nothing:
            await check_can_update(connection, self._options, self._tags)
            await check_can_partition(connection, self._options)
        migration = Migration(role=self._options.schema_role)
        tenants = {} if from_nothing else await registered_tenants(connection, self._options)
        parts = self._parts(tenants)
        return migration + await plan(connection, self._options.schema, parts, auto_create, from_nothing=from_nothing)

    @property
    def _tags(self) -> TagTypes:
        return find_tag_types(self._options, self._events, self._projections)

    @property
    def _has_events(self) -> bool:
        projections = self._projections
        used = bool(projections.inline or projections.asynchronous or self._tags)
        return used or self._events.has_own_types or self._options.partition_events_by_tenant

    def _parts(self, tenants: Mapping[str, str]) -> list[SchemaPart]:
        """All that the store needs."""
        options, serializer = self._options, JsonSerializer(self._options.json)
        keys = self._projections.natural_keys
        parts = _event_parts(options, self._documents, self._tags, keys, tenants) if self._has_events else []
        for source in (*self._projections.inline, *self._projections.asynchronous):
            if isinstance(source, AggregateSource) and source.grouping is not None and source.grouping.slice_index:
                id_type = self._documents.mapping_for(source.aggregate_type).id_type
                parts.append(slice_index_table(slice_index_name(source), id_type, options))
        for model in self._documents.models:
            # Its table is a part of the event store.
            if model is not DeadLetterEvent:
                mapping = self._documents.mapping_for(model)
                # Several documents need the same functions.
                parts += [
                    part
                    for part in document_parts(self._documents, mapping, options, serializer, tenants)
                    if part not in parts
                ]
        parts += [replace(part, schema=schema) for schema, part in tenant_registry(options).items()]
        for found in (*options.schema_objects, *self._projections.schema_objects):
            if isinstance(found, str):
                parts.append(SchemaPart((found.replace("{schema}", TEMPORARY),)))
            elif isinstance(found, TenantTable):
                parts.append(tenant_table(found, tenants))
            else:
                parts.append(flat_table(found))
        for runnable in (*self._projections.inline, *self._projections.asynchronous):
            if isinstance(runnable, Subscription):
                continue
            for member in members_of(runnable):
                if isinstance(member, TableProjection):
                    parts.append(flat_table(member.table, member.hypertable))
        return parts
