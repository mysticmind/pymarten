"""Copies an event store whose tenants share a sequence into one with partitions for tenants."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Collection
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from psycopg import AsyncConnection, sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row

from pymarten.errors import ConfigurationError, EventMigrationError
from pymarten.events.high_water import HIGH_WATER_MARK
from pymarten.events.model import Event, StreamState
from pymarten.expressions import col, fields
from pymarten.liveness import OwnConnection
from pymarten.options import TenancyStyle
from pymarten.schema.creation import table_exists

if TYPE_CHECKING:
    from pymarten.store import DocumentStore

_LOG = "mt_tenant_migration_log"

# Numbers that failed saves have used up are only marked for daemons, which do not wait for those of copied events.
_INVENTORY = """
select tenant_id, coalesce(e.count, 0) as event_count, coalesce(s.count, 0) as stream_count,
       coalesce(e.last, 0) as last_sequence
from (select tenant_id, count(*), max(seq_id) as last from {events} where type <> 'tombstone' group by 1) e
full join (select tenant_id, count(*) from {streams} group by 1) s using (tenant_id)
where %(tenants)s::text[] is null or tenant_id = any(%(tenants)s) order by tenant_id
"""

_CREATE_LOG = """
create table if not exists {log} (
    tenant_id varchar not null primary key, source_max_seq_id bigint not null, event_count bigint not null,
    stream_count bigint not null, started timestamp with time zone not null default (transaction_timestamp()),
    completed timestamp with time zone
)
"""

_NOTE = """
insert into {log} (tenant_id, source_max_seq_id, event_count, stream_count, completed)
values (%(tenant)s, %(last)s, %(events)s, %(streams)s, clock_timestamp())
on conflict (tenant_id) do update set source_max_seq_id = excluded.source_max_seq_id, started = excluded.started,
    event_count = excluded.event_count, stream_count = excluded.stream_count, completed = excluded.completed
"""

# Only for tools that still look at one mark for the whole store.
_RAISE_MARK = """
insert into {progression} as p (name, last_seq_id) values (%(name)s, %(last)s)
on conflict (name) do update set last_seq_id = greatest(p.last_seq_id, excluded.last_seq_id)
"""


@dataclass(frozen=True, slots=True, kw_only=True)
class TenantToMigrate:
    """What a tenant has in the old event store."""

    tenant_id: str
    event_count: int
    stream_count: int
    last_sequence: int
    is_completed: bool
    """Whether an earlier run has copied it, so that it is left out now."""


@dataclass(frozen=True, slots=True, kw_only=True)
class TenantMigrationResult:
    migrated: list[str]
    skipped: list[str]
    """Those that an earlier run had copied."""
    event_count: int


class ConjoinedToPartitionedMigration:
    """Copies all events into a new store with `StoreOptions.partition_events_by_tenant`, one tenant after another::

        migration = ConjoinedToPartitionedMigration(old_store, new_store)
        for tenant in await migration.build_plan():
            print(tenant.tenant_id, tenant.event_count)
        await migration.execute()

    Both stores must be open, and know all types of events. Stop everything that appends to the old one before, which is
    not changed, so you can go back to it. The new one needs a schema or database of its own.

    Events keep their sequence numbers, so what other systems have noted stays right. Projections are not copied:
    let a daemon of the new store build them, and rebuild those that are inline.

    Each tenant is copied in one transaction. If this fails, run it again, and it goes on with the first tenant that is
    missing. Tenants that have no partitions yet get some with their own name. If a name cannot be that of a partition,
    call `new_store.storage.add_tenants` with another one before.
    """

    def __init__(
        self,
        source: DocumentStore,
        target: DocumentStore,
        *,
        tenants: Collection[str] | None = None,
        batch_size: int = 1000,
    ) -> None:
        """Only copies these `tenants`, if given."""
        if batch_size < 1:
            raise ConfigurationError("batch_size must be at least 1")
        self._source, self._target = source, target
        self._tenants = None if tenants is None else list(tenants)
        self._batch_size = batch_size
        self._check()

    def _check(self) -> None:
        source, target = self._source.options, self._target.options
        if source.tenancy is not TenancyStyle.CONJOINED or source.partition_events_by_tenant:
            raise ConfigurationError(
                "the old store must have TenancyStyle.CONJOINED, and no partitions for tenants yet"
            )
        if not target.partition_events_by_tenant:
            raise ConfigurationError("the new store must have partition_events_by_tenant=True")
        if source.stream_identity is not target.stream_identity:
            raise ConfigurationError("both stores must have the same stream_identity")
        if lost := source.recorded_event_metadata - target.recorded_event_metadata:
            names = ", ".join(sorted(kind.name for kind in lost))
            raise ConfigurationError(
                f"the new store must have {names} in its event_metadata, or loses that of the old one"
            )
        if _place(self._source) == _place(self._target):
            raise ConfigurationError("the new store must have a schema or database of its own")

    async def build_plan(self) -> list[TenantToMigrate]:
        """The tenants of the old store, without copying anything."""
        async with await self._connect(self._target) as connection:
            completed = set[str]()
            if await table_exists(connection, self._target.options.schema_of_events, _LOG):
                query = sql.SQL("select tenant_id from {} where completed is not null").format(self._log)
                completed = {tenant for (tenant,) in await (await connection.execute(query)).fetchall()}
        schema = self._source.options.schema_of_events
        inventory = sql.SQL(_INVENTORY).format(
            events=sql.Identifier(schema, "mt_events"), streams=sql.Identifier(schema, "mt_streams")
        )
        async with (
            await self._connect(self._source) as connection,
            connection.cursor(row_factory=dict_row) as cursor,
        ):
            await cursor.execute(inventory, {"tenants": self._tenants})
            return [
                TenantToMigrate(**row, is_completed=row["tenant_id"] in completed) for row in await cursor.fetchall()
            ]

    async def execute(self) -> TenantMigrationResult:
        """Copy every tenant that is not in the new store yet."""
        plan = await self.build_plan()
        pending = [each for each in plan if not each.is_completed]
        known = await self._target.fetch_tenants()
        if new := [each.tenant_id for each in pending if each.tenant_id not in known]:
            await self._target.storage.add_tenants(new)
        async with await self._connect(self._target) as connection:
            await connection.execute(sql.SQL(_CREATE_LOG).format(log=self._log))
        for each in pending:
            await self._copy(each)
        return TenantMigrationResult(
            migrated=[each.tenant_id for each in pending],
            skipped=[each.tenant_id for each in plan if each.is_completed],
            event_count=sum(each.event_count for each in pending),
        )

    async def _copy(self, tenant: TenantToMigrate) -> None:
        async with await self._connect(self._target) as connection:
            copied = await self._target.import_events(
                self._streams(tenant.tenant_id),
                self._events(tenant.tenant_id),
                tenant=tenant.tenant_id,
                keep_sequences=True,
                connection=connection,
            )
            if copied != tenant.event_count:
                raise EventMigrationError(
                    f"tenant {tenant.tenant_id!r} had {tenant.event_count} events at first, but {copied} when they were"
                    " copied; stop what appends to the old store, and run this again"
                )
            values = {
                "tenant": tenant.tenant_id,
                "last": tenant.last_sequence,
                "events": tenant.event_count,
                "streams": tenant.stream_count,
                "name": HIGH_WATER_MARK,
            }
            await connection.execute(sql.SQL(_NOTE).format(log=self._log), values)
            progression = sql.Identifier(self._target.options.schema_of_events, "mt_event_progression")
            await connection.execute(sql.SQL(_RAISE_MARK).format(progression=progression), values)

    async def _streams(self, tenant: str) -> AsyncGenerator[StreamState]:
        stream = fields(StreamState)
        async with self._source.query_session(tenant=tenant) as session:
            query = session.events.query_stream_states().order_by(stream.id)
            page = await query.limit(self._batch_size).to_list()
            while page:
                for each in page:
                    yield each
                page = await query.where(col(stream.id) > page[-1].id).limit(self._batch_size).to_list()

    async def _events(self, tenant: str) -> AsyncGenerator[Event[Any]]:
        event = fields(Event)
        async with self._source.query_session(tenant=tenant) as session:
            query = session.events.query_all_raw_events().include_archived().include_tags().order_by(event.sequence)
            page = await query.limit(self._batch_size).to_list()
            while page:
                for each in page:
                    yield each
                page = await query.where(event.sequence > page[-1].sequence).limit(self._batch_size).to_list()

    @property
    def _log(self) -> sql.Identifier:
        return sql.Identifier(self._target.options.schema_of_events, _LOG)

    @staticmethod
    async def _connect(store: DocumentStore) -> AsyncConnection[Any]:
        return await OwnConnection.connect(store._conninfo)


def _place(store: DocumentStore) -> tuple[object, ...]:
    settings = conninfo_to_dict(store._conninfo)
    return (*(str(settings.get(name) or "") for name in ("host", "port", "dbname")), store.options.schema_of_events)
