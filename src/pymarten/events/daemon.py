"""The async daemon: runs projections and subscriptions in the background."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum, auto
from itertools import batched
from types import TracebackType
from typing import Any, LiteralString, Self

from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row, scalar_row
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel

from pymarten.connection import SessionConnection
from pymarten.documents.storage import DocumentStorage
from pymarten.errors import ConfigurationError, ProjectionsBehindError
from pymarten.events.context import EventStoreContext
from pymarten.events.high_water import HighWaterDetector
from pymarten.events.model import Event
from pymarten.events.projections import Runnable
from pymarten.events.subscriptions import (
    ChangeListener,
    EventRange,
    StartFrom,
    StartKind,
    Subscription,
    SubscriptionController,
)
from pymarten.events.tombstones import TombstoneWriter
from pymarten.naming import type_alias
from pymarten.options import DEFAULT_TENANT
from pymarten.session import ProjectionSession, SubscriptionSession

logger = logging.getLogger(__name__)

_LONGEST_RETRY = 60.0
_WAIT_POLLING = 0.1
_PARKED = "mt_parked_identities"
_FLOORS = "mt_event_projection_floors"

_LOAD = """
select e.*, e.data::text as json from {events} e {filter}
where e.seq_id > %(after)s and e.seq_id <= %(up_to)s and e.type = any(%(types)s)
    and (%(archived)s or not e.is_archived) and not e.is_skipped
order by e.seq_id limit %(limit)s
"""
_STREAM_TYPE = "join {streams} s on s.id = e.stream_id and s.type = %(stream_type)s"


class DaemonMode(Enum):
    SOLO = auto()
    """This is the only process with a daemon."""
    HOT_COLD = auto()
    """Several processes have one. Each projection runs in one of them, and moves to another if that one stops."""


@dataclass(frozen=True, slots=True, kw_only=True)
class DaemonOptions:
    """Settings of the daemon. The defaults are those of .NET."""

    mode: DaemonMode = DaemonMode.SOLO
    batch_size: int = 500
    """The most events in one transaction."""
    fast_polling: timedelta = timedelta(milliseconds=250)
    """How soon to look for more events after finding some."""
    slow_polling: timedelta = timedelta(seconds=1)
    """How soon to look for events after finding none."""
    stale_gap_after: timedelta = timedelta(seconds=3)
    """How long to wait for missing events, before finding out whether they can still arrive."""
    lock_id: int = 4444
    """Must be the same in all processes that share the work, and different in others."""
    drain_timeout: timedelta = timedelta(seconds=5)
    """How long stopping waits for work that is under way. After that, it is undone."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ProjectionProgress:
    """How far an async projection, or the high water mark, has come."""

    name: str
    sequence: int
    last_updated: datetime | None


def shard_name(projection: Runnable | Subscription) -> str:
    """The name under which .NET records progress."""
    name = projection.versioned_name if isinstance(projection, Subscription) else projection.name
    return f"{name}:All"


def lock_id_for(schema: str, shard: str, base: int) -> int:
    """The advisory lock of a shard, as .NET computes it, so that daemons on both sides share the work."""
    hashes = [(5381 << 16) + 5381] * 2
    encoded = f"{schema}:{shard}".encode("utf-16-le")
    for index, pair in enumerate(batched(encoded, 2, strict=True)):
        unit, side = int.from_bytes(pair, "little"), index % 2
        hashes[side] = ((hashes[side] * 33) ^ unit) & 0xFFFFFFFF
    return _signed(abs(_signed(hashes[0] + hashes[1] * 1566083941)) + base)


def _signed(number: int) -> int:
    """As a 32-bit integer in .NET."""
    return (number + 0x80000000) % 0x100000000 - 0x80000000


async def read_progress(context: EventStoreContext) -> list[ProjectionProgress]:
    await context.prepare()
    query = sql.SQL("select name, coalesce(last_seq_id, 0) as sequence, last_updated from {} order by name")
    async with context.connect() as connection, connection.cursor(row_factory=dict_row) as cursor:
        await cursor.execute(query.format(context.table("mt_event_progression")))
        return [ProjectionProgress(**row) for row in await cursor.fetchall()]


async def wait_for_projections(context: EventStoreContext, limit: timedelta) -> None:
    """Wait until all async projections have applied the events that are stored now."""
    names = {shard_name(projection) for projection in context.projections.asynchronous}
    await context.prepare()
    async with context.connect() as connection:
        target = await _last_event(context, connection)
    behind: dict[str, int] = {}
    try:
        async with asyncio.timeout(limit.total_seconds()):
            while True:
                progress = {row.name: row.sequence for row in await read_progress(context)}
                behind = {name: progress.get(name, 0) for name in sorted(names) if progress.get(name, 0) < target}
                if not behind:
                    return
                await asyncio.sleep(_WAIT_POLLING)
    except TimeoutError:
        raise ProjectionsBehindError(target, behind) from None


async def _last_event(context: EventStoreContext, connection: AsyncConnection[Any]) -> int:
    query = sql.SQL("select coalesce(max(seq_id), 0) from {}").format(context.table("mt_events"))
    async with connection.cursor(row_factory=scalar_row) as cursor:
        await cursor.execute(query)
        return int(await cursor.fetchone() or 0)


@dataclass(slots=True, eq=False)
class _Shard:
    """One projection or subscription, as the daemon runs it."""

    projection: Runnable | Subscription
    name: str
    lock_id: int
    owned: bool = False
    """Whether this process runs it."""
    first_mark: int | None = None
    """The high water mark when this process first owned it, since the daemon was started."""
    begun: bool = False
    """Whether it was brought to where it starts, since then."""
    position: int = 0
    rewound: bool = False
    error: Exception | None = None
    wake: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass(frozen=True, slots=True)
class _Delivery:
    """What a subscription did with some events."""

    session: SubscriptionSession
    listener: ChangeListener | None
    failure: tuple[Exception, int] | None


class ProjectionDaemon:
    """Runs the async projections and subscriptions of a store. Get one from `DocumentStore.projection_daemon`.

    Use it as a context manager to run them in the background::

        async with store.projection_daemon():
            await serve()

    Events are applied in order, each exactly once. A projection that fails is tried again, after a delay that grows to
    a minute, and does not hold up the others.
    """

    def __init__(
        self,
        conninfo: str,
        context: EventStoreContext,
        storage: DocumentStorage,
        tombstones: TombstoneWriter,
        options: DaemonOptions,
    ) -> None:
        self._conninfo = conninfo
        self._context = context
        self._storage = storage
        self._tombstones = tombstones
        self._options = options
        self._shards = [
            _Shard(projection, name, lock_id_for(context.options.schema, name, options.lock_id))
            for projection in context.projections.asynchronous
            for name in [shard_name(projection)]
        ]
        lock_ids = [options.lock_id, *(shard.lock_id for shard in self._shards)]
        self._high_water = HighWaterDetector(context, options.stale_gap_after, lock_ids)
        self._mark = 0
        # Finds new events and holds the locks of the shards. It has only one user at a time.
        self._watcher: AsyncConnection[Any] | None = None
        self._watcher_lock = asyncio.Lock()
        self._looked = asyncio.Event()
        """Set once the daemon has looked for events, after it was started."""
        self._stopping = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    @property
    def failures(self) -> dict[str, Exception]:
        """Why projections and subscriptions that wait to be tried again failed, by name."""
        return {shard.name.removesuffix(":All"): shard.error for shard in self._shards if shard.error is not None}

    @property
    def running(self) -> list[str]:
        """The names of the projections and subscriptions that this process runs in the background."""
        return [shard.name.removesuffix(":All") for shard in self._shards if shard.owned]

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self.stop()

    async def start(self) -> None:
        """Run everything in the background, until `stop`.

        Subscriptions that start from the present receive the events that are appended after this returns.
        """
        if self._task is not None:
            raise ConfigurationError("the daemon has already been started")
        await self._context.prepare()
        self._stopping.clear()
        for shard in self._shards:
            shard.first_mark, shard.begun = None, False
        self._task, looked = asyncio.create_task(self._run()), asyncio.Event()
        self._looked = looked
        waiter = asyncio.create_task(looked.wait())
        try:
            await asyncio.wait({self._task, waiter}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            await self.stop()
            raise
        finally:
            waiter.cancel()

    async def stop(self) -> None:
        """Finish the work that is under way, and let other processes take over."""
        if self._task is None:
            return
        task, self._task = self._task, None
        self._stopping.set()
        for shard in self._shards:
            shard.wake.set()
        try:
            _, unfinished = await asyncio.wait({task}, timeout=self._options.drain_timeout.total_seconds())
            if unfinished:
                logger.warning("The daemon did not finish its work in time, and undoes it")
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def catch_up(self, timeout: timedelta = timedelta(minutes=1)) -> None:  # noqa: ASYNC109
        """Apply all events that are stored now, and return. This needs no daemon in the background.

        Unlike in the background, an error in a projection is raised.
        """
        async with asyncio.timeout(timeout.total_seconds()), self._connections() as connect:
            await self._context.prepare()
            async with self._watching() as watcher:
                target = await _last_event(self._context, watcher)
                while (mark := await self._high_water.detect(watcher)) < target:  # noqa: ASYNC110
                    await asyncio.sleep(self._options.fast_polling.total_seconds())
            for shard in self._shards:
                position = await self._begin(connect, shard, mark, catching_up=True)
                while position < mark:
                    position = await self._advance(connect, shard, mark)

    async def rebuild(self, projection: str | type) -> None:
        """Delete what a projection has stored, and build it again from all events.

        Name the projection, or give its class or the type of its documents. Everything happens in one transaction, so
        others see the old documents until it is done, and keep them if it fails. An async projection goes on after it.
        While an inline projection is rebuilt, no events can be appended.
        """
        runnable = self._context.projections.find(projection)
        inline = runnable in self._context.projections.inline
        await self._prepare(runnable)
        async with self._connections() as connect, self._transaction(connect) as (held, connection):
            if inline:
                # Waits for saves under way. Those that follow see the rebuilt documents.
                lock = sql.SQL("lock table {} in share row exclusive mode")
                await connection.execute(lock.format(self._context.table("mt_events")))
                target = await _last_event(self._context, connection)
            else:
                position = await self._claim(connection, shard_name(runnable))
                async with self._watching() as watcher:
                    target = max(position, await self._high_water.detect(watcher))
            for model in runnable.teardown_documents():
                table = await self._storage.table(model)
                await connection.execute(
                    sql.SQL("delete from {}").format(sql.Identifier(table.schema, table.mapping.table))
                )
            await self._forget_parked(connection, runnable)
            position = await self._floor(connection, runnable) or 0
            while position < target:
                page = await self._load(connection, runnable, position, target)
                await self._project(held, connection, runnable, page)
                position = page.sequence_ceiling
            if not inline:
                await self._record(connection, shard_name(runnable), position)

    async def rewind_subscription(
        self, subscription: str | type, *, after: int = 0, since: datetime | None = None
    ) -> None:
        """Repeat all events after a sequence number, or since a time, for a subscription given by its name or class.

        If the subscription started from its first run, events before that are not repeated. If another process runs it,
        that one notices when the next event is appended.
        """
        runnable = self._context.projections.find_subscription(subscription)
        await self._context.prepare()
        async with self._connections() as connect, self._transaction(connect) as (_, connection):
            position = await self._claim(connection, shard_name(runnable))
            if since is not None:
                after = await self._before(connection, since, position)
            floor = await self._floor(connection, runnable) or 0
            await self._record(connection, shard_name(runnable), min(position, max(after, floor)))
        for shard in self._shards:
            if shard.projection is runnable:
                shard.rewound = True
                shard.wake.set()

    # The background

    async def _run(self) -> None:
        try:
            async with self._connections() as connect, asyncio.TaskGroup() as group:
                group.create_task(self._watch())
                for shard in self._shards:
                    group.create_task(self._work(connect, shard))
        finally:
            await self._forget_watcher()

    async def _watch(self) -> None:
        """Keep looking for new events, and for shards that nobody runs."""
        while not self._stopping.is_set():
            delay = self._options.slow_polling
            try:
                async with self._watching() as watcher:
                    await self._seek_shards(watcher)
                    if self.running:
                        mark = await self._high_water.detect(watcher)
                        if mark > self._mark:
                            self._mark, delay = mark, self._options.fast_polling
                            for shard in self._shards:
                                shard.wake.set()
                        for shard in self._shards:
                            if shard.owned and shard.first_mark is None:
                                shard.first_mark = mark
                                shard.wake.set()
            except Exception:
                logger.exception("The daemon cannot look for new events, and will try again")
                await self._forget_watcher()
            self._looked.set()
            await self._pause(delay.total_seconds())

    async def _seek_shards(self, watcher: AsyncConnection[Any]) -> None:
        for shard in self._shards:
            if shard.owned:
                continue
            if self._options.mode is DaemonMode.HOT_COLD:
                cursor = await watcher.execute("select pg_try_advisory_lock(%s)", (shard.lock_id,))
                if not (row := await cursor.fetchone()) or not row[0]:
                    continue
                logger.info("The daemon in this process now runs %s", shard.name)
            shard.owned, shard.position = True, 0
            shard.wake.set()

    async def _work(self, connect: _Connect, shard: _Shard) -> None:
        """Apply events to one projection whenever there are any."""
        failures = 0
        while not self._stopping.is_set():
            await shard.wake.wait()
            shard.wake.clear()
            while shard.owned and shard.first_mark is not None and not self._stopping.is_set():
                try:
                    if not shard.begun:
                        shard.position = await self._begin(connect, shard, shard.first_mark)
                        shard.begun = True
                    if shard.position >= self._mark and not shard.rewound:
                        shard.error, failures = None, 0
                        break
                    shard.rewound = False
                    shard.position = await self._advance(connect, shard, self._mark)
                except Exception as error:
                    shard.error = error
                    delay = min(2.0**failures, _LONGEST_RETRY)
                    failures += 1
                    logger.exception("%s failed. It will be tried again in %s seconds", shard.name, delay)
                    await self._pause(delay)
                else:
                    shard.error, failures = None, 0

    async def _pause(self, seconds: float) -> None:
        await asyncio.wait({waiter := asyncio.ensure_future(self._stopping.wait())}, timeout=seconds)
        waiter.cancel()

    # Applying events

    async def _advance(self, connect: _Connect, shard: _Shard, up_to: int) -> int:
        """Apply the next events, and return how far the projection is now."""
        projection = shard.projection
        await self._prepare(projection)
        delivery: _Delivery | None = None
        async with self._transaction(connect) as (held, connection):
            position = await self._claim(connection, shard.name)
            if position >= up_to:
                return position
            page = await self._load(connection, projection, position, up_to)
            position = page.sequence_ceiling
            if not isinstance(projection, Subscription):
                await self._refuse_parked(connection, projection)
                await self._project(held, connection, projection, page)
            elif page.events:
                delivery = await self._deliver(held, connection, projection, page)
                if delivery.failure is not None:
                    _, position = delivery.failure
            await self._record(connection, shard.name, position)
        if delivery is not None:
            if delivery.listener is not None:
                await delivery.listener.after_commit(delivery.session)
            if delivery.failure is not None:
                raise delivery.failure[0]
        return position

    async def _prepare(self, projection: Runnable | Subscription) -> None:
        """Do what cannot be done within the transaction."""
        await self._context.prepare()
        if not isinstance(projection, Subscription):
            for model in projection.teardown_documents():
                await self._storage.table(model)

    async def _begin(self, connect: _Connect, shard: _Shard, mark: int, *, catching_up: bool = False) -> int:
        """Bring a shard to where it starts, unless it has been further, and return where it is."""
        projection = shard.projection
        await self._context.prepare()
        async with self._transaction(connect) as (_, connection):
            position = await self._claim(connection, shard.name)
            start = projection.start_from if isinstance(projection, Subscription) else StartFrom.beginning()
            if start.kind is StartKind.PRESENT:
                floor = None if catching_up and position else mark
            elif (floor := await self._floor(connection, projection)) is None:
                # As in .NET, a floor in the database wins over all of these.
                match start.kind:
                    case StartKind.FIRST_RUN:
                        floor = await self._pin_floor(connection, projection, mark)
                    case StartKind.SEQUENCE:
                        floor = start.after
                    case StartKind.TIME if start.since is not None and not position:
                        floor = await self._before(connection, start.since, mark)
            if floor is not None and floor > position:
                position = floor
                await self._record(connection, shard.name, position)
        return position

    async def _floor(self, connection: AsyncConnection[Any], projection: Runnable | Subscription) -> int | None:
        """The event after which a projection starts, if someone stored that in the database."""
        if not await self._exists(connection, _FLOORS):
            return None
        query = sql.SQL("select floor from {} where name = %s and tenant_id = ''").format(self._context.table(_FLOORS))
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, (projection.name,))
            floor: int | None = await cursor.fetchone()
        return floor

    async def _pin_floor(
        self, connection: AsyncConnection[Any], projection: Runnable | Subscription, mark: int
    ) -> int | None:
        query = sql.SQL("insert into {} (name, tenant_id, floor) values (%s, '', %s) on conflict do nothing")
        await connection.execute(query.format(self._context.table(_FLOORS)), (projection.name, mark))
        # Not in one statement, which would not see the floor of another process that was faster.
        return await self._floor(connection, projection)

    async def _before(self, connection: AsyncConnection[Any], since: datetime, otherwise: int) -> int:
        """The sequence number before the first event since a time."""
        query = sql.SQL("select min(seq_id) - 1 from {} where timestamp >= %s").format(self._context.table("mt_events"))
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, (since,))
            before: int | None = await cursor.fetchone()
        return otherwise if before is None else before

    async def _claim(self, connection: AsyncConnection[Any], name: str) -> int:
        """Lock the progress of a shard and return it. This is why no event is applied twice, whoever else tries to."""
        table = self._context.table("mt_event_progression")
        await connection.execute(
            sql.SQL("insert into {} (name, last_seq_id) values (%s, 0) on conflict (name) do nothing").format(table),
            (name,),
        )
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(
                sql.SQL("select last_seq_id from {} where name = %s for update").format(table), (name,)
            )
            return int(await cursor.fetchone() or 0)

    async def _refuse_parked(self, connection: AsyncConnection[Any], projection: Runnable) -> None:
        """Do not run a projection that has parked documents.

        .NET sets documents aside when they fail, and later resumes each where it stopped. We would skip those events.
        """
        if await self._parked(connection, "select count(*) from {} where projection_name = %s", projection):
            raise ConfigurationError(
                f"{projection.name} has parked documents, which only the daemon of .NET can handle; replay or discard"
                " them there, or rebuild the projection here"
            )

    async def _forget_parked(self, connection: AsyncConnection[Any], projection: Runnable) -> None:
        await self._parked(connection, "delete from {} where projection_name = %s", projection)

    async def _parked(self, connection: AsyncConnection[Any], query: LiteralString, projection: Runnable) -> int:
        if not await self._exists(connection, _PARKED):
            return 0
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(sql.SQL(query).format(self._context.table(_PARKED)), (projection.name,))
            return int(await cursor.fetchone() or 0) if cursor.description else 0

    async def _exists(self, connection: AsyncConnection[Any], table: str) -> bool:
        """Whether the schema has a table that early versions of Marten 10 did not create."""
        query = "select exists (select from pg_tables where schemaname = %s and tablename = %s)"
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, (self._context.options.schema, table))
            return bool(await cursor.fetchone())

    async def _record(self, connection: AsyncConnection[Any], name: str, position: int) -> None:
        query = sql.SQL("update {} set last_seq_id = %s, last_updated = transaction_timestamp() where name = %s")
        await connection.execute(query.format(self._context.table("mt_event_progression")), (position, name))

    async def _load(
        self, connection: AsyncConnection[Any], projection: Runnable | Subscription, after: int, up_to: int
    ) -> EventRange:
        """The next events, at most as many as fit in one batch."""
        subscription = projection if isinstance(projection, Subscription) else None
        limit = (subscription and subscription.batch_size) or self._options.batch_size
        stream_type = subscription and subscription.stream_type
        types = tuple(projection.event_types) or (BaseModel,)
        values = {
            "after": after,
            "up_to": up_to,
            "types": self._context.registry.aliases_of(types),
            "archived": subscription is not None and subscription.include_archived_events,
            "stream_type": type_alias(stream_type.__name__) if stream_type else None,
            "limit": limit,
        }
        join = sql.SQL("").format()
        if stream_type:
            join = sql.SQL(_STREAM_TYPE + (" and s.tenant_id = e.tenant_id" if self._context.conjoined else "")).format(
                streams=self._context.table("mt_streams")
            )
        query = sql.SQL(_LOAD).format(events=self._context.table("mt_events"), filter=join)
        async with connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, values)
            events = [self._context.read_event(row) for row in await cursor.fetchall()]
        return EventRange(after, events[-1].sequence if len(events) == limit else up_to, events)

    async def _project(
        self, held: SessionConnection, connection: AsyncConnection[Any], projection: Runnable, page: EventRange
    ) -> None:
        tenants: dict[str, list[Event[Any]]] = {}
        for event in page.events:
            tenants.setdefault(event.tenant_id, []).append(event)
        for tenant_id, group in tenants.items():
            session = ProjectionSession(self._context, self._storage, self._tombstones, tenant_id, connection=held)
            await session.project(connection, projection, group, inline=False)

    async def _deliver(
        self, held: SessionConnection, connection: AsyncConnection[Any], subscription: Subscription, page: EventRange
    ) -> _Delivery:
        session = SubscriptionSession(self._context, self._storage, self._tombstones, DEFAULT_TENANT, connection=held)
        controller = SubscriptionController(subscription, session, page)
        listener = await subscription.process_events(page, controller, session)
        if listener is not None:
            await listener.before_commit(session)
        await session.flush(connection)
        return _Delivery(session, listener, controller.failure)

    # Connections. The daemon has its own, so that it never keeps sessions of the application waiting.

    @asynccontextmanager
    async def _connections(self) -> AsyncGenerator[_Connect]:
        async with AsyncConnectionPool(self._conninfo, min_size=0, max_size=4, open=False) as pool:
            yield lambda: _enter_transaction(pool)

    @asynccontextmanager
    async def _transaction(self, connect: _Connect) -> AsyncGenerator[tuple[SessionConnection, AsyncConnection[Any]]]:
        held = await connect()
        try:
            async with held() as connection:
                yield held, connection
            await held.commit()
        finally:
            await held.rollback()  # does nothing after a commit

    @asynccontextmanager
    async def _watching(self) -> AsyncGenerator[AsyncConnection[Any]]:
        async with self._watcher_lock:
            if self._watcher is None:
                self._watcher = await AsyncConnection.connect(self._conninfo, autocommit=True)
            try:
                yield self._watcher
            finally:
                if self._task is None:
                    await self._close_watcher()

    async def _forget_watcher(self) -> None:
        async with self._watcher_lock:
            await self._close_watcher()

    async def _close_watcher(self) -> None:
        """This releases the locks of all shards."""
        for shard in self._shards:
            shard.owned = False
        watcher, self._watcher = self._watcher, None
        if watcher is not None:
            await watcher.close()


type _Connect = Callable[[], Awaitable[SessionConnection]]


async def _enter_transaction(pool: AsyncConnectionPool) -> SessionConnection:
    held = SessionConnection(pool.connection)
    await held.begin()
    return held
