"""The async daemon: runs projections and subscriptions in the background."""

import asyncio
import logging
import random
from collections import defaultdict
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from enum import Enum, auto
from itertools import batched, chain
from math import ceil
from types import TracebackType
from typing import Any, NamedTuple, Self, cast
from uuid import UUID

import psycopg
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.rows import DictRow, dict_row, scalar_row
from psycopg.types.string import TextLoader
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, RootModel

from pymarten.connection import Connect, SessionConnection
from pymarten.documents.mapping import DocumentMapping, plain
from pymarten.documents.storage import DocumentId, DocumentStorage
from pymarten.errors import (
    NO_PARTITION,
    ConfigurationError,
    ParkedLimitReachedError,
    ProjectionDefinitionChangedError,
    ProjectionRunningElsewhereError,
    SerializationError,
    StreamId,
    UnknownTenantError,
)
from pymarten.events.base import shard_name, versioned_name
from pymarten.events.context import EventStoreContext
from pymarten.events.document_events import find_events, slice_index_of
from pymarten.events.flat_rebuild import rebuild_within_database
from pymarten.events.flat_tables import FlatTableProjection, TableProjection
from pymarten.events.high_water import HighWaterDetector, TenantMarks
from pymarten.events.identity_rebuild import RebuildPage, RebuildPlan, RebuildQueue, RebuildState, why_by_sequence
from pymarten.events.key_lookup import KeyLookup, open_lookups, with_natural_keys
from pymarten.events.late_events import LateEventLog, OwedRepair
from pymarten.events.model import Event, blamed_event
from pymarten.events.natural_keys import LookupKey
from pymarten.events.notifications import listen
from pymarten.events.parking import (
    Failure,
    Isolation,
    ParkedAction,
    ParkedIdentity,
    ParkedOutcome,
    ParkedResult,
    ParkingLot,
)
from pymarten.events.progress import (
    ShardState,
    beat,
    last_event,
    last_issued,
    note_state,
    partitions,
    pin_floor,
    pin_mark,
    read_floor,
)
from pymarten.events.projections import (
    AggregateSource,
    CompositeProjection,
    MultiStreamProjection,
    Runnable,
    SingleProjection,
    members_of,
)
from pymarten.events.runner import is_own_fault, open_tables
from pymarten.events.shard_layout import ShardLayout, check_no_rebuild, forget_rebuild, is_fence, prior_progress
from pymarten.events.shards import SliceRange, name_of_shard, range_of, ranges_of, shard_names
from pymarten.events.side_effects import SideEffects
from pymarten.events.slice_index import SliceIndex
from pymarten.events.starting import RebuildStrategy, StartFrom, StartKind
from pymarten.events.subscriptions import (
    DeadLetterEvent,
    EventRange,
    Subscription,
    SubscriptionController,
    forget_dead_letters,
)
from pymarten.events.tag_storage import TagStore
from pymarten.events.tombstones import TombstoneWriter
from pymarten.listeners import ChangeListener, ChangeLog, describe_saved
from pymarten.liveness import Lifeline
from pymarten.options import DEFAULT_TENANT, StreamIdentity
from pymarten.row_security import access_of, apply_access, is_restricted
from pymarten.schema.tenants import hold_tenant
from pymarten.session import DocumentSession, ProjectionSession, SubscriptionSession
from pymarten.statements import WatchedConnection
from pymarten.telemetry import SessionSpan, ShardTelemetry, TrackLevel

logger = logging.getLogger(__name__)

_LONGEST_RETRY = 60.0
_AT_ONCE = 4
"""How many transactions a daemon has at the same time."""
_PURGE_INTERVAL = 3600.0
_GATHERING = 0.01
"""How long to wait for more after a notification, in seconds, so that many appends do not lead to as many looks."""
_PURGE_CHECK = timedelta(minutes=1)

_LOAD = """
select e.*, e.data::text as json, {stream_type} as stream_type from {events} e
where e.seq_id > %(after)s and e.seq_id <= %(up_to)s and e.type = any(%(types)s)
    and (%(archived)s or not e.is_archived) and not e.is_skipped {own}{filter}
order by e.seq_id limit %(limit)s
"""
_LOAD_STREAM = """
select e.*, e.data::text as json, {stream_type} as stream_type from {events} e
where e.stream_id = %(stream)s and e.tenant_id = %(tenant)s and e.seq_id <= %(up_to)s and e.type = any(%(types)s)
    and (%(archived)s or not e.is_archived) and not e.is_skipped{filter}
order by e.seq_id
"""
_EVERYTHING = 2**63 - 1

_BALANCING = 1.0
"""How often to look whether each process has its share of the shards, in seconds."""
_PATIENCE = 5.0
"""How long a shard can be free before a process takes it that has its share already."""
_HOLDERS = """
select id, pid, pg_backend_pid() from (
    select pid, (classid::bigint << 32) | objid::bigint as id from pg_locks
    where locktype = 'advisory' and granted and objsubid = 1
        and database = (select oid from pg_database where datname = current_database())
) held where id = any(%(ids)s)
"""

_LAST_WORDS = 2.0
"""How many seconds releasing the locks may take before the connection is closed anyway."""

_REBUILT_AT_ONCE = 4
"""How many times as many events a rebuild loads at once."""


class DaemonMode(Enum):
    SOLO = auto()
    """This is the only process with a daemon."""
    HOT_COLD = auto()
    """Several processes have one. Each projection runs in one of them, and moves to another if that one stops.

    With a `MultiDatabaseStore`, it is each database whose projections all run in one of them, as in .NET.
    """


@dataclass(frozen=True, slots=True, kw_only=True)
class DaemonOptions:
    """Settings of the daemon. The defaults are those of .NET."""

    mode: DaemonMode = DaemonMode.SOLO
    batch_size: int = 500
    """The most events in one transaction. A rebuild, which is a single one, loads four times as many at once."""
    fast_polling: timedelta = timedelta(milliseconds=250)
    """How soon to look for more events after finding some."""
    slow_polling: timedelta = timedelta(seconds=1)
    """How soon to look for events after finding none."""
    stale_gap_after: timedelta = timedelta(seconds=3)
    """How long to wait for missing events, before finding out whether they can still arrive."""
    skip_live_gap_after: timedelta | None = None
    """How long to wait for events that can still arrive. Without this, the daemon waits until they cannot.

    Projections miss events that arrive even later, except for what `StoreOptions.late_events` does. It is better to let
    PostgreSQL end such transactions, with `idle_in_transaction_session_timeout`.
    """
    skip_retention: timedelta | None = timedelta(days=7)
    """How long to keep notes about gaps, and about the late events in them. `None` keeps them forever."""
    unrelated_locks: frozenset[int] = frozenset()
    """Advisory locks whose holders never append events while they have them, so missing events are not theirs.

    These are the numbers given to ``pg_advisory_xact_lock``, such as that of an outbox which looks for work in a long
    transaction. A holder that has written anything still counts.
    """
    lock_id: int = 4444
    """Must be the same in all processes that share the work, and different in others.

    That includes other stores on the same databases of a `MultiDatabaseStore`, even if they have another schema.
    """
    drain_timeout: timedelta = timedelta(seconds=5)
    """How long stopping waits for work that is under way. After that, it is undone."""
    park_failures: bool = True
    """Whether a projection sets a document aside if it fails for that one, and goes on with the others.

    Other projections, and the parts of composite ones, always wait and try again.
    """
    max_parked: int = 1000
    """The most documents that one projection sets aside. After that, it waits."""
    parked_trip_minimum: int = 20
    parked_trip_fraction: float = 0.5
    """A projection waits if more than this share of the documents in one batch fails, and at least the minimum."""
    status_heartbeat: timedelta | None = None
    """How often to note that projections are still being run. See `ProjectionProgress.heartbeat`.

    Without this, it is only noted when they start, fail or stop. That is enough unless something watches for processes
    that have crashed.
    """
    side_effects: bool = True
    """Whether projections raise side effects. Without them, a new version can get ready before it takes over."""
    heartbeat: timedelta = timedelta(seconds=10)
    """How often to look for requests to replay or discard what is parked."""
    only: frozenset[str] | None = None
    """The names of the projections and subscriptions to run, if not all of them. Something else must run the others."""

    def __post_init__(self) -> None:
        for name in ("skip_retention", "heartbeat", "status_heartbeat"):
            value = getattr(self, name)
            if value is not None and value <= timedelta():
                raise ConfigurationError(f"{name} must be more than nothing")
        if self.batch_size < 1:
            raise ConfigurationError("batch_size must be at least 1")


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


def _groups_by_tags(projection: Runnable | Subscription) -> bool:
    return not isinstance(projection, Subscription) and any(
        isinstance(member, AggregateSource) and member.grouping is not None and member.grouping.tag_types
        for member in members_of(projection)
    )


@dataclass(slots=True, eq=False)
class _Shard:
    """One projection or subscription, as the daemon runs it."""

    projection: Runnable | Subscription
    name: str
    lock_id: int
    """As in .NET, whoever runs a projection for one tenant runs it for all."""
    tenant: str | None = None
    """The only one whose events it applies, if each has its own sequence."""
    slices: SliceRange | None = None
    """The only ones whose streams it applies, if the projection has a `shard_count`."""
    mark: int = 0
    """How far it can go."""
    leaving: bool = False
    """Whether another process gets it, as soon as it is not at work."""
    barred: bool = False
    """Whether to leave it to another process that has fewer shards of the projection."""
    free_since: float | None = None
    """Since when nobody has it although others should, in the time of the event loop."""
    is_gone: bool = False
    """Whether its tenant was removed."""
    owned: bool = False
    """Whether this process runs it."""
    first_mark: int | None = None
    """The high water mark when this process first owned it, since the daemon was started."""
    begun: bool = False
    """Whether it was brought to where it starts, since then."""
    position: int = 0
    gate: int = 0
    """The last event that an earlier version of the projection had handled at the start. No side effects up to here."""
    rewound: bool = False
    state: ShardState = ShardState.STOPPED
    has_requests: bool = False
    """Whether another process asked to replay or discard what is parked."""
    next_prune: float = 0
    """When to forget old rows of the slice index, in the time of the event loop."""
    must_prune: bool = False
    error: Exception | None = None
    telemetry: ShardTelemetry = field(kw_only=True)
    coming: _NextPage = field(default_factory=lambda: _NextPage())  # It is defined below.
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    halt: asyncio.Event = field(default_factory=asyncio.Event)
    """Set if only this one was told to stop."""
    busy: asyncio.Lock = field(default_factory=asyncio.Lock)
    """Held while it works."""

    def has(self, identity: DocumentId) -> bool:
        """Whether a document of the projection is one of its own."""
        return range_of(self.projection, identity) == self.slices


@dataclass(frozen=True, slots=True)
class ScanProgress:
    """How far `ProjectionDaemon.rebuild_identity_by_scan` is."""

    position: int
    """The last sequence number that was read."""
    up_to: int
    """How far it reads for now. Afterwards it reads what has been appended meanwhile."""
    events_found: int


@dataclass(slots=True)
class _Scan:
    """The events of one document that were found by reading all."""

    report: Callable[[ScanProgress], None] | None
    position: int = 0
    events: list[Event[Any]] = field(default_factory=list)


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

    Events are applied in order, each exactly once. If a projection fails for one document, that is parked: it
    stays as it is until `replay_parked_identity` or `discard_parked_identity`, and the other documents go on. Anything
    else that fails is tried again, after a delay that grows to a minute, and does not hold up the other projections.
    """

    def __init__(
        self,
        lifeline: Lifeline,
        context: EventStoreContext,
        storage: DocumentStorage,
        tombstones: TombstoneWriter,
        options: DaemonOptions,
    ) -> None:
        self._lifeline = lifeline
        self._context = context
        self._storage = storage
        self._tombstones = tombstones
        self._options = options
        # With partitions for tenants, there is one for each of them, once they are known.
        self._shards = (
            []
            if context.options.partition_events_by_tenant
            else [shard for projection in context.projections.asynchronous for shard in self._shards_for(projection)]
        )
        own = [shard.lock_id for each in context.projections.asynchronous for shard in self._shards_for(each)]
        shares = options.mode is DaemonMode.HOT_COLD and context.database is None
        schema = context.options.schema_of_events
        self._meetings = {
            each.name: lock_id_for(schema, f"{versioned_name(each)}:shared", options.lock_id)
            for each in context.projections.asynchronous
            if shares and ranges_of(each) != [None]
        }
        """The locks that all daemons hold together that share the shards of a projection. Those of .NET do not."""
        self._present: set[int] = set()
        """Those that this one holds."""
        self._next_balance = 0.0
        lock_ids = [options.lock_id, *own, *self._meetings.values(), *options.unrelated_locks]
        settings = options.stale_gap_after, lock_ids, options.skip_live_gap_after
        self._high_water = HighWaterDetector(context, *settings)
        self._tenant_marks = TenantMarks(context, *settings)
        self._late_events = LateEventLog(context)
        self._parking = ParkingLot(context)
        self._next_heartbeat = 0.0
        self._next_beat = 0.0
        self._widths: dict[str, int] = {}
        """How many sequence numbers a page can cover, for the shards that the database allows no more."""
        self._keeps_watcher = False
        """Whether shards run in the background, whose locks belong to that connection. They may be about to stop."""
        self._rebuilding: set[str] = set()
        self._run_shard: Callable[[_Shard], object] | None = None
        """Runs another one in the background, while the daemon does."""
        # Finds new events and holds the locks of the shards. It has only one user at a time.
        self._watcher: AsyncConnection[Any] | None = None
        self._watcher_lock = asyncio.Lock()
        self._looked = asyncio.Event()
        """Set once the daemon has looked for events, after it was started."""
        self._stopping = asyncio.Event()
        self._appended = asyncio.Event()
        """Set when somebody says that there are new events."""
        self._task: asyncio.Task[None] | None = None
        self._changing = asyncio.Lock()
        """Held while the daemon starts or stops."""
        self._choices: dict[tuple[str, str | None], bool] = {}
        """Which projections, or parts of them for one tenant, were started or stopped by themselves."""
        self._choosing = asyncio.Lock()

    def _shards_for(self, projection: Runnable | Subscription) -> list[_Shard]:
        return [self._shard(projection, None, slices) for slices in ranges_of(projection)]

    def _shard(
        self, projection: Runnable | Subscription, tenant: str | None, slices: SliceRange | None = None
    ) -> _Shard:
        schema, base = self._context.options.schema_of_events, self._options.lock_id
        # As in .NET, one process does all the work of a database if there are several of them.
        lock_id = base
        if self._context.database is None:
            lock_id = lock_id_for(schema, name_of_shard(projection, None, slices), base)
        return _Shard(
            projection,
            name_of_shard(projection, tenant, slices),
            lock_id,
            tenant,
            slices,
            telemetry=ShardTelemetry(projection.name, self._context.uri, "All" if slices is None else slices.key),
        )

    def _shard_of(self, projection: Runnable | Subscription, tenant: str, identity: DocumentId) -> _Shard:
        """The one that applies the events of a tenant to a document of a projection."""
        partition, slices = self._context.partition_of(tenant), range_of(projection, identity)
        for shard in self._shards:
            if shard.projection is projection and shard.tenant == partition and shard.slices == slices:
                return shard
        return self._shard(projection, partition, slices)

    async def _meet_tenants(self, connection: AsyncConnection[Any]) -> None:
        """Add shards for new tenants, and drop those of tenants that are gone."""
        if not self._context.options.partition_events_by_tenant:
            return
        tenants = await partitions(self._context, connection)
        for shard in [shard for shard in self._shards if shard.tenant not in tenants]:
            self._forget(shard)
        known = {shard.tenant for shard in self._shards}
        for tenant in tenants:
            if tenant not in known:
                for projection in self._context.projections.asynchronous:
                    shard = self._shard(projection, tenant)
                    self._shards.append(shard)
                    if self._run_shard is not None:
                        self._run_shard(shard)

    def _forget(self, shard: _Shard) -> None:
        shard.is_gone = True
        shard.wake.set()
        if shard in self._shards:
            self._shards.remove(shard)

    async def _detect(self, connection: AsyncConnection[Any]) -> dict[str | None, int]:
        """Move the high water mark, or those of all tenants, and return them."""
        if self._context.options.partition_events_by_tenant:
            return {tenant: mark for tenant, mark in (await self._tenant_marks.detect(connection)).items()}  # noqa: C416
        return {None: await self._high_water.detect(connection)}

    @property
    def failures(self) -> dict[str, Exception]:
        """Why projections and subscriptions that wait to be tried again failed, by name."""
        return {shard.name.removesuffix(":All"): shard.error for shard in self._shards if shard.error is not None}

    @property
    def is_started(self) -> bool:
        return self._task is not None

    @property
    def running(self) -> list[str]:
        """The names of the projections and subscriptions that this process runs in the background."""
        return [shard.name.removesuffix(":All") for shard in self._shards if shard.owned]

    @property
    def states(self) -> dict[str, tuple[ShardState, Exception | None]]:
        """What happens to projections and subscriptions here, and why they wait, by the names of their progress."""
        found = {shard.name: (shard.state, shard.error) for shard in self._shards if shard.owned or shard.halt.is_set()}
        return found | dict.fromkeys(self._rebuilding, (ShardState.REBUILDING, None))

    def runs(self, projection: Runnable) -> bool:
        """Whether this process runs a projection in the background, at least for some tenant."""
        return any(shard.owned for shard in self._shards if shard.projection is projection)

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
        async with self._changing:
            if self._task is not None:
                raise ConfigurationError("the daemon has already been started")
            await self._context.prepare()
            self._describe_parking()
            self._stopping.clear()
            self._choices.clear()
            for shard in self._shards:
                shard.first_mark, shard.begun = None, False
                shard.halt.clear()
            self._keeps_watcher = True
            self._task, looked = asyncio.create_task(self._run()), asyncio.Event()
            self._looked = looked
            waiter = asyncio.create_task(looked.wait())
            try:
                await asyncio.wait({self._task, waiter}, return_when=asyncio.FIRST_COMPLETED)
            except asyncio.CancelledError:
                await self._stop()
                raise
            finally:
                waiter.cancel()

    def _describe_parking(self) -> None:
        """Log what a document that fails does to the others, which depends on how its events can be found again."""
        for projection in self._context.projections.asynchronous:
            for member in [] if isinstance(projection, Subscription) else members_of(projection):
                if isinstance(member, AggregateSource):
                    parks = self._options.park_failures and self._parks(projection)
                    outcome = "is parked" if parks else "holds up the projection"
                    logger.info("%s (%s): a document that fails %s", member.name, member.identity_access.name, outcome)

    async def start_projection(self, projection: str | type, *, tenant: str | None = None) -> None:
        """Run a projection or subscription that `stop_projection` has stopped, or that `DaemonOptions.only` leaves out.

        Give its name or class, or the type of its documents. The daemon must have been started. With
        `DaemonOptions(only=frozenset())`, it runs nothing until you call this. In mode `HOT_COLD`, this process waits
        for its turn if another one runs the projection. A subscription that starts from the present receives the
        events that are appended after this returns.

        With `StoreOptions.partition_events_by_tenant`, this can be limited to the events of one tenant.
        """
        async with self._choosing:
            if not self.is_started:
                raise ConfigurationError("start the daemon before one of its projections")
            for shard in await self._choose(projection, tenant, runs=True):
                shard.halt.clear()
            async with self._watching() as watcher:
                await self._seek_shards(watcher)
                await self._move_marks(watcher)

    async def stop_projection(self, projection: str | type, *, tenant: str | None = None) -> None:
        """Finish what a projection or subscription is doing, and run it no more, while the others go on.

        This holds until `start_projection`, or until the daemon is started again. In mode `HOT_COLD`, another process
        takes over, so stop it there as well.

        With `StoreOptions.partition_events_by_tenant`, this can be limited to the events of one tenant.
        """
        async with self._choosing:
            if not self.is_started:
                raise ConfigurationError("the daemon does not run")
            shards = await self._choose(projection, tenant, runs=False)
            for shard in shards:
                shard.halt.set()
                shard.wake.set()
            async with self._connections() as connect:
                for shard in shards:
                    async with shard.busy:
                        if shard.owned:
                            shard.owned = shard.leaving = False
                            await self._note(connect, shard, ShardState.STOPPED)
                        shard.state, shard.error = ShardState.STOPPED, None
            if self._options.mode is DaemonMode.HOT_COLD:
                async with self._watching() as watcher:
                    in_use = {shard.lock_id for shard in self._shards if shard.owned}
                    for lock_id in {shard.lock_id for shard in shards} - in_use:
                        await watcher.execute("select pg_advisory_unlock(%s)", (lock_id,))

    async def _choose(self, projection: str | type, tenant: str | None, *, runs: bool) -> list[_Shard]:
        """Remember what somebody wants, and return the shards that this is about."""
        runnable = self._context.projections.find_async(projection)
        if tenant is not None and not self._context.options.partition_events_by_tenant:
            raise ConfigurationError("to start or stop this for one tenant, use partition_events_by_tenant=True")
        async with self._watching() as watcher:
            await self._meet_tenants(watcher)
        shards = [shard for shard in self._shards if shard.projection is runnable and tenant in (None, shard.tenant)]
        if tenant is None:
            self._choices = {key: value for key, value in self._choices.items() if key[0] != runnable.name}
        elif not shards:
            raise UnknownTenantError(tenant, NO_PARTITION)
        self._choices[runnable.name, tenant] = runs
        return shards

    async def stop(self) -> None:
        """Finish the work that is under way, and let other processes take over. It can be started again."""
        async with self._changing:
            await self._stop()

    async def _stop(self) -> None:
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
            self._keeps_watcher = False

    async def catch_up(self, timeout: timedelta = timedelta(minutes=1)) -> None:  # noqa: ASYNC109
        """Apply all events that are stored now, and return. This needs no daemon in the background.

        Failing documents are parked, as in the background. Any other error is raised.
        """
        async with asyncio.timeout(timeout.total_seconds()), self._connections() as connect:
            await self._context.prepare()
            async with self._watching() as watcher:
                await self._meet_tenants(watcher)
                tenants = {shard.tenant for shard in self._shards}
                targets = {tenant: await last_event(self._context, watcher, tenant) for tenant in tenants}
                marks = await self._detect(watcher)
                while any(marks.get(tenant, target) < target for tenant, target in targets.items()):
                    await asyncio.sleep(self._options.fast_polling.total_seconds())
                    marks = await self._detect(watcher)
            for shard in [shard for shard in self._shards if shard.tenant in marks]:
                mark = marks[shard.tenant]
                position = await self._begin(connect, shard, mark, catching_up=True)
                await self._answer_requests(connect, shard)
                while position < mark:
                    position = await self._advance(connect, shard, mark)

    async def rebuild(self, projection: str | type, *, tenant: str | None = None) -> None:
        """Delete what a projection has stored, and build it again from all events.

        Name the projection, or give its class or the type of its documents. Everything happens in one transaction, so
        others see the old documents until it is done, and keep them if it fails. It parks no documents, and releases
        those that were. An async projection goes on after it. While an inline projection is rebuilt, no events can be
        appended.

        With `StoreOptions.partition_events_by_tenant`, this can be limited to the documents of one tenant. Nothing
        happens if there is no such tenant.

        A projection with `RebuildStrategy.BY_IDENTITY` is rebuilt in many small transactions instead, which delete the
        old documents first. If that is interrupted, or an event fails that cannot be parked, nothing runs the
        projection until `resume_rebuild` or another rebuild.
        """
        runnable = self._context.projections.find(projection)
        if tenant is not None:
            self._check_can_rebuild_one(runnable)
        inline = runnable in self._context.projections.inline
        await self._prepare(runnable)
        if runnable.rebuild_strategy is RebuildStrategy.BY_IDENTITY:
            reason = await self._why_by_sequence(runnable)
            if isinstance(runnable, AggregateSource) and reason is None:
                async with self._rebuild_of(runnable), self._halting(runnable, tenant), self._connections() as connect:
                    await self._go_on_by_identity(
                        connect, runnable, await self._start_by_identity(connect, runnable, tenant)
                    )
                return
            logger.warning("%s is rebuilt by sequence and not by identity, because %s", runnable.name, reason)
        async with (
            self._rebuild_of(runnable),
            self._connections() as connect,
            self._transaction(connect) as (held, connection),
        ):
            found = await partitions(self._context, connection)
            tenants = [each for each in found if tenant in (None, each)]
            targets: dict[str | None, int] = {}
            if inline:
                # Waits for saves under way. Those that follow see the rebuilt documents.
                lock = sql.SQL("lock table {} in share row exclusive mode")
                await connection.execute(lock.format(self._context.table("mt_events")))
                targets = {each: await last_event(self._context, connection, each) for each in tenants}
            else:
                positions = {
                    each: max(
                        [
                            await self._claim(connection, runnable, each, slices, rebuilds=True)
                            for slices in ranges_of(runnable)
                        ]
                    )
                    for each in tenants
                }
                for each in tenants:
                    await forget_rebuild(self._context, connection, shard_name(runnable, each))
                if isinstance(runnable, AggregateSource) and tenants == [None]:
                    # Shards of the current number wait at their progress. Those of others fail once they go on.
                    await ShardLayout(self._context, runnable).forget_others(connection)
                async with self._watching() as watcher:
                    marks = await self._detect(watcher)
                targets = {each: max(position, marks.get(each, 0)) for each, position in positions.items()}
            # Everything goes first, because tenants can share documents.
            for member in members_of(runnable):
                if tenant is None or tenants:
                    await self._tear_down(connection, member, tenant)
                for each in tenants:
                    await self._parking.clear(
                        connection, _Part(member.name, runnable.version, runnable.shard_count), each
                    )
            for each in tenants:
                await self._apply_again(connect, held, connection, runnable, each, targets[each], inline=inline)
            if isinstance(runnable, AggregateSource) and runnable.natural_keys.own:
                await self._rebuild_keys(connection, runnable, runnable.natural_keys.own, tenants)
            if tenant is None:
                await self._context.definitions.note_rebuilt(connection, runnable)
        self._context.options.aggregate_write_cache.clear()

    async def resume_rebuild(self, projection: str | type, *, tenant: str | None = None) -> None:
        """Do the rest of a rebuild by identity that was interrupted, here or in .NET, up to where it was to go."""
        source = self._source_by_identity(projection, tenant)
        await self._prepare(source)
        async with self._rebuild_of(source), self._halting(source, tenant), self._connections() as connect:
            queues = []
            async with self._transaction(connect) as (_, connection):
                for each in await self._partitions(connection, tenant):
                    queue = RebuildQueue(self._context, source, each)
                    plans = await queue.plans(connection)
                    if plans and all(plan.state is RebuildState.REBUILDING for plan in plans):
                        queues.append((queue, plans[0], each))
            if not queues:
                raise ConfigurationError(f"there is no rebuild of {source.name} that could go on")
            await self._go_on_by_identity(connect, source, queues)

    async def abandon_rebuild(self, projection: str | type, *, tenant: str | None = None) -> None:
        """Give up a rebuild by identity that was interrupted, and delete what it has built.

        The projection stays empty, and nothing runs it, until it is rebuilt.
        """
        source = self._source_by_identity(projection, tenant)
        await self._prepare(source)
        async with (
            self._halting(source, tenant),
            self._connections() as connect,
            self._transaction(connect) as (_, connection),
        ):
            for each in await self._partitions(connection, tenant):
                queue = RebuildQueue(self._context, source, each)
                if any(plan.state is not RebuildState.COMPLETED for plan in await queue.plans(connection, lock=True)):
                    await self._claim(connection, source, each, rebuilds=True)
                    await self._tear_down(connection, source, each)
                    await self._parking.clear(connection, source, each)
                    await self._record(connection, source, 0, each)
                    await queue.abandon(connection)
        self._context.options.aggregate_write_cache.clear()

    async def rebuild_plans(self, projection: str | type, *, tenant: str | None = None) -> list[RebuildPlan]:
        """How far the last rebuild by identity is or was, one for each tenant that has documents.

        Any process can ask, also after the one that did it is gone.
        """
        source = self._source_by_identity(projection, tenant)
        await self._context.prepare()
        async with self._context.connect() as connection:
            return [
                plan
                for each in await self._partitions(connection, tenant)
                for plan in await RebuildQueue(self._context, source, each).plans(connection)
            ]

    def _source_by_identity(self, projection: str | type, tenant: str | None) -> AggregateSource[Any]:
        source = self._context.projections.find(projection)
        if tenant is not None:
            self._check_can_rebuild_one(source)
        if not isinstance(source, AggregateSource) or why_by_sequence(source) is not None:
            raise ConfigurationError(f"{source.name} cannot be rebuilt by identity")
        return source

    async def _partitions(self, connection: AsyncConnection[Any], tenant: str | None) -> list[str | None]:
        return [each for each in await partitions(self._context, connection) if tenant in (None, each)]

    async def _why_by_sequence(self, source: Runnable) -> str | None:
        if source in self._context.projections.inline:
            return "it is inline"
        async with self._context.connect() as connection:
            for each in await partitions(self._context, connection):
                if await read_floor(self._context, connection, source.name, each):
                    return "it has a floor"
        return why_by_sequence(source)

    @asynccontextmanager
    async def _halting(self, source: AggregateSource[Any], tenant: str | None) -> AsyncGenerator[None]:
        """Let the shards of this process wait. Those of others notice that their progress is gone."""
        async with AsyncExitStack[None]() as stack:
            for shard in list(self._shards):
                if shard.projection is source and tenant in (None, shard.tenant):
                    await stack.enter_async_context(shard.busy)
            yield

    async def _start_by_identity(
        self, connect: _Connections, source: AggregateSource[Any], tenant: str | None
    ) -> list[tuple[RebuildQueue, RebuildPlan, str | None]]:
        """Delete everything, and list what is to be built."""
        queues = []
        async with self._transaction(connect) as (_, connection):
            if tenant is None:
                await self._context.definitions.check(connection, source, quiet=True)
            tenants = await self._partitions(connection, tenant)
            positions = {each: await self._claim(connection, source, each, rebuilds=True) for each in tenants}
            async with self._watching() as watcher:
                marks = await self._detect(watcher)
            if tenants == [None]:
                await ShardLayout(self._context, source).forget_others(connection)
            if tenant is None or tenants:
                await self._tear_down(connection, source, tenant)
            for each in tenants:
                await self._parking.clear(connection, source, each)
                await self._record(connection, source, 0, each)
                queue = RebuildQueue(self._context, source, each)
                await queue.fill(connection, max(positions[each], marks.get(each, 0)))
                queues.append((queue, (await queue.plans(connection))[0], each))
        return queues

    async def _go_on_by_identity(
        self,
        connect: _Connections,
        source: AggregateSource[Any],
        queues: list[tuple[RebuildQueue, RebuildPlan, str | None]],
    ) -> None:
        for queue, plan, tenant in queues:
            while await self._build_page(connect, source, queue, plan, tenant):
                pass
        self._context.options.aggregate_write_cache.clear()
        if queues and all(tenant is None for _, _, tenant in queues):
            began = min(plan.started_at for _, plan, _ in queues)
            async with self._transaction(connect) as (_, connection):
                await self._context.definitions.note_rebuilt(connection, source, began)

    async def _build_page(
        self,
        connect: _Connections,
        source: AggregateSource[Any],
        queue: RebuildQueue,
        plan: RebuildPlan,
        tenant: str | None,
    ) -> bool:
        """Build the next documents, or note that there are none. Returns whether there were some."""
        page: RebuildPage | None = None
        try:
            async with self._transaction(connect) as (held, connection):
                if tenant is not None:
                    await hold_tenant(connection, self._context.options, tenant)
                page = await queue.next_page(connection, plan.started_at, source.rebuild_page_size)
                if page is None:
                    await self._claim(connection, source, tenant, rebuilds=True)
                    await self._record(connection, source, plan.ceiling, tenant)
                    if source.natural_keys.own:
                        await self._rebuild_keys(connection, source, source.natural_keys.own, [tenant])
                    await queue.finish(connection)
                    return False
                events = await queue.load(connection, page)
                parks = self._parks(source) and self._options.park_failures
                isolation = Isolation(failures=[] if parks else None, parked=queue.others(page))
                await self._project(
                    held, connection, source, EventRange(0, plan.ceiling, events), isolation, tenant=tenant
                )
                await queue.complete(connection, page, len(isolation.failures or ()))
        except Exception as error:
            failed = blamed_event(error)
            if page is not None and failed is not None and not source.grouping:
                with suppress(psycopg.Error):
                    async with self._transaction(connect) as (_, connection):
                        await queue.note_failure(connection, page, str(failed.stream_id), error)
            raise
        return True

    def _check_can_rebuild_one(self, projection: Runnable) -> None:
        if not self._context.options.partition_events_by_tenant:
            raise ConfigurationError("to rebuild one tenant, the store needs partition_events_by_tenant=True")
        for member in members_of(projection):
            if isinstance(member, AggregateSource) and member.grouping and member.grouping.rolls_up_tenants:
                continue
            if isinstance(member, TableProjection) or any(
                not self._storage.registry.mapping_for(model).conjoined for model in member.teardown_documents()
            ):
                raise ConfigurationError(
                    f"{member.name} does not keep apart what it stores for each tenant, so rebuild it for all of them"
                )

    async def _apply_again(
        self,
        connect: _Connections,
        held: SessionConnection,
        connection: AsyncConnection[Any],
        projection: Runnable,
        tenant: str | None,
        target: int,
        *,
        inline: bool,
    ) -> None:
        """Apply all events, after the documents are gone."""
        isolation = Isolation(index=self._slice_index(projection, tenant))
        if isolation.index is not None:
            await isolation.index.clear(connection)
        position = await read_floor(self._context, connection, projection.name, tenant)
        if position is None:
            position = await self._configured_floor(connection, projection.start_from, target, tenant)
        # With a sequence for each tenant, their events would have to be mixed.
        if (
            isinstance(projection, FlatTableProjection)
            and tenant is None
            and position < target
            and await rebuild_within_database(self._context, connection, projection, after=position, up_to=target)
        ):
            position = target
        coming = _NextPage()
        try:
            while position < target:
                if (ready := await coming.take(position, target)) is not None:
                    page, _ = ready
                else:
                    page = await self._load(connection, projection, position, target, tenant=tenant, rebuilds=True)
                await self._load_next(coming, connect, projection, page, target, tenant, rebuilds=True)
                await self._project(held, connection, projection, page, isolation, tenant=tenant)
                position = page.sequence_ceiling
        finally:
            await coming.drop()
        if not inline:
            # One transaction builds the documents of all shards, so it reads the events only once.
            for slices in ranges_of(projection):
                await self._record(connection, projection, position, tenant, slices)
            if position and isinstance(projection, AggregateSource):
                await ShardLayout(self._context, projection).fence(connection)

    async def rebuild_all(self, *, at_once: int = 4) -> None:
        """Rebuild every inline and async projection, several of them at the same time.

        One that fails does not keep the others from being rebuilt. All errors are raised together in the end.
        """
        if at_once < 1:
            raise ConfigurationError("at_once must be at least 1")
        limit = asyncio.Semaphore(at_once)

        async def rebuild(name: str) -> None:
            async with limit:
                await self.rebuild(name)

        every = (*self._context.projections.inline, *self._context.projections.asynchronous)
        names = [each.name for each in every if not isinstance(each, Subscription)]
        results = await asyncio.gather(*map(rebuild, names), return_exceptions=True)
        errors = []
        for name, result in zip(names, results, strict=True):
            if isinstance(result, Exception):
                result.add_note(f"while rebuilding {name}")
                errors.append(result)
            elif isinstance(result, BaseException):
                raise result
        if errors:
            raise ExceptionGroup("some projections were not rebuilt", errors)

    @asynccontextmanager
    async def _rebuild_of(self, projection: Runnable) -> AsyncGenerator[None]:
        names = shard_names(projection)
        self._rebuilding.update(names)
        try:
            yield
        finally:
            self._rebuilding.difference_update(names)

    async def _rebuild_keys(
        self,
        connection: AsyncConnection[Any],
        source: AggregateSource[Any],
        key: LookupKey,
        tenants: Sequence[str | None],
    ) -> None:
        """Find the natural keys again.

        Every save updates them, so this needs all events, not only those that the projection has reached. It comes
        last, because saves that change these keys wait from now on.
        """
        lookup = KeyLookup(self._context, key)
        for tenant in tenants:
            await lookup.clear(connection, tenant)
            position, last = 0, await last_event(self._context, connection, tenant)
            while position < last:
                page = await self._load(connection, source, position, last, types=key.event_types, tenant=tenant)
                await lookup.replay(connection, page.events)
                position = page.sequence_ceiling

    async def _tear_down(
        self, connection: AsyncConnection[Any], projection: SingleProjection, tenant: str | None
    ) -> None:
        """Delete what a projection has stored, or only what a tenant has of that.

        Other types can share the table of a document type. Their documents stay.
        """
        targets: list[tuple[sql.Identifier, list[str] | None]] = []
        for model in projection.teardown_documents():
            table = await self._storage.table(model)
            location = sql.Identifier(table.schema, table.mapping.table)
            targets.append((location, self._types_to_delete(projection, table.mapping)))
        if isinstance(projection, TableProjection):
            targets.append((projection.location(self._context.options.schema), None))
        own = sql.SQL("" if tenant is None else " where tenant_id = %(tenant)s")
        if tenant is not None and isinstance(projection, AggregateSource) and projection.grouping is not None:
            own = sql.SQL(" where id = %(tenant)s") if projection.grouping.rolls_up_tenants else own
        settings = self._storage.registry.tenant_settings
        if tenant is not None:
            await apply_access(connection, access_of(settings, (tenant,)))
        for name, types in targets:
            query = sql.SQL("delete from {}{}").format(name, own)
            if types is not None:
                query += sql.SQL(" where " if tenant is None else " and ") + sql.SQL("mt_doc_type = any(%(types)s)")
            # No policy lets rows of all tenants through.
            restricted = bool(settings) and tenant is None and await is_restricted(connection, name)
            if restricted and types is None:
                query = sql.SQL("truncate {}").format(name)
            elif restricted:
                await connection.execute(sql.SQL("alter table {} no force row level security").format(name))
            await connection.execute(query, {"tenant": tenant, "types": types})
            if restricted and types is not None:
                await connection.execute(sql.SQL("alter table {} force row level security").format(name))
        await forget_dead_letters(self._context, connection, projection.name, tenant=tenant)

    def _types_to_delete(self, projection: SingleProjection, mapping: DocumentMapping[Any]) -> list[str] | None:
        """The marks of the rows that a projection may have written, or `None` if all rows in the table can be its."""
        if not mapping.hierarchy:
            return None
        projections = (*self._context.projections.inline, *self._context.projections.asynchronous)
        others = {
            model
            for each in projections
            if not isinstance(each, Subscription)
            for member in members_of(each)
            if member.name != projection.name
            for model in member.teardown_documents()
            if model is not mapping.model and issubclass(model, mapping.model)
        }
        if mapping.model is mapping.root and not others:
            return None
        return [
            name
            for model, name in mapping.hierarchy
            if issubclass(model, mapping.model) and not any(issubclass(model, other) for other in others)
        ]

    async def rebuild_identity(
        self,
        projection: str | type,
        identity: StreamId | int | date | RootModel[Any],
        *,
        tenant: str = DEFAULT_TENANT,
        in_same_transaction: Callable[[DocumentSession], Awaitable[None]] | None = None,
    ) -> None:
        """Build one document again, and leave all others alone.

        This repairs a wrong document much faster than `rebuild`. Name the projection, or give its class or the type of
        its documents. If it builds them from many streams, it must be able to find the events of one; see
        `IdentityAccess`. A slice index must have been kept from the start. For documents of tags, the tag also works as
        the id. In all other cases, there is `rebuild_identity_by_scan`.

        If the events result in no document, it is deleted. There are no side effects, and listeners are not told. An
        async projection goes on after it, but must not run in another process. A daemon of .NET in Solo mode cannot be
        noticed, so stop that first.

        A parked document is released, as by `replay_parked_identity`, but without the side effects that it missed.

        `in_same_transaction` can change other documents, for example to note the repair. Either everything is saved or
        nothing. It is given a session for the tenant, and must not call `save_changes`.
        """
        runnable = self._context.projections.find(projection)
        if not isinstance(runnable, AggregateSource) or not runnable.can_park:
            raise ConfigurationError(
                f"the events of one document of {runnable.name} cannot be found without reading those of all others, so"
                " use rebuild_identity_by_scan() or rebuild()"
            )
        document_id = self._plain_id(runnable, identity)
        if runnable.is_global:
            tenant = DEFAULT_TENANT
        await self._prepare(runnable)
        if runnable.grouping is not None:
            await self._rebuild_group(runnable, runnable.grouping, document_id, tenant, in_same_transaction)
            return
        stream_id = cast("StreamId", document_id)
        async with self._connections() as connect, self._transaction(connect) as (held, connection):
            if runnable in self._context.projections.inline:
                up_to = await self._lock_stream(connection, stream_id, tenant)
            else:
                shard = self._shard_of(runnable, tenant, stream_id)
                if not await self._may_run(connection, shard):
                    raise ProjectionRunningElsewhereError(runnable.name)
                up_to = await self._claim(connection, shard.projection, shard.tenant, shard.slices)
                if await self._parking.find(connection, runnable, tenant, stream_id):
                    await self._parking.unpark(connection, runnable, tenant, stream_id)
            # If the projection has not begun, take all events. It will notice that it need not apply them again.
            events, unreadable = await self._load_stream(connection, runnable, stream_id, tenant, up_to or _EVERYTHING)
            if unreadable:
                raise unreadable[0].error
            session = self._session(held, tenant, None)
            await session.rebuild(connection, runnable, stream_id, events)
            if in_same_transaction is not None:
                await session.run(connection, in_same_transaction)
        self._context.options.aggregate_write_cache.clear()

    async def rebuild_identity_by_scan(
        self,
        projection: str | type,
        identity: DocumentId,
        *,
        tenant: str = DEFAULT_TENANT,
        report: Callable[[ScanProgress], None] | None = None,
    ) -> None:
        """Like `rebuild_identity`, for any projection that builds documents from many streams.

        This finds the events of the document by reading all that the projection handles, which can take long. Most of
        that happens before the projection has to wait, unless it is inline. `report` is called after each batch of
        events.
        """
        source = self._context.projections.find(projection)
        if not isinstance(source, AggregateSource) or source.grouping is None:
            raise ConfigurationError(f"{source.name} does not build documents from many streams")
        if source.grouping.spans_tenants:
            raise ConfigurationError(f"a document of {source.name} has events of all tenants, so use rebuild()")
        document_id = self._plain_id(source, identity)
        await self._prepare(source)
        await self._rebuild_group(source, source.grouping, document_id, tenant, None, _Scan(report))

    async def _scan(
        self,
        connection: AsyncConnection[Any],
        session: ProjectionSession,
        source: AggregateSource[Any],
        grouping: MultiStreamProjection[Any],
        document_id: DocumentId,
        tenant: str,
        scan: _Scan,
        up_to: int,
    ) -> None:
        """Read on up to an event, and keep the events that belong to a document."""
        while scan.position < up_to:
            page = await self._load(connection, source, scan.position, up_to, tenant=self._context.partition_of(tenant))
            events = [event for event in page.events if event.tenant_id == tenant]
            stored = [self._context.as_stored(event) for event in events]
            group = dict(await grouping.group(session, stored)).get(document_id, [])
            chosen = {event.sequence for event in group}
            scan.events += [event for event in events if event.sequence in chosen]
            scan.position = page.sequence_ceiling
            if scan.report is not None:
                scan.report(ScanProgress(scan.position, up_to, len(scan.events)))

    async def _rebuild_group(
        self,
        source: AggregateSource[Any],
        grouping: MultiStreamProjection[Any],
        document_id: DocumentId,
        tenant: str,
        in_same_transaction: Callable[[DocumentSession], Awaitable[None]] | None,
        scan: _Scan | None = None,
    ) -> None:
        async with self._connections() as connect:
            # Saves that are still running can add earlier events for an inline projection, so that has to wait first.
            if scan is not None and source not in self._context.projections.inline:
                async with self._transaction(connect) as (held, connection):
                    session = self._session(held, tenant, None)
                    so_far = await self._position(connection, self._shard_of(source, tenant, document_id).name)
                    await self._scan(connection, session, source, grouping, document_id, tenant, scan, so_far)
            await self._rebuild_group_now(connect, source, grouping, document_id, tenant, in_same_transaction, scan)

    async def _rebuild_group_now(
        self,
        connect: _Connect,
        source: AggregateSource[Any],
        grouping: MultiStreamProjection[Any],
        document_id: DocumentId,
        tenant: str,
        in_same_transaction: Callable[[DocumentSession], Awaitable[None]] | None,
        scan: _Scan | None,
    ) -> None:
        async with self._transaction(connect) as (held, connection):
            session = self._session(held, tenant, None)
            if source in self._context.projections.inline:
                await session.lock_documents(connection, source, [document_id])
                up_to = _EVERYTHING
            else:
                shard = self._shard_of(source, tenant, document_id)
                if not await self._may_run(connection, shard):
                    raise ProjectionRunningElsewhereError(source.name)
                up_to = await self._claim(connection, shard.projection, shard.tenant, shard.slices)
                if await self._parking.find(connection, source, tenant, document_id):
                    await self._parking.unpark(connection, source, tenant, document_id)
            if scan is not None:
                if up_to == _EVERYTHING:
                    up_to = await last_event(self._context, connection, self._context.partition_of(tenant))
                await self._scan(connection, session, source, grouping, document_id, tenant, scan, up_to)
                events = scan.events
            else:
                index = self._slice_index(source, self._context.partition_of(tenant))
                start = await index.starts_after(connection) if index is not None else None
                if start != 0 and not grouping.can_be_reversed:
                    raise ConfigurationError(
                        f"the slice index of {source.name} "
                        + ("is not written yet" if start is None else f"only has events after {start}")
                        + "; use rebuild_identity_by_scan() or rebuild(), and use_slice_index(retention=None) to keep"
                        " all of them"
                    )
                events = await find_events(
                    self._context, connection, source, grouping, index, document_id, tenant, up_to=up_to
                )
            await session.rebuild_group(connection, source, grouping, document_id, events)
            if in_same_transaction is not None:
                await session.run(connection, in_same_transaction)

    async def _lock_stream(self, connection: AsyncConnection[Any], stream_id: StreamId, tenant: str) -> int:
        """Wait for saves that append to a stream, and hold up others."""
        query = sql.SQL("select from {} where id = %s and tenant_id = %s for update")
        await connection.execute(query.format(self._context.table("mt_streams")), (stream_id, tenant))
        return _EVERYTHING

    async def rewind_subscription(
        self,
        subscription: str | type,
        *,
        after: int = 0,
        since: datetime | None = None,
        tenant: str | None = None,
    ) -> None:
        """Repeat all events after a sequence number, or since a time, for a subscription given by its name or class.

        This also takes an async projection. Its documents stay as they are. Those of a single stream skip the events
        that they have, but others take them twice, so consider `rebuild`. Documents that were parked because of an
        event that is repeated are no longer parked.

        If the subscription started from its first run, events before that are not repeated. If another process runs it,
        that one notices when the next event is appended.

        With `StoreOptions.partition_events_by_tenant`, this can be limited to the events of one tenant. A sequence
        number needs that, because it means something else for each.
        """
        runnable = self._context.projections.find_async(subscription)
        apart = self._context.options.partition_events_by_tenant
        if tenant is not None and not apart:
            raise ConfigurationError("to repeat the events of one tenant, use partition_events_by_tenant=True")
        if after and tenant is None and apart:
            raise ConfigurationError("name the tenant, because each has an event with this sequence number")
        await self._context.prepare()
        async with self._connections() as connect, self._transaction(connect) as (_, connection):
            for each in await partitions(self._context, connection) if tenant is None else [tenant]:
                floor = await read_floor(self._context, connection, runnable.name, each) or 0
                start = 0
                for slices in ranges_of(runnable):
                    position = await self._claim(connection, runnable, each, slices)
                    start = after if since is None else await self._before(connection, since, position, each)
                    start = max(start, floor)
                    await self._record(connection, runnable, min(position, start), each, slices)
                members = [runnable] if isinstance(runnable, Subscription) else members_of(runnable)
                for name in {runnable.name, *(member.name for member in members)}:
                    part = _Part(name, runnable.version, getattr(runnable, "shard_count", 1))
                    await forget_dead_letters(self._context, connection, name, start, each)
                    await self._parking.clear(connection, part, each, after=start)
                if (index := self._slice_index(runnable, each)) is not None and await index.exists(connection):
                    await index.rewind(connection, start)
        for shard in self._shards:
            if shard.projection is runnable and tenant in (None, shard.tenant):
                shard.rewound = True
                shard.wake.set()

    # Parked documents

    async def parked_identities(
        self, projection: str | type | None = None, *, tenant: str | None = None
    ) -> list[ParkedIdentity]:
        """The documents that are set aside, starting with the oldest. This includes those that .NET parked."""
        found = None if projection is None else self._context.projections.find(projection)
        await self._context.prepare()
        async with self._context.connect() as connection:
            return await with_natural_keys(
                self._context, connection, await self._parking.fetch(connection, found, tenant)
            )

    async def replay_parked_identity(
        self, projection: str | type, identity: DocumentId, *, tenant: str = DEFAULT_TENANT
    ) -> ParkedResult:
        """Build a parked document again from all of its events, and let the projection go on with it.

        With a slice index, that begins with the document as it is, and only needs the events that waited. Do this once
        the projection is fixed. If it fails again, the document stays parked.
        """
        return await self._settle_one(projection, identity, tenant, ParkedAction.REPLAY)

    async def replay_parked_identities(
        self, projection: str | type, *, tenant: str | None = None, oldest: int | None = None
    ) -> list[ParkedResult]:
        """Replay all parked documents of a projection, or only so many of the oldest."""
        parked = await self.parked_identities(projection, tenant=tenant)
        return [
            await self._settle_one(projection, each.identity, each.tenant_id, ParkedAction.REPLAY)
            for each in parked[:oldest]
        ]

    async def discard_parked_identity(
        self, projection: str | type, identity: DocumentId, *, tenant: str = DEFAULT_TENANT
    ) -> ParkedResult:
        """Build a parked document again without the events that still fail, and store a `DeadLetterEvent` for each.

        As in .NET, `fetch_latest` and `fetch_for_writing` still try an event that was dropped at the end of its stream,
        until another one follows.
        """
        return await self._settle_one(projection, identity, tenant, ParkedAction.DISCARD)

    def _plain_id(self, source: AggregateSource[Any], identity: DocumentId) -> DocumentId:
        """The value of an id, which can also be given as a tag."""
        tag_types = source.grouping.tag_types if source.grouping is not None else ()
        if tag_types and isinstance(identity, RootModel) and type(identity) not in tag_types:
            raise ConfigurationError(f"{identity!r} is not a {tag_types[0].__name__}")
        value: DocumentId = plain(identity)
        if not self._storage.registry.mapping_for(source.aggregate_type).is_own_id(value):
            raise ConfigurationError(f"{value!r} is not an id of {source.aggregate_type.__name__}")
        return value

    def _slice_index(self, projection: Runnable | Subscription, tenant: str | None = None) -> SliceIndex | None:
        if not isinstance(projection, AggregateSource):
            return None
        return slice_index_of(self._context, self._storage.registry, projection, tenant)

    def _parks(self, projection: Runnable | Subscription) -> bool:
        if not isinstance(projection, AggregateSource) or not projection.can_park:
            return False
        # .NET has no way to write down a date as the id of a parked document.
        return self._storage.registry.mapping_for(projection.aggregate_type).id_type != "date"

    async def _settle_one(
        self, projection: str | type, identity: DocumentId, tenant: str, action: ParkedAction
    ) -> ParkedResult:
        runnable = self._context.projections.find(projection)
        if runnable not in self._context.projections.asynchronous:
            raise ConfigurationError(f"{runnable.name} is not async, so it never parks")
        if isinstance(runnable, AggregateSource):
            identity = self._plain_id(runnable, identity)
        shard = self._shard_of(runnable, tenant, identity)
        async with self._connections() as connect:
            return await self._settle(connect, shard, identity, tenant, action)

    async def _settle(
        self, connect: _Connect, shard: _Shard, identity: DocumentId, tenant: str, action: ParkedAction
    ) -> ParkedResult:
        source = shard.projection

        def result(outcome: ParkedOutcome, error: Exception | None = None) -> ParkedResult:
            return ParkedResult(identity=identity, tenant_id=tenant, outcome=outcome, error=error)

        if not isinstance(source, AggregateSource) or not self._parks(source):
            return result(ParkedOutcome.NOT_PARKED)
        await self._prepare(source)
        effects, log = self._side_effects(), ChangeLog()
        async with self._transaction(connect, effects, log) as (held, connection):
            if not await self._parking.find(connection, source, tenant, identity):
                return result(ParkedOutcome.NOT_PARKED)
            if not await self._may_run(connection, shard):
                # A daemon of .NET remembers what is parked, so it must do this itself.
                requested = await self._parking.request(connection, source, tenant, identity, action)
                return result(ParkedOutcome.REQUESTED if requested else ParkedOutcome.NOT_PARKED)
            position = await self._claim(connection, shard.projection, shard.tenant, shard.slices)
            if not (parked := await self._parking.find(connection, source, tenant, identity)):
                return result(ParkedOutcome.NOT_PARKED)
            grouping, unreadable = source.grouping, list[Failure]()
            go_on = grouping is not None and not grouping.can_be_reversed
            if grouping is None:
                events, unreadable = await self._load_stream(connection, source, identity, tenant, position)
            else:
                events = await find_events(
                    self._context,
                    connection,
                    source,
                    grouping,
                    self._slice_index(source, shard.tenant),
                    identity,
                    tenant,
                    after=parked.resume_after if go_on else 0,
                    up_to=position,
                )
            session = self._session(held, tenant, effects if self._options.side_effects else None, log)
            discard = action is ParkedAction.DISCARD
            after = max(parked.resume_after, shard.gate if shard.begun else await self._gate(connection, shard))
            try:
                await session.refold(
                    connection, source, identity, events, unreadable, discard=discard, resume_after=after, go_on=go_on
                )
                await session.finish(connection)
            except Exception as error:
                if not is_own_fault(error):
                    raise
                await self._parking.note_attempt(connection, source, tenant, identity, error)
                return result(ParkedOutcome.FAILED_AGAIN, error)
            await self._parking.unpark(connection, source, tenant, identity)
            left = len(await self._parking.held(connection, source, shard.tenant, shard.slices))
            await self._before_commit(self._context.options.async_listeners, session, log)
        outcome = ParkedOutcome.DISCARDED if discard else ParkedOutcome.REPLAYED
        shard.telemetry.count("unparked", 1, "identities", outcome=outcome.value.lower())
        shard.telemetry.count("skipped", _count_skipped(log))
        shard.telemetry.note_parked(left)
        await self._after_commit(self._context.options.async_listeners, session, log)
        return result(outcome)

    async def _may_run(self, connection: AsyncConnection[Any], shard: _Shard) -> bool:
        """Whether no other process has the lock of a shard. It cannot get it until the transaction ends."""
        is_ours = any(each.owned and each.lock_id == shard.lock_id for each in self._shards)
        if is_ours and self._options.mode is DaemonMode.HOT_COLD:
            return True
        async with connection.cursor(row_factory=scalar_row) as cursor:
            # Several such transactions can go on at once. They take turns when they claim the progress of a projection.
            await cursor.execute("select pg_try_advisory_xact_lock_shared(%s)", (shard.lock_id,))
            return bool(await cursor.fetchone())

    async def _load_stream(
        self,
        connection: AsyncConnection[Any],
        source: AggregateSource[Any],
        stream_id: DocumentId,
        tenant: str,
        up_to: int,
    ) -> tuple[list[Event[Any]], list[Failure]]:
        types = self._context.registry.aliases_of(tuple(source.event_types))
        values = {"stream": stream_id, "tenant": tenant, "up_to": up_to, "types": types}
        values["archived"] = source.include_archived_events
        only, stream_type = self._context.only_streams_of(source.stream_type)
        unreadable: list[Failure] = []
        async with connection.cursor(row_factory=dict_row) as cursor:
            query = sql.SQL(_LOAD_STREAM).format(
                events=self._context.table("mt_events"), stream_type=self._context.type_of_stream, filter=only
            )
            await cursor.execute(query, values | stream_type)
            return await self._read(await cursor.fetchall(), unreadable), unreadable

    async def _answer_requests(self, connect: _Connect, shard: _Shard) -> None:
        """Do what other processes, or operators of .NET, asked for."""
        shard.has_requests = False
        if isinstance(shard.projection, Subscription):
            return
        for each in await self.parked_identities(shard.projection.name, tenant=shard.tenant):
            if each.requested_action is not None and shard.has(each.identity):
                result = await self._settle(connect, shard, each.identity, each.tenant_id, each.requested_action)
                logger.info("%s was asked to handle %s: %s", shard.name, each.identity, result.outcome.value)

    # The background

    async def _run(self) -> None:
        listener: asyncio.Task[None] | None = None
        if self._context.options.notify_daemons:
            retry_after = self._options.slow_polling.total_seconds()
            listener = asyncio.create_task(listen(self._lifeline, self._appended, retry_after))
        try:
            async with self._connections() as connect:
                try:
                    async with asyncio.TaskGroup() as group:
                        group.create_task(self._watch())
                        group.create_task(self._tend_skips())
                        self._run_shard = lambda shard: group.create_task(self._work(connect, shard))
                        for shard in self._shards:
                            self._run_shard(shard)
                finally:
                    self._run_shard = None
                    with suppress(TimeoutError):
                        async with asyncio.timeout(self._options.drain_timeout.total_seconds()):
                            for shard in self._shards:
                                # As in .NET, the reason for a failure outlives the daemon.
                                if shard.owned and shard.state is ShardState.RUNNING:
                                    await self._note(connect, shard, ShardState.STOPPED)
        finally:
            if listener is not None:
                listener.cancel()
                await asyncio.wait({listener})
            self._keeps_watcher = False
            await self._forget_watcher()

    async def _watch(self) -> None:
        """Keep looking for new events, and for shards that nobody runs."""
        while not self._stopping.is_set():
            delay = self._options.slow_polling
            self._appended.clear()
            try:
                async with self._watching() as watcher:
                    await self._meet_tenants(watcher)
                    await self._seek_shards(watcher)
                    if self.running:
                        if await self._move_marks(watcher):
                            delay = self._options.fast_polling
                        await self._seek_requests(watcher)
                        await self._beat(watcher)
            except Exception:
                logger.exception("The daemon cannot look for new events, and will try again")
                await self._forget_watcher()
            self._looked.set()
            if await self._pause(delay.total_seconds(), self._appended):
                await self._pause(_GATHERING)

    async def _move_marks(self, watcher: AsyncConnection[Any]) -> bool:
        """Let shards know how far they can go. Returns whether that is further than before."""
        marks, is_further = await self._detect(watcher), False
        for shard in [shard for shard in self._shards if shard.tenant in marks]:
            mark = marks[shard.tenant]
            if mark > shard.mark:
                shard.mark, is_further = mark, True
                shard.wake.set()
            if shard.owned and shard.first_mark is None:
                shard.first_mark = mark
                shard.wake.set()
        return is_further

    async def _tend_skips(self) -> None:
        """Look for events that the mark has passed, let projections take them in, and forget what is old."""
        detection, retention = self._context.options.late_events, self._options.skip_retention
        if detection is None and retention is None:
            return
        interval = (detection.interval if detection is not None else _PURGE_CHECK).total_seconds()
        next_purge = 0.0
        # Daemons of many databases take turns, as each keeps its place within the interval.
        await self._pause(random.uniform(0, interval))  # noqa: S311
        while not self._stopping.is_set():
            now = asyncio.get_running_loop().time()
            leads = bool(self._shards) and min(self._shards, key=lambda shard: shard.name).owned
            try:
                async with await self._lifeline.connect() as connection:
                    if detection is not None:
                        if leads:
                            await self._late_events.find(connection, detection.window)
                        await self._take_in_late_events(connection)
                    if (
                        leads
                        and retention is not None
                        and now >= next_purge
                        and await self._late_events.exists(connection)
                    ):
                        next_purge = now + _PURGE_INTERVAL
                        keep = max(retention, detection.window) if detection is not None else retention
                        names = sorted({s.projection.name for s in self._shards if _is_of_one_stream(s.projection)})
                        await self._late_events.purge(connection, names, keep, detects=detection is not None)
            except Exception:
                logger.exception("The daemon cannot look for late events, and will try again")
            await self._pause(interval)

    async def _take_in_late_events(self, connection: AsyncConnection[Any]) -> None:
        """Build the documents again that lack a late event, for the projections that run here."""
        shards = [shard for shard in self._shards if shard.owned and _is_of_one_stream(shard.projection)]
        if not shards or not (
            late := await self._late_events.owed(connection, sorted({s.projection.name for s in shards}))
        ):
            return
        for shard in shards:
            projection = cast("AggregateSource[Any]", shard.projection)
            handled = self._context.registry.aliases_of(tuple(projection.event_types))
            streams: dict[tuple[str, str], list[OwedRepair]] = {}
            for event in late:
                if projection.name not in event.repaired and shard.tenant in (None, event.tenant_id):
                    streams.setdefault((event.tenant_id, event.stream_id), []).append(event)
            for (tenant, stream), events in streams.items():
                sequences = [event.sequence for event in events]
                guids = self._context.options.stream_identity is StreamIdentity.GUID
                stream_id = UUID(stream) if guids else stream
                if not shard.has(stream_id):
                    continue
                if any(event.event_type in handled for event in events):
                    try:
                        await self.rebuild_identity(projection.name, stream_id, tenant=tenant)
                    except Exception:
                        logger.exception(
                            "%s cannot take in the late events %s, and will try again", shard.name, sequences
                        )
                        continue
                    logger.info("%s has taken in the late events %s", shard.name, sequences)
                await self._late_events.note_repaired(connection, projection.name, tenant, sequences)

    def _wants(self, shard: _Shard) -> bool:
        name = shard.projection.name
        in_general = self._choices.get((name, None), self._options.only is None or name in self._options.only)
        return self._choices.get((name, shard.tenant), in_general)

    async def _seek_shards(self, watcher: AsyncConnection[Any]) -> None:
        await self._share_out(watcher)
        # The lock of a projection is for all tenants, of which there can be many.
        locked = {shard.lock_id: True for shard in self._shards if shard.owned}
        for shard in self._shards:
            if shard.owned or shard.barred or not self._wants(shard):
                continue
            if self._options.mode is DaemonMode.HOT_COLD:
                if shard.lock_id not in locked:
                    cursor = await watcher.execute("select pg_try_advisory_lock(%s)", (shard.lock_id,))
                    row = await cursor.fetchone()
                    locked[shard.lock_id] = bool(row and row[0])
                if not locked[shard.lock_id]:
                    continue
                logger.info("The daemon in this process now runs %s", shard.name)
            shard.owned, shard.position = True, 0
            shard.wake.set()

    async def _share_out(self, watcher: AsyncConnection[Any]) -> None:
        """Let every process have as many shards of a projection as the others.

        Otherwise the first one to start would have all of them, as in .NET. There, one process uses all processors.
        """
        for shard in [shard for shard in self._shards if shard.leaving and not shard.busy.locked()]:
            await watcher.execute("select pg_advisory_unlock(%s)", (shard.lock_id,))
            shard.owned = shard.leaving = False
            shard.barred, shard.free_since, shard.state = True, None, ShardState.STOPPED
            logger.info("The daemon in this process leaves %s to another one", shard.name)
        now = asyncio.get_running_loop().time()
        if not self._meetings or now < self._next_balance:
            return
        self._next_balance = now + _BALANCING
        teams = {
            meeting: [shard for shard in self._shards if shard.projection.name == name and self._wants(shard)]
            for name, meeting in self._meetings.items()
        }
        for meeting, shards in teams.items():
            if shards and meeting not in self._present:
                await watcher.execute("select pg_advisory_lock_shared(%s)", (meeting,))
                self._present.add(meeting)
            elif not shards and meeting in self._present:
                await watcher.execute("select pg_advisory_unlock_shared(%s)", (meeting,))
                self._present.discard(meeting)
        ids = [*self._present, *(shard.lock_id for shards in teams.values() for shard in shards)]
        cursor = await watcher.execute(_HOLDERS, {"ids": ids})
        holders: dict[int, set[int]] = {}
        own = 0
        for lock_id, process, own in await cursor.fetchall():  # noqa: B007
            holders.setdefault(lock_id, set()).add(process)
        for meeting, shards in teams.items():
            if shards:
                self._share_out_one(shards, holders, holders.get(meeting, set()) | {own}, own, now)

    @staticmethod
    def _share_out_one(
        shards: list[_Shard], holders: dict[int, set[int]], members: set[int], own: int, now: float
    ) -> None:
        """Decide which shards of a projection to give away, and which not to take."""
        counts = dict.fromkeys(members, 0)
        for shard in shards:
            for process in holders.get(shard.lock_id, set()) & members:
                counts[process] += 1
        mine, fewest = counts[own], min(counts.values())
        owned = [shard for shard in shards if shard.owned]
        if not any(shard.leaving for shard in owned):
            # A difference of one stays, or a shard would go back and forth.
            for shard in owned[len(owned) - (mine - fewest) // 2 :]:
                shard.leaving = True
        may_take = max(ceil(len(shards) / len(members)) - mine, 0)
        for shard in shards:
            if shard.owned or holders.get(shard.lock_id):
                shard.barred, shard.free_since = False, None
            elif may_take:
                may_take -= 1
                shard.barred, shard.free_since = False, None
            else:
                # Somebody else should take it. If nobody does, perhaps because of `DaemonOptions.only`, we do.
                shard.free_since = now if shard.free_since is None else shard.free_since
                shard.barred = now - shard.free_since < _PATIENCE

    async def _seek_requests(self, watcher: AsyncConnection[Any]) -> None:
        now = asyncio.get_running_loop().time()
        if now < self._next_heartbeat:
            return
        self._next_heartbeat = now + self._options.heartbeat.total_seconds()
        requested = {
            ((row.projection_name, row.projection_version, self._context.partition_of(row.tenant_id)), row.identity)
            for row in await self._parking.fetch(watcher)
            if row.requested_action
        }
        for shard in self._shards:
            own = shard.projection.name, shard.projection.version, shard.tenant
            if shard.owned and any(key == own and shard.has(identity) for key, identity in requested):
                shard.has_requests = True
                shard.wake.set()
            grouping = shard.projection.grouping if isinstance(shard.projection, AggregateSource) else None
            options = grouping.slice_index if grouping is not None else None
            if shard.owned and options is not None and options.retention is not None and now >= shard.next_prune:
                shard.next_prune, shard.must_prune = now + options.prune_interval.total_seconds(), True
                shard.wake.set()

    async def _beat(self, watcher: AsyncConnection[Any]) -> None:
        now, interval = asyncio.get_running_loop().time(), self._options.status_heartbeat
        if interval is not None and now >= self._next_beat:
            self._next_beat = now + interval.total_seconds()
            await beat(self._context, watcher, [shard.name for shard in self._shards if shard.owned])

    async def _note(self, connect: _Connect, shard: _Shard, state: ShardState, error: Exception | None = None) -> None:
        """Let others know how a shard is doing. Nothing depends on it, so it may fail."""
        if state is shard.state and error is None:
            return
        shard.state = state
        try:
            async with self._transaction(connect) as (_, connection):
                await note_state(self._context, connection, shard.name, state, error)
        except Exception:
            logger.warning("The daemon cannot note that %s is %s", shard.name, state.value, exc_info=True)

    async def _work(self, connect: _Connections, shard: _Shard) -> None:
        try:
            await self._keep_applying(connect, shard)
        finally:
            await shard.coming.drop()

    async def _keep_applying(self, connect: _Connections, shard: _Shard) -> None:
        """Apply events to one projection whenever there are any."""
        failures = 0
        while not self._stopping.is_set() and not shard.is_gone:
            await shard.wake.wait()
            shard.wake.clear()
            while (
                shard.owned
                and not shard.leaving
                and shard.first_mark is not None
                and not (self._stopping.is_set() or shard.halt.is_set() or shard.is_gone)
            ):
                delay = 0.0
                async with shard.busy:
                    try:
                        if not shard.begun:
                            shard.position = await self._begin(connect, shard, shard.first_mark)
                            shard.begun = True
                            await self._note(connect, shard, ShardState.RUNNING)
                        if shard.has_requests:
                            await self._answer_requests(connect, shard)
                        if shard.must_prune:
                            await self._prune(connect, shard)
                        if shard.position >= shard.mark and not shard.rewound:
                            shard.error, failures = None, 0
                            await self._note(connect, shard, ShardState.RUNNING)
                            break
                        shard.rewound = False
                        shard.position = await self._advance(connect, shard, shard.mark, in_background=True)
                    except Exception as error:
                        if shard.tenant is not None and isinstance(error, UnknownTenantError):
                            logger.info("%s ends, because the tenant was removed", shard.name)
                            self._forget(shard)
                            break
                        shard.error = error
                        delay = min(2.0**failures, _LONGEST_RETRY)
                        failures += 1
                        if not isinstance(error, ProjectionDefinitionChangedError):
                            logger.exception("%s failed. It will be tried again in %s seconds", shard.name, delay)
                        elif self._context.definitions.refuse(shard.name, str(error)):
                            logger.warning("%s does not run. %s", shard.name, error)
                        await self._note(connect, shard, ShardState.PAUSED, error)
                    else:
                        shard.error, failures = None, 0
                        await self._note(connect, shard, ShardState.RUNNING)
                if delay:
                    await self._pause(delay, shard.halt)
            await shard.coming.drop()

    async def _prune(self, connect: _Connect, shard: _Shard) -> None:
        """Forget old rows of a slice index, but none that a parked document needs."""
        shard.must_prune = False
        index, source = self._slice_index(shard.projection, shard.tenant), shard.projection
        if index is None or not isinstance(source, AggregateSource) or source.grouping is None:
            return
        options = source.grouping.slice_index
        if options is None or options.retention is None:
            return
        await self._prepare(source)
        async with self._transaction(connect) as (_, connection):
            position = await self._claim(connection, shard.projection, shard.tenant, shard.slices)
            parked = await self._parking.fetch(connection, source, shard.tenant)
            await index.prune(connection, min([position, *(each.resume_after for each in parked)]), options.retention)

    async def _pause(self, seconds: float, *signals: asyncio.Event) -> bool:
        """Wait this long, or until the daemon stops or there is one of these signals. Returns whether there was one."""
        waiters = {asyncio.ensure_future(signal.wait()) for signal in (self._stopping, *signals)}
        done, _ = await asyncio.wait(waiters, timeout=seconds, return_when=asyncio.FIRST_COMPLETED)
        for waiter in waiters:
            waiter.cancel()
        return bool(done)

    # Applying events

    async def _advance(self, connect: _Connections, shard: _Shard, up_to: int, *, in_background: bool = False) -> int:
        """Apply the next events, and return how far the projection is now."""
        try:
            return await self._apply_next(connect, shard, up_to, in_background=in_background)
        except BaseException:
            await shard.coming.drop()  # When it is tried again, the events may be others.
            raise

    async def _apply_next(self, connect: _Connections, shard: _Shard, up_to: int, *, in_background: bool) -> int:
        projection, tenant = shard.projection, shard.tenant or DEFAULT_TENANT
        await self._prepare(projection)
        delivery: _Delivery | None = None
        parks = self._parks(projection)
        by_stream = isinstance(projection, AggregateSource) and projection.grouping is None
        failures: list[Failure] | None = [] if parks and self._options.park_failures else None
        effects, log = self._side_effects(), ChangeLog()
        listeners: list[ChangeListener] = []
        telemetry, isolation = (
            shard.telemetry,
            Isolation(failures=failures, index=self._slice_index(projection, shard.tenant)),
        )
        async with self._transaction(connect, effects, log, tenant) as (held, connection):
            position = await self._claim(connection, shard.projection, shard.tenant, shard.slices)
            if position >= up_to or (in_background and (self._stopping.is_set() or shard.halt.is_set())):
                return position
            if not position or position < shard.position:
                # It is new, or something else has removed its progress, such as a rebuild in other shards.
                await check_no_rebuild(self._context, connection, shard.name)
                await self._check_layout(connection, projection, fence=True)
            gated = position < shard.gate
            silent = gated or not self._options.side_effects
            if gated:
                up_to = min(up_to, shard.gate)
            # Nobody knows to which documents of many streams an event belongs that cannot be read.
            with telemetry.span("loading", event_floor=position):
                own_failures = failures if by_stream else None
                if (ready := await shard.coming.take(position, up_to)) is not None:
                    page, found = ready
                    if own_failures is not None:
                        own_failures += found or ()
                else:
                    page = await self._load(
                        connection,
                        projection,
                        position,
                        up_to,
                        own_failures,
                        tenant=shard.tenant,
                        slices=shard.slices,
                    )
            await self._load_next(
                shard.coming,
                connect,
                projection,
                page,
                up_to,
                shard.tenant,
                shard.slices,
                parks=own_failures is not None,
            )
            position = page.sequence_ceiling
            session = self._session(held, tenant, effects, log)
            tags = {
                "page_size": len(page.events),
                "event_floor": page.sequence_floor,
                "event_ceiling": page.sequence_ceiling,
            }
            if not isinstance(projection, Subscription):
                parked = set[tuple[str, str]]()
                for member in members_of(projection):
                    part = _Part(member.name, projection.version)
                    parked |= await self._parking.held(connection, part, shard.tenant, shard.slices)
                if parked and not parks:
                    # Its rules were others when they were parked. We would skip the events that wait for them.
                    raise ConfigurationError(
                        f"{projection.name} has parked documents, but cannot find their events; see use_slice_index(),"
                        " or rebuild the projection"
                    )
                isolation.parked, isolation.grouping = parked, lambda: telemetry.span("grouping", **tags)
                with telemetry.span("execution", **tags):
                    await self._project(
                        held,
                        connection,
                        projection,
                        page,
                        isolation,
                        None if silent else effects,
                        log,
                        tenant=shard.tenant,
                    )
            elif page.events:
                with telemetry.span("execution", **tags):
                    delivery = await self._deliver(held, connection, projection, page, effects, log, tenant)
                session = delivery.session
                if delivery.failure is not None:
                    _, position = delivery.failure
            if page.events:
                own = delivery.listener if delivery is not None else None
                listeners += [*self._context.options.async_listeners, *([own] if own is not None else [])]
            await self._before_commit(listeners, session, log)
            await self._record(connection, projection, position, shard.tenant, shard.slices)
        telemetry.count("processed", len(page.events))
        telemetry.count("skipped", _count_skipped(log))
        telemetry.count("parked", len(failures or ()), "identities")
        telemetry.count("parked.held_events", isolation.held_events, "events")
        telemetry.note_parked(len(isolation.parked) + len(failures or ()))
        telemetry.measure_gap(max(shard.mark, position) - position)
        await self._after_commit(listeners, session, log)
        if delivery is not None and delivery.failure is not None:
            raise delivery.failure[0]
        return position

    async def _prepare(self, projection: Runnable | Subscription) -> None:
        """Do what cannot be done within the transaction."""
        await self._context.prepare()
        await open_lookups(self._context, self._storage)
        written = [] if isinstance(projection, Subscription) else [projection]
        for each in written:
            if (index := self._slice_index(each)) is not None and isinstance(each, AggregateSource):
                await self._storage.slice_index(
                    index.name, self._storage.registry.mapping_for(each.aggregate_type).id_type
                )
        # Events can be appended, too.
        for each in (*written, *self._context.projections.inline):
            await open_tables(self._storage, each)

    async def _begin(self, connect: _Connect, shard: _Shard, mark: int, *, catching_up: bool = False) -> int:
        """Bring a shard to where it starts, unless it has been further, and return where it is."""
        projection, tenant = shard.projection, shard.tenant
        await self._context.prepare()
        if not isinstance(projection, Subscription) and self._context.options.track_definitions:
            async with self._transaction(connect) as (_, connection):
                reason = await self._context.definitions.check(connection, projection)
            if reason:
                raise ProjectionDefinitionChangedError(projection.name, reason)
        async with self._transaction(connect) as (_, connection):
            at_once = [shard.slices]
            if projection.start_from.kind is StartKind.AFTER_INLINE:
                at_once = ranges_of(projection)  # A stream must not miss events because its shard starts later.
            is_new = not await self._has_progress(connection, [name_of_shard(projection, tenant, x) for x in at_once])
            positions = {slices: await self._claim(connection, projection, tenant, slices) for slices in at_once}
            position = positions[shard.slices]
            await check_no_rebuild(self._context, connection, shard.name)
            await self._check_layout(connection, projection)
            if isinstance(projection, CompositeProjection):
                await self._check_parts(connection, projection, position, tenant)
            shard.gate = await self._gate(connection, shard)
            start = projection.start_from
            if start.kind is StartKind.PRESENT:
                floor = None if catching_up and position else mark
            elif (floor := await read_floor(self._context, connection, projection.name, tenant)) is None:
                # As in .NET, a floor in the database wins over all of these.
                match start.kind:
                    case StartKind.FIRST_RUN:
                        floor = await pin_floor(self._context, connection, projection.name, mark, tenant)
                    case StartKind.AFTER_INLINE if is_new:
                        floor = await last_issued(self._context, connection, tenant)
                    case StartKind.PRIOR_VERSION:
                        prior = await self._prior_progress(connection, projection, tenant)
                        key = f"backfill:{projection.name}:{start.name}"  # as .NET names it
                        reached = position if prior is None else prior
                        floor = await pin_mark(self._context, connection, key, reached, tenant)
                    case StartKind.SEQUENCE | StartKind.TIME if not position:
                        floor = await self._configured_floor(connection, start, mark, tenant)
            if floor is not None and floor > position:
                position = floor
                await self._check_layout(connection, projection, fence=True)
                for slices in at_once:
                    await self._record(connection, projection, position, tenant, slices)
            if (index := self._slice_index(projection, tenant)) is not None:
                # What the projection applied before it had the index is missing there.
                await pin_mark(self._context, connection, index.mark_key, 0 if is_new else position, tenant)
        return position

    async def _configured_floor(
        self, connection: AsyncConnection[Any], start: StartFrom, otherwise: int, tenant: str | None
    ) -> int:
        """Where the settings say that a projection starts, also when it is rebuilt."""
        if start.kind is StartKind.TIME and start.since is not None:
            return await self._before(connection, start.since, otherwise, tenant)
        return start.after

    async def _check_layout(
        self, connection: AsyncConnection[Any], projection: Runnable | Subscription, *, fence: bool = False
    ) -> None:
        """Refuse to go on if the events may have been applied by another number of shards."""
        if isinstance(projection, AggregateSource) and not self._context.options.partition_events_by_tenant:
            layout = ShardLayout(self._context, projection)
            if fence:
                await layout.fence(connection)
            await layout.check(connection)

    async def _has_progress(self, connection: AsyncConnection[Any], names: list[str]) -> bool:
        query = sql.SQL("select from {} where name = any(%s) limit 1").format(
            self._context.table("mt_event_progression")
        )
        return await (await connection.execute(query, (names,))).fetchone() is not None

    async def _gate(self, connection: AsyncConnection[Any], shard: _Shard) -> int:
        """How far the last version before this one has come, if this one must stay silent until then."""
        projection = shard.projection
        if (
            isinstance(projection, Subscription)
            or projection.version == 1
            or not projection.gate_side_effects_behind_prior_version
        ):
            return 0
        return await self._prior_progress(connection, projection, shard.tenant) or 0

    async def _prior_progress(
        self, connection: AsyncConnection[Any], projection: Runnable | Subscription, tenant: str | None
    ) -> int | None:
        """How far the last version before this one has come, if there is one."""
        if tenant is None:
            return await prior_progress(self._context, connection, projection)
        earlier = [shard_name(_Part(projection.name, version), tenant) for version in range(1, projection.version)]
        query = sql.SQL(
            "select last_seq_id from {} where name = any(%(names)s) order by array_position(%(names)s, name) desc"
        ).format(self._context.table("mt_event_progression"))
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, {"names": earlier})
            progress: int | None = await cursor.fetchone()
        return progress

    async def _before(
        self, connection: AsyncConnection[Any], since: datetime, otherwise: int, tenant: str | None
    ) -> int:
        """The sequence number before the first event since a time."""
        query = sql.SQL(
            "select min(seq_id) - 1 from {} where timestamp >= %(since)s"
            " and (%(tenant)s::text is null or tenant_id = %(tenant)s)"
        ).format(self._context.table("mt_events"))
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, {"since": since, "tenant": tenant})
            before: int | None = await cursor.fetchone()
        return otherwise if before is None else before

    async def _position(self, connection: AsyncConnection[Any], name: str) -> int:
        query = sql.SQL("select last_seq_id from {} where name = %s").format(
            self._context.table("mt_event_progression")
        )
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, (name,))
            return int(await cursor.fetchone() or 0)

    async def _claim(
        self,
        connection: AsyncConnection[Any],
        projection: Runnable | Subscription,
        tenant: str | None,
        slices: SliceRange | None = None,
        *,
        rebuilds: bool = False,
    ) -> int:
        """Lock the progress of a shard and return it. This is why no event is applied twice, whoever else tries to."""
        if tenant is not None:
            await hold_tenant(connection, self._context.options, tenant)
        name = name_of_shard(projection, tenant, slices)
        table = self._context.table("mt_event_progression")
        await connection.execute(
            sql.SQL("insert into {} (name, last_seq_id) values (%s, 0) on conflict (name) do nothing").format(table),
            (name,),
        )
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(
                sql.SQL("select last_seq_id from {} where name = %s for update").format(table), (name,)
            )
            position = int(await cursor.fetchone() or 0)
        if not is_fence(position):
            return position
        if not rebuilds:
            await ShardLayout(self._context, projection).check(connection)
        return 0

    async def _record(
        self,
        connection: AsyncConnection[Any],
        projection: Runnable | Subscription,
        position: int,
        tenant: str | None,
        slices: SliceRange | None = None,
    ) -> None:
        """Note how far a projection is. As in .NET, the parts of a composite projection have progress of their own."""
        query = sql.SQL(
            "insert into {} (name, last_seq_id, last_updated) select name, %s, transaction_timestamp()"
            " from unnest(%s::text[]) as name on conflict (name)"
            " do update set last_seq_id = excluded.last_seq_id, last_updated = excluded.last_updated"
        ).format(self._context.table("mt_event_progression"))
        await connection.execute(
            query, (position, [name_of_shard(projection, tenant, slices), *_parts(projection, tenant)])
        )

    async def _check_parts(
        self, connection: AsyncConnection[Any], projection: Runnable, position: int, tenant: str | None
    ) -> None:
        """Refuse a composite projection whose parts have not applied the same events. It would repeat or miss some."""
        parts = _parts(projection, tenant)
        query = sql.SQL("select name, last_seq_id from {} where name = any(%s)")
        cursor = await connection.execute(query.format(self._context.table("mt_event_progression")), (parts,))
        progress = dict(await cursor.fetchall())
        if different := [name for name in parts if (progress.get(name) or 0) != position]:
            raise ConfigurationError(
                f"{', '.join(different)} did not run as a part of {projection.name} so far; rebuild {projection.name}"
            )

    async def _load(
        self,
        connection: AsyncConnection[Any],
        projection: Runnable | Subscription,
        after: int,
        up_to: int,
        failures: list[Failure] | None = None,
        types: tuple[type, ...] = (),
        *,
        tenant: str | None,
        slices: SliceRange | None = None,
        rebuilds: bool = False,
    ) -> EventRange:
        """The next events, at most as many as fit in one batch. With a list for failures, unreadable ones go there.

        These are what the projection needs, or only some `types`, or those of a tenant or some slices.
        A rebuild takes more of them, because it is one transaction anyway.
        """
        usual = projection.batch_size or self._options.batch_size
        limit = usual * _REBUILT_AT_ONCE if rebuilds and projection.batch_size is None else usual
        only, stream_type = self._context.only_streams_of(projection.stream_type)
        types = types or tuple(projection.event_types) or (BaseModel,)
        values = {
            "after": after,
            "up_to": up_to,
            "types": self._context.registry.aliases_of(types),
            "archived": projection.include_archived_events,
            **stream_type,
            "limit": limit,
            "tenant": tenant,
        }
        own: sql.Composable = sql.SQL("" if tenant is None else "and e.tenant_id = %(tenant)s")
        if slices is not None:
            is_uuid = self._context.options.stream_identity is StreamIdentity.GUID
            own = sql.SQL("and {}").format(slices.condition(is_uuid=is_uuid))
        query = sql.SQL(_LOAD).format(
            events=self._context.table("mt_events"), stream_type=self._context.type_of_stream, filter=only, own=own
        )
        async with connection.cursor(row_factory=dict_row) as cursor:
            cursor.adapters.register_loader("jsonb", TextLoader)  # The data is read from its text.
            up_to = await self._execute_within_limits(
                cursor, query, values, usual, name_of_shard(projection, tenant, slices)
            )
            rows = await cursor.fetchall()
            events = await self._read(rows, failures)
            if isinstance(projection, Subscription) and self._context.registry.has_shared_names:
                events = [event for event in events if isinstance(event.data, types)]
            if _groups_by_tags(projection):
                events = await TagStore(self._context, DEFAULT_TENANT).read_tags(cursor, events)
        return EventRange(after, rows[-1]["seq_id"] if len(rows) == limit else up_to, events)

    async def _load_next(
        self,
        coming: _NextPage,
        connect: _Connections,
        projection: Runnable | Subscription,
        page: EventRange,
        up_to: int,
        tenant: str | None,
        slices: SliceRange | None = None,
        *,
        parks: bool = False,
        rebuilds: bool = False,
    ) -> None:
        """Begin to load what comes after a page, unless that was all or everybody is busy."""
        after = page.sequence_ceiling
        if after >= up_to:
            return

        async def load(connect: _Connect) -> tuple[EventRange, list[Failure] | None]:
            failures: list[Failure] | None = [] if parks else None
            async with self._transaction(connect) as (_, connection):
                page = await self._load(
                    connection, projection, after, up_to, failures, tenant=tenant, slices=slices, rebuilds=rebuilds
                )
                return page, failures

        coming.after, coming.task = after, await connect.use_spare(load)

    async def _execute_within_limits(
        self, cursor: AsyncCursor[DictRow], query: sql.Composed, values: dict[str, Any], least: int, name: str
    ) -> int:
        """Load a page, and return up to where. To find rare events among many can take longer than the server allows.

        Then the page covers fewer sequence numbers, though at `least` those of a usual page. It may be empty, but the
        projection gets ahead.
        """
        after = values["after"]
        while True:
            width = self._widths.get(name)
            up_to = values["up_to"] if width is None else min(values["up_to"], after + width)
            if up_to - after <= least:
                await cursor.execute(query, {**values, "up_to": up_to})
                return int(up_to)
            try:
                async with cursor.connection.transaction():
                    await cursor.execute(query, {**values, "up_to": up_to})
            except psycopg.errors.QueryCanceled:
                self._widths[name] = max(least, (up_to - after) // 10)
                logger.warning(
                    "Loading events %s to %s for %s took too long. It goes on with %s at a time",
                    after + 1,
                    up_to,
                    name,
                    self._widths[name],
                )
            else:
                if up_to == values["up_to"]:
                    self._widths.pop(name, None)
                return int(up_to)

    async def _read(self, rows: list[DictRow], failures: list[Failure] | None) -> list[Event[Any]]:
        events = []
        for row in rows:
            try:
                events.append(await self._context.read_event(row))
            except SerializationError as error:
                if failures is None:
                    raise
                failures.append(Failure(self._context.describe_event(row, None), error))
        return events

    async def _project(
        self,
        held: SessionConnection,
        connection: AsyncConnection[Any],
        projection: Runnable,
        page: EventRange,
        isolation: Isolation,
        effects: SideEffects | None = None,
        log: ChangeLog | None = None,
        *,
        tenant: str | None,
    ) -> None:
        """Apply events, except to parked documents. With a list for failures, documents that fail are parked."""
        by_stream = isinstance(projection, AggregateSource) and projection.grouping is None
        isolation.sole_reader = not isinstance(projection, CompositeProjection)
        parked, failures = isolation.parked, isolation.failures
        if by_stream:
            isolation.held_events += sum(_document(event) in parked for event in page.events)
        if failures:  # Events that cannot be read. One for each document is enough.
            first = {_document(failure.event): failure for failure in reversed(failures)}
            failures[:] = [failure for key, failure in first.items() if key not in parked]
            parked = parked | first.keys()
        tenants: dict[str, list[Event[Any]]] = {}
        documents = isolation.documents
        documents |= {_document(failure.event) for failure in failures or ()}
        for event in page.events:
            if not by_stream:
                # The rules of the projection tell to which documents this belongs, which may be parked.
                tenants.setdefault(event.tenant_id, []).append(event)
            elif not parked or _document(event) not in parked:
                tenants.setdefault(event.tenant_id, []).append(event)
                documents.add(_document(event))
        sessions = {tenant_id: self._session(held, tenant_id, effects, log) for tenant_id in tenants}
        told = defaultdict[str, list[Event[Any]]](list)
        for stage in projection.stages if isinstance(projection, CompositeProjection) else [[projection]]:
            results = defaultdict[str, list[Event[Any]]](list)
            for member in next(iter(sessions.values())).in_order(stage) if sessions else ():
                if isinstance(member, AggregateSource) and member.grouping and member.grouping.spans_tenants:
                    sessions.setdefault(DEFAULT_TENANT, self._session(held, DEFAULT_TENANT, effects, log))
                    synthetic = [*chain.from_iterable(told.values())]
                    given = {DEFAULT_TENANT: [*synthetic, *chain.from_iterable(tenants.values())]}
                    given[DEFAULT_TENANT].sort(key=lambda event: event.sequence)
                else:
                    given = {tenant_id: [*told[tenant_id], *tenants.get(tenant_id, ())] for tenant_id in sessions}
                for tenant_id, group in given.items():
                    if group:
                        results[tenant_id] += await sessions[tenant_id].project(
                            connection, member, group, inline=False, isolation=isolation
                        )
            for tenant_id, changes in results.items():
                told[tenant_id] += changes
        for session in sessions.values():
            await session.finish(connection)
        if failures:
            await self._park(connection, projection, page, failures, len(documents), tenant)

    async def _park(
        self,
        connection: AsyncConnection[Any],
        projection: Runnable,
        page: EventRange,
        failures: list[Failure],
        documents: int,
        tenant: str | None,
    ) -> None:
        options, name = self._options, projection.name
        total = len(await self._parking.held(connection, projection, tenant)) + len(failures)
        if len(failures) >= options.parked_trip_minimum and len(failures) > documents * options.parked_trip_fraction:
            reason = f"failed for {len(failures)} of {documents} documents at once"
            raise ParkedLimitReachedError(name, reason) from failures[0].error
        if total > options.max_parked:
            reason = f"would have {total} parked documents, and may have {options.max_parked}"
            raise ParkedLimitReachedError(name, reason) from failures[0].error
        await self._parking.park(connection, projection, page.sequence_floor, failures)
        for failure in failures:
            logger.error(
                "%s failed for %s at event %s. The document is parked, and the others go on",
                name,
                failure.identity,
                failure.event.sequence,
                exc_info=failure.error,
            )

    async def _deliver(
        self,
        held: SessionConnection,
        connection: AsyncConnection[Any],
        subscription: Subscription,
        page: EventRange,
        effects: SideEffects,
        log: ChangeLog,
        tenant: str,
    ) -> _Delivery:
        session = SubscriptionSession(
            self._context,
            self._storage,
            self._tombstones,
            tenant,
            connection=held,
            side_effects=effects,
            log=log,
        )
        controller = SubscriptionController(subscription, session, page)
        listener = await subscription.process_events(page, controller, session)
        await session.flush(connection)
        return _Delivery(session, listener, controller.failure)

    async def _before_commit(
        self, listeners: Sequence[ChangeListener], session: ProjectionSession, log: ChangeLog
    ) -> None:
        for listener in listeners:
            await listener.before_commit(session, log.change_set())
            await session.complete()

    async def _after_commit(
        self, listeners: Sequence[ChangeListener], session: ProjectionSession, log: ChangeLog
    ) -> None:
        for listener in listeners:
            try:
                await listener.after_commit(session, log.change_set())
            except Exception:
                # The work is saved, so there is nothing to repeat.
                logger.exception("%s failed after a commit", type(listener).__name__)

    # Connections. The daemon has its own, so that it never keeps sessions of the application waiting.

    @asynccontextmanager
    async def _connections(self) -> AsyncGenerator[_Connections]:
        """A few connections, for which everything takes turns.

        That also limits how many events are in memory at once, because they are only loaded with a connection. Each
        projection has at most one more page that was loaded in advance. Waiting for a turn can take long if there are
        many tenants, which the pool would see as a failure.
        """
        async with self._lifeline.make_pool(WatchedConnection, min_size=0, max_size=_AT_ONCE) as pool:
            yield _Connections(pool, self._context.options.telemetry.track_connections)

    @asynccontextmanager
    async def _transaction(
        self,
        connect: _Connect,
        effects: SideEffects | None = None,
        log: ChangeLog | None = None,
        tenant: str = DEFAULT_TENANT,
    ) -> AsyncGenerator[tuple[SessionConnection, AsyncConnection[Any]]]:
        held = await connect()
        try:
            async with held("marten.batch.pages.execution.started") as connection:
                yield held, connection
                if effects is not None:
                    await effects.before_commit(self._session(held, tenant, effects, log))
            await held.commit()
        except BaseException:
            await held.rollback()
            for owner, sequences in effects.drawn.items() if effects is not None else ():
                self._tombstones.enqueue(sequences, owner)
            raise
        else:
            if log is not None:
                describe_saved(held.span, log)
        finally:
            held.span.end()
        if effects is not None:
            await effects.after_commit()

    def _side_effects(self) -> SideEffects:
        return SideEffects(self._context.options.message_outbox)

    def _session(
        self, held: SessionConnection, tenant: str, effects: SideEffects | None, log: ChangeLog | None = None
    ) -> ProjectionSession:
        return ProjectionSession(
            self._context, self._storage, self._tombstones, tenant, connection=held, side_effects=effects, log=log
        )

    @asynccontextmanager
    async def _watching(self) -> AsyncGenerator[AsyncConnection[Any]]:
        async with self._watcher_lock:
            if self._watcher is None:
                self._watcher = await self._lifeline.connect(autocommit=True)
            try:
                yield self._watcher
            finally:
                if not self._keeps_watcher:
                    await self._close_watcher()

    async def _forget_watcher(self) -> None:
        async with self._watcher_lock:
            await self._close_watcher()

    async def _close_watcher(self) -> None:
        """This releases the locks of all shards."""
        has_locks = self._options.mode is DaemonMode.HOT_COLD and bool(
            self._present or any(shard.owned for shard in self._shards)
        )
        self._present.clear()
        self._next_balance = 0.0
        for shard in self._shards:
            shard.owned = shard.leaving = shard.barred = False
        watcher, self._watcher = self._watcher, None
        if watcher is None:
            return
        try:
            if has_locks and not watcher.closed:
                # The database may notice only later that a connection is closed. Until then, nobody could take over.
                with suppress(psycopg.Error, TimeoutError):
                    async with asyncio.timeout(_LAST_WORDS):
                        await watcher.execute("select pg_advisory_unlock_all()")
        finally:
            await watcher.close()


class _Part(NamedTuple):
    """A version of a projection, as far as names are concerned."""

    name: str
    version: int
    shard_count: int = 1


def _parts(projection: Runnable | Subscription, tenant: str | None) -> list[str]:
    """The names under which .NET records the progress of the parts of a composite projection."""
    if not isinstance(projection, CompositeProjection):
        return []
    return [shard_name(_Part(member.name, projection.version), tenant) for member in members_of(projection)]


def _is_of_one_stream(projection: Runnable | Subscription) -> bool:
    return isinstance(projection, AggregateSource) and projection.grouping is None


def _count_skipped(log: ChangeLog) -> int:
    return sum(isinstance(document, DeadLetterEvent) for document in (*log.inserted, *log.updated))


def _document(event: Event[Any]) -> tuple[str, str]:
    """The tenant and id of the single-stream document that an event belongs to, as they are parked."""
    return event.tenant_id, str(event.stream_id)


type _Connect = Callable[[], Awaitable[SessionConnection]]


class _Connections:
    """Calling this waits for a turn, and begins a transaction on a connection."""

    def __init__(self, pool: AsyncConnectionPool[AsyncConnection[Any]], level: TrackLevel) -> None:
        self._pool = pool
        self._level = level
        self._turns = asyncio.Semaphore(_AT_ONCE)

    async def __call__(self) -> SessionConnection:
        return await self._enter(self._take_turn)

    async def use_spare[T](self, use: Callable[[_Connect], Coroutine[Any, Any, T]]) -> asyncio.Task[T] | None:
        """Do something in the background if there is a turn right now.

        Its user has a turn already. If it waited for another one, several could wait for each other forever.
        """
        if self._turns.locked():
            return None
        await self._turns.acquire()  # At once, because one is free.
        task = asyncio.create_task(use(lambda: self._enter(self._pool.connection)))
        task.add_done_callback(lambda _: self._turns.release())  # Also if it is cancelled before it begins.
        return task

    @asynccontextmanager
    async def _take_turn(self) -> AsyncGenerator[AsyncConnection[Any]]:
        async with self._turns, self._pool.connection() as connection:
            yield connection

    async def _enter(self, connect: Connect) -> SessionConnection:
        held = SessionConnection(connect, SessionSpan(self._level, DEFAULT_TENANT))
        await held.begin()
        return held


@dataclass(slots=True)
class _NextPage:
    """The events after those that are being applied, loaded in the meantime."""

    after: int = 0
    task: asyncio.Task[tuple[EventRange, list[Failure] | None]] | None = None

    async def take(self, after: int, up_to: int) -> tuple[EventRange, list[Failure] | None] | None:
        """The page, if it begins where it should. Whoever gets none has to load it, and sees what is wrong."""
        task, self.task = self.task, None
        if task is None:
            return None
        if self.after != after:
            await _cancel(task)
            return None
        try:
            page, failures = await task
        except Exception:
            logger.debug("Loading events after %s in advance has failed", after, exc_info=True)
            return None
        return (page, failures) if page.sequence_ceiling <= up_to else None

    async def drop(self) -> None:
        task, self.task = self.task, None
        if task is not None:
            await _cancel(task)


async def _cancel(task: asyncio.Task[Any]) -> None:
    task.cancel()
    await asyncio.wait([task])
    if not task.cancelled():
        task.exception()  # Nobody else asks for it.
