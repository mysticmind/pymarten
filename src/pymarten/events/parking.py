"""Parking: setting aside a document whose projection fails, so that the others can go on.

A parked document stays as it was before the events that failed, and later events wait for it. As in .NET, it is then
either replayed, once the projection is fixed, or its failing events are discarded.
"""

from collections.abc import Callable, Sequence, Set
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row

from pymarten.documents.storage import DocumentId
from pymarten.errors import ConfigurationError, SerializationError
from pymarten.events.base import Versioned, parse_shard_name
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event
from pymarten.events.shards import SliceRange, name_of_shard, range_of, ranges_of
from pymarten.events.slice_index import SliceIndex, slice_index_name

_TABLE = "mt_parked_identities"
_OWN = sql.SQL("projection_name = %(name)s and projection_version = %(version)s")
_ONE = sql.SQL("{} and tenant_id = %(tenant)s and identity = %(identity)s").format(_OWN)


class ParkedAction(Enum):
    """What should happen to a parked document."""

    REPLAY = "Replay"
    """Build it again from all of its events."""
    DISCARD = "Discard"
    """The same, but without the events that still fail. Each of them gets a `DeadLetterEvent`."""


class ParkedOutcome(Enum):
    REPLAYED = "Replayed"
    DISCARDED = "Discarded"
    FAILED_AGAIN = "FailedAgain"
    """It is still parked."""
    NOT_PARKED = "NotParked"
    REQUESTED = "Requested"
    """Another process runs the projection. It was asked to do this, which takes a few seconds."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ParkedIdentity:
    """A document that is set aside."""

    projection_name: str
    projection_version: int
    tenant_id: str
    identity: DocumentId
    first_failing_sequence: int
    resume_after: int
    """The document has all of its events up to this sequence number."""
    failure_category: str
    exception_type: str | None
    exception_message: str | None
    event_type: str | None
    event_id: UUID | None
    parked_at: datetime
    replay_attempts: int
    last_attempt_at: datetime | None
    last_attempt_error: str | None
    requested_action: ParkedAction | None
    """What a daemon was asked to do, and has not done yet."""
    natural_key: str | None = None
    """The natural key of the stream it is built from, as text, if there is one."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ParkedResult:
    """What became of a parked document."""

    identity: DocumentId
    tenant_id: str
    outcome: ParkedOutcome
    error: Exception | None = None
    """Why it failed again."""


@dataclass(frozen=True, slots=True)
class Failure:
    """An event that could not be read, or not be applied. If it could not be read, its data is `None`."""

    event: Event[Any]
    error: Exception
    document_id: DocumentId | None = None
    """Whose document failed, unless it is that of the stream."""

    @property
    def identity(self) -> DocumentId:
        return self.event.stream_id if self.document_id is None else self.document_id

    @property
    def category(self) -> str:
        unreadable = self.event.data is None and isinstance(self.error, SerializationError)
        return "EventSerialization" if unreadable else "ApplyEvent"


@dataclass(slots=True)
class Isolation:
    """How the daemon keeps the documents of a projection apart, so that one can fail without the others."""

    parked: Set[tuple[str, str]] = frozenset()
    """The tenants and ids of documents whose events must wait."""
    failures: list[Failure] | None = None
    """Collects the failures of documents that are to be parked. Without it, they are raised."""
    index: SliceIndex | None = None
    """Where to note which documents each event went to."""
    documents: set[tuple[str, str]] = field(default_factory=set)
    """All that had events."""
    held_events: int = 0
    """How many events were not applied because their documents are parked."""
    sole_reader: bool = False
    """Whether the events were read for this projection alone, which can then keep and change them."""
    grouping: Callable[[], AbstractContextManager[object]] = nullcontext
    """What to do while events are grouped, for telemetry."""


class ParkingLot:
    """The table of parked documents. All methods work within the caller's transaction."""

    def __init__(self, context: EventStoreContext) -> None:
        self._context = context

    async def fetch(
        self, connection: AsyncConnection[Any], projection: Versioned | None = None, tenant: str | None = None
    ) -> list[ParkedIdentity]:
        """The parked documents, starting with the oldest."""
        if not await self.exists(connection):
            return []
        query = sql.SQL(
            "select * from {} where (%(name)s::text is null or projection_name = %(name)s"
            " and projection_version = %(version)s)"
            " and (%(tenant)s::text is null or tenant_id = %(tenant)s) order by parked_at, first_failing_seq, identity"
        ).format(self._table)
        async with connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, {**_key(projection), "tenant": tenant})
            return [
                ParkedIdentity(
                    projection_name=row["projection_name"],
                    projection_version=row["projection_version"],
                    tenant_id=row["tenant_id"],
                    identity=_KINDS[row["identity_type"]](row["identity"]),
                    first_failing_sequence=row["first_failing_seq"],
                    resume_after=row["resume_after"],
                    failure_category=row["failure_category"],
                    exception_type=row["exception_type"],
                    exception_message=row["exception_message"],
                    event_type=row["event_type"],
                    event_id=row["event_id"],
                    parked_at=row["parked_at"],
                    replay_attempts=row["replay_attempts"],
                    last_attempt_at=row["last_attempt_at"],
                    last_attempt_error=row["last_attempt_error"],
                    requested_action=ParkedAction(row["requested_action"]) if row["requested_action"] else None,
                )
                for row in await cursor.fetchall()
            ]

    async def held(
        self,
        connection: AsyncConnection[Any],
        projection: Versioned,
        tenant: str | None = None,
        slices: SliceRange | None = None,
    ) -> set[tuple[str, str]]:
        """The tenants and ids of the documents of a projection that are parked, or only those of a tenant or shard."""
        if not await self.exists(connection):
            return set()
        query = sql.SQL(
            "select tenant_id, identity from {} where {} and (%(key)s::text is null or shard_key = %(key)s)"
        ).format(self._table, _own(tenant))
        async with connection.cursor(row_factory=dict_row) as cursor:
            key = slices.key if slices is not None else None
            await cursor.execute(query, {**_key(projection), "tenant": tenant, "key": key})
            return {(row["tenant_id"], row["identity"]) for row in await cursor.fetchall()}

    async def find(
        self, connection: AsyncConnection[Any], projection: Versioned, tenant: str, identity: DocumentId
    ) -> ParkedIdentity | None:
        parked = await self.fetch(connection, projection, tenant)
        return next((each for each in parked if each.identity == identity), None)

    async def park(
        self, connection: AsyncConnection[Any], projection: Versioned, resume_after: int, failures: Sequence[Failure]
    ) -> None:
        if not await self.exists(connection):
            raise ConfigurationError(f"the event store has no table {_TABLE}; update it with a current version of .NET")
        query = sql.SQL("""
            insert into {} (projection_name, projection_version, shard_key, tenant_id, identity, identity_type,
                first_failing_seq, resume_after, failure_category, exception_type, exception_message, event_type,
                event_id, failing_stream)
            values (%(name)s, %(version)s, %(key)s, %(tenant)s, %(identity)s, %(kind)s, %(sequence)s, %(resume_after)s,
                %(category)s, %(error_type)s, %(message)s, %(event_type)s, %(event_id)s, %(stream)s)
            """).format(self._table)
        async with connection.cursor() as cursor:
            values = [
                {
                    **_key(projection),
                    "tenant": failure.event.tenant_id,
                    "key": slices.key if (slices := range_of(projection, failure.identity)) is not None else "All",
                    "identity": str(failure.identity),
                    "kind": _kind(failure.identity),
                    "stream": str(failure.event.stream_id),
                    "sequence": failure.event.sequence,
                    "resume_after": resume_after,
                    "category": failure.category,
                    "error_type": f"{type(failure.error).__module__}.{type(failure.error).__qualname__}",
                    "message": _storable(failure.error),
                    "event_type": failure.event.type_name,
                    "event_id": failure.event.id,
                }
                for failure in failures
            ]
            await cursor.executemany(query, values)
        changed = {
            (self._context.partition_of(failure.event.tenant_id), range_of(projection, failure.identity))
            for failure in failures
        }
        for tenant, slices in changed:
            await self._count(connection, projection, tenant, slices)

    async def unpark(
        self, connection: AsyncConnection[Any], projection: Versioned, tenant: str, identity: DocumentId
    ) -> None:
        query = sql.SQL("delete from {} where {}").format(self._table, _ONE)
        await connection.execute(query, {**_key(projection), "tenant": tenant, "identity": str(identity)})
        await self._count(connection, projection, self._context.partition_of(tenant), range_of(projection, identity))

    async def clear(
        self, connection: AsyncConnection[Any], projection: Versioned, tenant: str | None = None, *, after: int = 0
    ) -> None:
        """Forget what is parked because of an event after a sequence number."""
        if await self.exists(connection):
            query = sql.SQL("delete from {} where {} and first_failing_seq > %(after)s").format(
                self._table, _own(tenant)
            )
            await connection.execute(query, {**_key(projection), "tenant": tenant, "after": after})
            await self._count(connection, projection, tenant)

    async def note_attempt(
        self,
        connection: AsyncConnection[Any],
        projection: Versioned,
        tenant: str,
        identity: DocumentId,
        error: Exception,
    ) -> None:
        """Record that a replay failed. This also answers a request for it."""
        query = sql.SQL(
            "update {} set replay_attempts = replay_attempts + 1, last_attempt_at = transaction_timestamp(),"
            " last_attempt_error = %(error)s, requested_action = null, requested_at = null where {}"
        ).format(self._table, _ONE)
        values = {**_key(projection), "tenant": tenant, "identity": str(identity), "error": _storable(error)}
        await connection.execute(query, values)

    async def request(
        self,
        connection: AsyncConnection[Any],
        projection: Versioned,
        tenant: str,
        identity: DocumentId,
        action: ParkedAction,
    ) -> bool:
        """Ask whoever runs the projection to replay or discard. Returns whether there is such a parked document."""
        query = sql.SQL(
            "update {} set requested_action = %(action)s, requested_at = transaction_timestamp() where {}"
        ).format(self._table, _ONE)
        values = {**_key(projection), "tenant": tenant, "identity": str(identity), "action": action.value}
        return (await connection.execute(query, values)).rowcount > 0

    async def exists(self, connection: AsyncConnection[Any]) -> bool:
        return await self._context.has_table(connection, _TABLE)

    async def _count(
        self,
        connection: AsyncConnection[Any],
        projection: Versioned,
        tenant: str | None,
        slices: SliceRange | None = None,
    ) -> None:
        """Keep the number that .NET shows with the progress."""
        query = sql.SQL(
            "update {} set parked_count = (select count(*) from {} where {} and shard_key = %(key)s)"
            " where name = %(shard)s"
        ).format(self._context.table("mt_event_progression"), self._table, _own(tenant))
        parts = [each for each in ranges_of(projection) if slices is None or each == slices]
        for part in parts:
            key, name = "All" if part is None else part.key, name_of_shard(projection, tenant, part)
            await connection.execute(query, {**_key(projection), "tenant": tenant, "key": key, "shard": name})

    @property
    def _table(self) -> sql.Identifier:
        return self._context.table(_TABLE)


_KINDS: dict[str, Callable[[str], DocumentId]] = {"guid": UUID, "string": str, "int": int, "long": int}


def _kind(identity: DocumentId) -> str:
    match identity:
        case UUID():
            return "guid"
        case int():
            return "int" if -(2**31) <= identity < 2**31 else "long"
        case _:
            return "string"


def _own(tenant: str | None) -> sql.SQL:
    return _OWN if tenant is None else sql.SQL(_OWN.as_string() + " and tenant_id = %(tenant)s")


def _key(projection: Versioned | None) -> dict[str, object]:
    return {"name": projection and projection.name, "version": projection and projection.version}


def _storable(error: Exception) -> str:
    """The message of an error. PostgreSQL has no text with null characters."""
    return str(error).replace("\0", "")


async def delete_progress(context: EventStoreContext, name: str) -> bool:
    """Forget how far a projection has come, and what it has noted about its documents. Floors stay."""
    await context.prepare()
    shard = parse_shard_name(name)
    async with context.connect() as connection:
        query = sql.SQL("delete from {} where name = %s").format(context.table("mt_event_progression"))
        existed = (await connection.execute(query, (name,))).rowcount > 0
        if shard.shard_key is None:
            return existed
        values = {
            "name": shard.name,
            "version": shard.version,
            "key": shard.shard_key,
            "tenant": shard.tenant_id,
        }
        query = sql.SQL(
            "delete from {} where projection_name = %(name)s and projection_version = %(version)s"
            " and shard_key = %(key)s and (%(tenant)s::text is null or tenant_id = %(tenant)s)"
        ).format(context.table(_TABLE))
        await connection.execute(query, values)
        index = context.table(slice_index_name(shard))
        found = await connection.execute("select to_regclass(%s) is not null", (index.as_string(connection),))
        if await found.fetchone() == (True,):
            query = sql.SQL("delete from {} where %(tenant)s::text is null or tenant_id = %(tenant)s").format(index)
            await connection.execute(query, values)
    return existed
