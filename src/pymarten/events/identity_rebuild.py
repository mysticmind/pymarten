"""Rebuilds a projection one document at a time, in transactions of a few documents each.

What is left to do is stored in the tables of .NET, so that a rebuild that was interrupted can go on, on either side.
"""

from collections.abc import Iterator, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, override
from uuid import UUID

from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row

from pymarten.documents.mapping import plain
from pymarten.errors import RebuildReplacedError
from pymarten.events.base import shard_name
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event
from pymarten.events.projections import AggregateSource, IdentityAccess
from pymarten.events.starting import StartKind
from pymarten.events.tag_storage import TagStore, text_in_sql
from pymarten.events.tags import TagQuery
from pymarten.options import DEFAULT_TENANT, StreamIdentity, TagStorage

_SEED = """
insert into {queue} (shard_name, tenant_id, ordinal, stream_id)
select %(name)s, x.tenant_id, row_number() over (partition by x.tenant_id order by x.latest desc, x.identity),
    x.identity
from ({identities}) x
"""
_STREAMS = """
select e.tenant_id, e.stream_id::text as identity, max(e.seq_id) as latest from {events} e
where {chosen} group by e.tenant_id, e.stream_id
"""
_TAGS = """
select t.tenant_id, t.identity, max(t.seq_id) as latest from ({found}) t
where t.identity is not null group by t.tenant_id, t.identity
"""
_CHOSEN = """e.seq_id <= %(ceiling)s and e.type = any(%(types)s) and (%(archived)s or not e.is_archived)
    and not e.is_skipped and (%(tenant)s::text is null or e.tenant_id = %(tenant)s){filter}"""
_START = """
insert into {plan} (shard_name, tenant_id, ceiling, total, status, started_at)
select %(name)s, tenant_id, %(ceiling)s, total, 'rebuilding',
    greatest(transaction_timestamp(), %(previous)s::timestamptz + interval '1 microsecond')
from (
    select tenant_id, max(ordinal) as total from {queue} where shard_name = %(name)s group by tenant_id
    union all
    select %(placeholder)s, 0 where not exists (select from {queue} where shard_name = %(name)s)
) found
"""
_LOAD = """
select e.*, e.data::text as json, {stream_type} as stream_type from {events} e
where e.stream_id = any(%(streams)s) and e.tenant_id = %(owner)s and {chosen} order by e.seq_id
"""


class RebuildState(Enum):
    """Where a rebuild by identity is."""

    SEEDING = "seeding"
    """.NET is listing the documents, or was interrupted in that. PyMarten does it in one transaction."""
    REBUILDING = "rebuilding"
    COMPLETED = "completed"
    ABANDONED = "abandoned"


@dataclass(frozen=True, slots=True, kw_only=True)
class RebuildPlan:
    """How far a rebuild by identity is, for the documents of one tenant."""

    tenant_id: str
    state: RebuildState
    ceiling: int
    """The last event that it applies. The daemon goes on after that."""
    total: int
    completed: int
    failed: int
    """How many documents were parked."""
    started_at: datetime
    last_page_at: datetime | None


@dataclass(frozen=True, slots=True)
class RebuildPage:
    """Documents to build together."""

    plan: RebuildPlan
    ordinals: Sequence[int]
    identities: Sequence[str]


class AllBut(AbstractSet[tuple[str, str]]):
    """Every document except some. An event with several tags can belong to others, whose turn is another time."""

    def __init__(self, tenant: str, identities: Sequence[str]) -> None:
        self._chosen = {(tenant, identity) for identity in identities}

    @override
    def __contains__(self, document: object) -> bool:
        return document not in self._chosen

    @override
    def __iter__(self) -> Iterator[tuple[str, str]]:
        raise TypeError("there is no end to them")

    @override
    def __len__(self) -> int:
        return 1  # It is not empty.


def why_by_sequence(source: object) -> str | None:
    """Why a projection can only be rebuilt in the order of its events, or `None` if it need not be."""
    if not isinstance(source, AggregateSource):
        return "it does not build each document from events of its own"
    if source.shard_count != 1:
        return "it has a shard_count"
    if source.start_from.kind is not StartKind.BEGINNING:
        return "it does not start from the first event"
    if source.grouping is not None:
        if source.grouping.shares_documents:
            return "its documents have events of all tenants"
        if source.grouping.slice_index is not None:
            return "it has a slice index"
        if source.grouping.tag_types and source.grouping.groups_by_stream:
            return "it groups by streams and by tags"
    if source.identity_access not in (IdentityAccess.SINGLE_STREAM, IdentityAccess.STREAM, IdentityAccess.TAG):
        return "its rules cannot be followed backwards"
    return None


class RebuildQueue:
    """The documents that a rebuild still has to build. All methods work within the caller's transaction."""

    def __init__(self, context: EventStoreContext, source: AggregateSource[Any], tenant: str | None) -> None:
        self._context = context
        self._source = source
        self._tenant = tenant
        self.name = shard_name(source, tenant)
        only, stream_type = context.only_streams_of(source.stream_type)
        self._names = {
            "plan": context.table("mt_rebuild_plan"),
            "queue": context.table("mt_rebuild_queue"),
            "events": context.table("mt_events"),
            "stream_type": context.type_of_stream,
            "chosen": sql.SQL(_CHOSEN).format(filter=only),
        }
        self._values: dict[str, object] = {
            "name": self.name,
            "tenant": tenant,
            "types": context.registry.aliases_of(tuple(source.event_types)),
            "archived": source.include_archived_events,
            **stream_type,
        }

    async def _run(self, connection: AsyncConnection[Any], query: str, **values: object) -> int:
        return (await connection.execute(sql.SQL(query).format(**self._names), self._values | values)).rowcount

    async def plans(self, connection: AsyncConnection[Any], *, lock: bool = False) -> list[RebuildPlan]:
        query = sql.SQL("select * from {plan} where shard_name = %(name)s order by tenant_id{lock}").format(
            **self._names, lock=sql.SQL(" for update" if lock else "")
        )
        async with connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, self._values)
            return [
                RebuildPlan(
                    state=RebuildState(row.pop("status")), **{k: v for k, v in row.items() if k != "shard_name"}
                )
                for row in await cursor.fetchall()
            ]

    async def fill(self, connection: AsyncConnection[Any], ceiling: int) -> None:
        """List all documents that have events, those with the newest ones first. This replaces what was there."""
        previous = max((plan.started_at for plan in await self.plans(connection, lock=True)), default=None)
        await self._run(connection, "delete from {queue} where shard_name = %(name)s")
        await self._run(connection, "delete from {plan} where shard_name = %(name)s")
        found = self._tagged() if self._by_tag else sql.SQL("")
        identities = sql.SQL(_TAGS if self._by_tag else _STREAMS).format(**self._names, found=found)
        query = sql.SQL(_SEED).format(**self._names, identities=identities)
        await connection.execute(query, self._values | {"ceiling": ceiling})
        placeholder = self._tenant or DEFAULT_TENANT
        await self._run(connection, _START, ceiling=ceiling, previous=previous, placeholder=placeholder)

    @property
    def _by_tag(self) -> bool:
        return self._source.identity_access is IdentityAccess.TAG

    def _tagged(self) -> sql.Composed:
        """The events with the text of each of their tags."""
        context = self._context
        parts: list[sql.Composable] = []
        for python_type in self._source.grouping.tag_types if self._source.grouping is not None else ():
            tag_type = context.tag_types.find(python_type)
            text: sql.Composable = text_in_sql("t.value", tag_type)
            source = sql.SQL("{events} e").format(**self._names)
            if context.options.tag_storage is TagStorage.HSTORE:
                text = sql.SQL("e.tags -> {}").format(sql.Literal(tag_type.suffix))
            else:
                source += sql.SQL(" join {} t on t.seq_id = e.seq_id{}").format(
                    context.table(tag_type.table),
                    sql.SQL(" and t.tenant_id = e.tenant_id" if context.conjoined else ""),
                )
            select = sql.SQL("select e.tenant_id, e.seq_id, {} as identity from {} where {}")
            parts.append(select.format(text, source, self._names["chosen"]))
        return sql.SQL(" union all ").join(parts)

    async def next_page(self, connection: AsyncConnection[Any], since: datetime, size: int) -> RebuildPage | None:
        """The documents that come next, all of one tenant, or `None` at the end. Whoever else is at it has to wait."""
        plans = await self.plans(connection, lock=True)
        if not plans or any(plan.state is not RebuildState.REBUILDING or plan.started_at != since for plan in plans):
            raise RebuildReplacedError(self.name)
        for plan in plans:
            cursor = await connection.execute(
                sql.SQL(
                    "select ordinal, stream_id from {queue} where shard_name = %(name)s and tenant_id = %(owner)s"
                    " order by ordinal limit %(size)s"
                ).format(**self._names),
                self._values | {"owner": plan.tenant_id, "size": size},
            )
            if rows := await cursor.fetchall():
                return RebuildPage(plan, [ordinal for ordinal, _ in rows], [identity for _, identity in rows])
        return None

    async def load(self, connection: AsyncConnection[Any], page: RebuildPage) -> list[Event[Any]]:
        """The events of these documents, in order."""
        context, plan = self._context, page.plan
        async with connection.cursor(row_factory=dict_row) as cursor:
            if not self._by_tag:
                guids = context.options.stream_identity is StreamIdentity.GUID
                streams = [UUID(each) for each in page.identities] if guids else list(page.identities)
                values = {"streams": streams, "owner": plan.tenant_id, "ceiling": plan.ceiling}
                await cursor.execute(sql.SQL(_LOAD).format(**self._names), self._values | values)
                return [await context.read_event(row) for row in await cursor.fetchall()]
            tags = TagStore(context, plan.tenant_id)
            types = [context.tag_types.find(each) for each in self._tag_types]
            query = TagQuery(*(kind.wrap(identity) for kind in types for identity in page.identities))
            rows = await tags.fetch(
                cursor,
                query,
                context.registry.aliases_of(tuple(self._source.event_types)),
                up_to=plan.ceiling,
                archived=self._source.include_archived_events,
                stream_type=self._source.stream_type,
            )
            return await tags.read_tags(cursor, [await context.read_event(row) for row in rows])

    @property
    def _tag_types(self) -> tuple[Any, ...]:
        return self._source.grouping.tag_types if self._source.grouping is not None else ()

    def others(self, page: RebuildPage) -> AbstractSet[tuple[str, str]]:
        """The documents that the events of a page must not change."""
        if not self._by_tag:
            return frozenset()
        kinds = [self._context.tag_types.find(each) for each in self._tag_types]
        chosen = {str(plain(kind.wrap(identity))) for kind in kinds for identity in page.identities}
        return AllBut(page.plan.tenant_id, sorted(chosen))

    async def complete(self, connection: AsyncConnection[Any], page: RebuildPage, failed: int) -> None:
        """Take documents off the list, together with saving them. Fails if they are not on it."""
        values = {"owner": page.plan.tenant_id, "ordinals": page.ordinals, "failed": failed}
        removed = await self._run(
            connection,
            "delete from {queue} where shard_name = %(name)s and tenant_id = %(owner)s and ordinal = any(%(ordinals)s)",
            **values,
        )
        if removed != len(page.ordinals):
            raise RebuildReplacedError(self.name)
        await self._run(
            connection,
            "update {plan} set completed = completed + %(completed)s, failed = failed + %(failed)s,"
            " last_page_at = transaction_timestamp() where shard_name = %(name)s and tenant_id = %(owner)s",
            **values,
            completed=len(page.ordinals) - failed,
        )

    async def note_failure(
        self, connection: AsyncConnection[Any], page: RebuildPage, identity: str, error: Exception
    ) -> None:
        """Tell others why it does not go on. This is no reason not to try again."""
        await self._run(
            connection,
            "update {queue} set attempts = attempts + 1, last_error = %(error)s where shard_name = %(name)s"
            " and tenant_id = %(owner)s and stream_id = %(identity)s",
            owner=page.plan.tenant_id,
            identity=identity,
            error=f"{type(error).__name__}: {error}".replace("\0", ""),
        )

    async def finish(self, connection: AsyncConnection[Any]) -> None:
        await self._run(connection, "update {plan} set status = 'completed' where shard_name = %(name)s")

    async def abandon(self, connection: AsyncConnection[Any]) -> None:
        """Nobody can go on with it then, and the projection waits for another rebuild."""
        await self._run(
            connection,
            "update {plan} set status = 'abandoned' where shard_name = %(name)s and status <> 'completed'",
        )
        await self._run(connection, "delete from {queue} where shard_name = %(name)s")
