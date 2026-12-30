"""What an event store contains and how it is set up, for monitoring and other tools."""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from psycopg import sql
from psycopg.rows import dict_row
from pydantic import BaseModel

from pymarten.errors import StreamId
from pymarten.events.context import EventStoreContext
from pymarten.events.progress import last_issued
from pymarten.events.projections import AggregateSource, IdentityAccess, ProjectionLifecycle, Runnable, members_of
from pymarten.events.shards import shard_names
from pymarten.events.subscriptions import Subscription
from pymarten.events.tags import TagType
from pymarten.metadata import EVENT_METADATA
from pymarten.naming import aggregate_alias
from pymarten.schema.tenants import registered_tenants


@dataclass(frozen=True, slots=True)
class StreamLength:
    stream_id: StreamId
    tenant_id: str
    version: int


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateStreamStats:
    """The streams that were started for one type of aggregate."""

    alias: str | None
    """The stored name of the type, or `None` for streams that were started without one."""
    aggregate_type: type[BaseModel] | None
    """The type, if a projection for it is registered."""
    stream_count: int
    total_events: int
    max_version: int
    at_least: Mapping[int, int]
    """How many streams have at least that many events, for each number that was asked for, in order."""
    longest: Sequence[StreamLength]

    @property
    def average_version(self) -> float:
        return self.total_events / self.stream_count


@dataclass(frozen=True, slots=True, kw_only=True)
class ProjectionUsage:
    """A registered projection or subscription."""

    name: str
    version: int
    lifecycle: ProjectionLifecycle
    shard_name: str | None
    """The name of its progress, if it is async and not split into several shards."""
    publishes: Sequence[type[BaseModel]]
    """The types of the documents that it is known to write."""
    is_subscription: bool = False
    shard_names: Sequence[str] = ()
    """The names of the progress of all its shards, if it is async."""
    identity_access: IdentityAccess | None = None
    """How the events of one document can be found again, if the projection builds documents from groups of events."""

    @property
    def can_park(self) -> bool:
        """Whether a document that fails is set aside, so that the others can go on."""
        found = self.identity_access not in (None, IdentityAccess.SCAN_ONLY)
        return found and self.lifecycle is ProjectionLifecycle.ASYNC


@dataclass(frozen=True, slots=True, kw_only=True)
class EventStoreUsage:
    """How an event store is set up."""

    event_types: Mapping[str, type[BaseModel]]
    """The registered types, by the names that events are stored with."""
    projections: Sequence[ProjectionUsage]
    metadata: frozenset[str]
    """What is stored with each event, of ``correlation_id``, ``causation_id``, ``user_name`` and ``headers``."""
    max_event_sequence: int
    """The last number of the event sequence that was given out."""
    global_aggregates: Sequence[type[BaseModel]] = ()
    """The types whose streams all tenants share."""
    tag_types: Sequence[TagType] = ()
    """The types of tags that events can have, including those that were found in projections."""
    tenants: Sequence[str] = ()
    """The tenants that have partitions of their own."""


async def fetch_stream_stats(
    context: EventStoreContext, *, tenant: str | None, include_archived: bool, at_least: Collection[int], longest: int
) -> list[AggregateStreamStats]:
    if longest < 0 or any(threshold < 1 for threshold in at_least):
        raise ValueError("the lengths must be positive numbers")
    await context.prepare()
    thresholds = sorted(set(at_least))
    conditions = sql.SQL("{}{}").format(
        sql.SQL("true" if include_archived else "not is_archived"),
        sql.SQL("" if tenant is None else " and tenant_id = %(tenant)s"),
    )
    table, values = context.table("mt_streams"), {"tenant": tenant, "longest": longest}
    counts = [sql.SQL("count(*) filter (where version >= {})").format(sql.Literal(each)) for each in thresholds]
    grouped = sql.SQL(
        "select type, count(*) as streams, sum(version)::bigint as events, max(version) as longest,"
        " array[{}]::bigint[] as counts from {} where {} group by type order by type nulls first"
    ).format(sql.SQL(", ").join(counts), table, conditions)
    ranked = sql.SQL(
        "select type, id, tenant_id, version from (select type, id, tenant_id, version,"
        " row_number() over (partition by type order by version desc, id) as rank from {} where {}) s"
        " where rank <= %(longest)s order by rank"
    ).format(table, conditions)
    streams: dict[str | None, list[StreamLength]] = {}
    async with context.connect() as connection, connection.cursor(row_factory=dict_row) as cursor:
        if longest:
            await cursor.execute(ranked, values)
            for row in await cursor.fetchall():
                found = StreamLength(row["id"], row["tenant_id"], row["version"])
                streams.setdefault(row["type"], []).append(found)
        await cursor.execute(grouped, values)
        types = {aggregate_alias(each): each for each in context.projections.aggregate_types}
        return [
            AggregateStreamStats(
                alias=row["type"],
                aggregate_type=types.get(row["type"]),
                stream_count=row["streams"],
                total_events=row["events"],
                max_version=row["longest"],
                at_least=dict(zip(thresholds, row["counts"], strict=True)),
                longest=streams.get(row["type"], []),
            )
            for row in await cursor.fetchall()
        ]


async def describe(context: EventStoreContext) -> EventStoreUsage:
    await context.prepare()
    async with context.connect() as connection:
        last = await last_issued(context, connection)
        tenants = await registered_tenants(connection, context.options)
    registry, projections = context.registry, context.projections
    stored: list[tuple[ProjectionLifecycle, Runnable | Subscription]] = [
        *((ProjectionLifecycle.INLINE, each) for each in projections.inline),
        *((ProjectionLifecycle.ASYNC, each) for each in projections.asynchronous),
    ]
    return EventStoreUsage(
        global_aggregates=context.projections.global_aggregates,
        tag_types=tuple(context.tag_types),
        tenants=tuple(tenants),
        event_types={registry.alias_for(each): each for each in registry.types},
        projections=[_describe(lifecycle, each) for lifecycle, each in stored],
        metadata=frozenset(
            name for parameter, name in EVENT_METADATA.values() if parameter in context.schema.append_parameters
        ),
        max_event_sequence=last,
    )


def _describe(lifecycle: ProjectionLifecycle, projection: Runnable | Subscription) -> ProjectionUsage:
    publishes: list[type[Any]] = []
    if not isinstance(projection, Subscription):
        publishes = [model for member in members_of(projection) for model in member.teardown_documents()]
    names = shard_names(projection) if lifecycle is ProjectionLifecycle.ASYNC else []
    return ProjectionUsage(
        name=projection.name,
        version=projection.version,
        lifecycle=lifecycle,
        shard_name=names[0] if len(names) == 1 else None,
        shard_names=names,
        publishes=publishes,
        is_subscription=isinstance(projection, Subscription),
        identity_access=projection.identity_access if isinstance(projection, AggregateSource) else None,
    )
