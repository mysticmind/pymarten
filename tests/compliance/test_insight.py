"""What tools can learn about an event store.

Ports ``AggregateStreamStatsCompliance``, ``EventStoreExplorerCompliance`` and the parts of
``EventProjectionRegistrationCompliance`` on what projections publish.
"""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Iterable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AggregateStreamStats,
    AutoCreate,
    DocumentStore,
    EventProjection,
    EventRange,
    MultiStreamProjection,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamLength,
    StreamState,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
    projects,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases
from tests.loose import fields

STATS, EXPLORER, REGISTRATION = "AggregateStreamStats", "EventStoreExplorer", "EventProjectionRegistration"
CREATES = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
s = fields(StreamState)


class HarborCharted(BaseModel):
    pass


class PortVisited(BaseModel):
    place: str = ""


class Harbor(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_charted(self, _: HarborCharted) -> None:
        self.count += 1


class Ferry(BaseModel):
    """Not registered."""


class Tally(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_visited(self, _: PortVisited) -> None:
        self.count += 1


class SecondTally(Tally):
    pass


class Place(BaseModel):
    id: str
    visits: int = 0


class Places(MultiStreamProjection[Place]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(PortVisited, lambda event: event.place)

    @applies
    def on_visited(self, _: PortVisited, place: Place) -> None:
        place.visits += 1


class Visit(BaseModel):
    id: UUID


class Trail(EventProjection):
    @projects
    def on_visited(self, _: PortVisited) -> Visit:
        return Visit(id=uuid4())


class Feed(Subscription):
    async def process_events(self, page: EventRange, _: SubscriptionController, __: SubscriptionSession) -> None:
        pass


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    """With a database of its own, because these tests count everything."""
    store = DocumentStore(marten_databases.new(StoreOptions()), CREATES)
    store.projections.snapshot(Harbor, SnapshotLifecycle.INLINE)
    async with store:
        yield store


@asynccontextmanager
async def empty_store(databases: MartenDatabases, options: StoreOptions) -> AsyncGenerator[DocumentStore]:
    async with DocumentStore(databases.new(options), options) as store:
        yield store


async def start(
    store: DocumentStore, aggregate: type[BaseModel] | None, *lengths: int, tenant: str | None = None
) -> list[Any]:
    async with store.lightweight_session(tenant=tenant) as session:
        streams = [
            session.events.start_stream(None, *[HarborCharted()] * length, aggregate=aggregate) for length in lengths
        ]
        await session.save_changes()
    return streams


def by_alias(stats: Iterable[AggregateStreamStats]) -> dict[str | None, AggregateStreamStats]:
    return {each.alias: each for each in stats}


@ports(
    STATS,
    "registered_aggregate_types_lists_a_registered_snapshot",
    "registered_aggregate_types_agrees_with_the_projection_graph",
)
async def test_the_registered_aggregates(store: DocumentStore) -> None:
    assert store.projections.aggregate_types == [Harbor]


@ports(
    STATS,
    "an_empty_database_has_no_stats",
    "streams_are_counted_per_aggregate_type",
    "untagged_streams_are_reported_under_no_alias",
    "a_stream_length_is_its_version_after_appends",
    "length_buckets_count_the_streams_at_or_above_each_threshold",
    "no_thresholds_means_no_buckets",
    "the_longest_streams_come_back_longest_first_per_type",
    "asking_for_no_longest_streams_returns_none",
)
async def test_counts_streams_and_their_events(store: DocumentStore) -> None:
    assert await store.fetch_stream_stats() == []
    long, _, middle, _ = await start(store, Harbor, 6, 1, 3, 2)
    [ferry] = await start(store, Ferry, 2)
    await start(store, None, 4, 2)
    async with store.lightweight_session() as session:
        session.events.append(ferry, *[HarborCharted()] * 3)
        await session.save_changes()
    stats = await store.fetch_stream_stats(at_least=[3, 2, 100, 3, 1], longest=2)
    assert len(stats) == 3
    found = by_alias(stats)
    assert found["harbor"] == AggregateStreamStats(
        alias="harbor",
        aggregate_type=Harbor,
        stream_count=4,
        total_events=12,
        max_version=6,
        at_least={1: 4, 2: 3, 3: 2, 100: 0},
        longest=[StreamLength(long, "*DEFAULT*", 6), StreamLength(middle, "*DEFAULT*", 3)],
    )
    assert list(found["harbor"].at_least) == [1, 2, 3, 100]
    assert found["harbor"].average_version == 3
    assert found["ferry"].longest == [StreamLength(ferry, "*DEFAULT*", 5)]
    assert (found["ferry"].aggregate_type, found["ferry"].total_events) == (None, 5)
    assert (found[None].aggregate_type, found[None].stream_count, found[None].max_version) == (None, 2, 4)
    plain = by_alias(await store.fetch_stream_stats())["harbor"]
    assert (plain.at_least, plain.longest, plain.stream_count) == ({}, [], 4)


@ports(STATS, "archived_streams_are_left_out_unless_asked_for")
async def test_archived_streams_only_count_if_asked_for(store: DocumentStore) -> None:
    _, archived = await start(store, Harbor, 2, 7)
    async with store.lightweight_session() as session:
        session.events.archive_stream(archived)
        await session.save_changes()
    [live] = await store.fetch_stream_stats(longest=5)
    assert (live.stream_count, live.max_version, len(live.longest)) == (1, 2, 1)
    [both] = await store.fetch_stream_stats(longest=5, include_archived=True)
    assert (both.stream_count, both.max_version, both.longest[0].stream_id) == (2, 7, archived)


@ports(STATS, "a_tenant_counts_only_its_own_streams")
async def test_counts_the_streams_of_a_tenant(marten_databases: MartenDatabases) -> None:
    async with empty_store(marten_databases, StoreOptions(tenancy=TenancyStyle.CONJOINED)) as store:
        first, _ = await start(store, Ferry, 4, 2, tenant="a")
        [other] = await start(store, Ferry, 6, tenant="b")
        [own] = await store.fetch_stream_stats(tenant="a", longest=1)
        [every] = await store.fetch_stream_stats(longest=1)
    assert (own.stream_count, own.total_events, own.longest) == (2, 6, [StreamLength(first, "a", 4)])
    assert (every.stream_count, every.total_events, every.longest) == (3, 12, [StreamLength(other, "b", 6)])


@ports(STATS, "string_keyed_streams_report_their_keys")
async def test_counts_streams_with_keys(marten_databases: MartenDatabases) -> None:
    async with empty_store(marten_databases, StoreOptions(stream_identity=StreamIdentity.STRING)) as store:
        async with store.lightweight_session() as session:
            session.events.start_stream("ferry/long", *[HarborCharted()] * 5, aggregate=Ferry)
            session.events.start_stream("ferry/short", *[HarborCharted()] * 2, aggregate=Ferry)
            await session.save_changes()
        [stats] = await store.fetch_stream_stats(longest=5)
    assert [(each.stream_id, each.version) for each in stats.longest] == [("ferry/long", 5), ("ferry/short", 2)]


@pytest.mark.parametrize("wrong", [{"longest": -1}, {"at_least": [0]}, {"at_least": [5, -1]}])
async def test_lengths_must_be_positive(store: DocumentStore, wrong: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="positive"):
        await store.fetch_stream_stats(**wrong)


@ports(
    EXPLORER,
    "recent_streams_reports_the_streams_that_exist",
    "recent_streams_honours_the_count_and_orders_newest_first",
    "asking_for_more_streams_than_exist_is_not_an_error",
    "stream_metadata_for_a_known_stream",
    "stream_metadata_for_an_unknown_stream_is_null",
)
async def test_queries_find_recent_streams(store: DocumentStore) -> None:
    streams = []
    for length in (1, 2, 3):
        streams += await start(store, Harbor, length)
        await asyncio.sleep(0.01)
    async with store.query_session() as session:
        recent = session.events.query_stream_states().order_by(s.last_timestamp.desc())
        assert [each.id for each in await recent.limit(2).to_list()] == [streams[2], streams[1]]
        assert [each.id for each in await recent.limit(1000).to_list()] == streams[::-1]
        state = await session.events.fetch_stream_state(streams[2])
        assert state is not None
        assert (state.id, state.version, state.is_archived) == (streams[2], 3, False)
        assert state.created <= state.last_timestamp
        assert await session.events.fetch_stream_state(uuid4()) is None


@ports(
    EXPLORER,
    "usage_describes_the_registered_event_types",
    "usage_describes_the_registered_projections",
    "usage_fills_both_event_type_collections",
    "usage_describes_an_async_projection_with_its_shards",
    "usage_reports_the_lifecycle_each_projection_was_registered_with",
    "usage_reports_the_opt_in_metadata_flags_as_configured",
    "usage_reports_the_max_event_sequence_once_events_exist",
)
@ports(
    REGISTRATION,
    "conventional_create_projection_publishes_its_return_type",
    "usage_reports_the_document_a_single_stream_projection_publishes",
    "usage_reports_the_document_a_multi_stream_projection_publishes",
    "usage_reports_every_document_an_event_projection_publishes_in_a_stable_order",
    "usage_flattens_what_a_composite_publishes",
    "usage_reports_nothing_published_by_a_plain_subscription",
)
@ports("AsyncDaemon", "registered_shard_names_are_reachable_from_the_non_generic_store")
@pytest.mark.parametrize("metadata", [False, True])
async def test_describes_an_event_store(marten_databases: MartenDatabases, metadata: bool) -> None:
    store = DocumentStore(marten_databases.new(StoreOptions(), metadata=metadata), CREATES)
    store.events.register(HarborCharted)
    store.projections.snapshot(Harbor, SnapshotLifecycle.INLINE)
    store.projections.add(Places(), ProjectionLifecycle.ASYNC)
    store.projections.add(Trail(), ProjectionLifecycle.INLINE)
    composite = store.projections.composite("Tallies", version=2)
    composite.snapshot(Tally)
    composite.snapshot(SecondTally, stage=2)
    store.projections.subscribe(Feed())
    async with store:
        [stream] = await start(store, Harbor, 2)
        usage = await store.describe_event_store()
        async with store.query_session() as session:
            events = await session.events.fetch_stream(stream)
    assert usage.max_event_sequence == events[-1].sequence
    assert usage.event_types["harbor_charted"] is HarborCharted
    assert usage.event_types["port_visited"] is PortVisited
    expected = {"correlation_id", "causation_id", "user_name", "headers"} if metadata else set()
    assert usage.metadata == expected
    assert {
        each.name: (each.lifecycle.name, each.shard_name, each.publishes, each.is_subscription)
        for each in usage.projections
    } == {
        "Harbor": ("INLINE", None, [Harbor], False),
        "Trail": ("INLINE", None, [Visit], False),
        "Place": ("ASYNC", "Place:All", [Place], False),
        "Tallies": ("ASYNC", "Tallies:V2:All", [Tally, SecondTally], False),
        "Feed": ("ASYNC", "Feed:All", [], True),
    }
