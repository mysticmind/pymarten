"""Events with tags that are skipped, compacted or deleted, in each kind of schema, and decisions based on them."""

import asyncio
import itertools
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    DocumentStore,
    Event,
    NewEvent,
    StoreOptions,
    StreamIdentity,
    StreamState,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    fields,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

SKIPPED = "EventSourcingTests.Bug_6314_dcb_reads_leave_skipped_events_out"
DELETING = "EventSourcingTests.deleting_tagged_events"
TOMBSTONES = "EventSourcingTests.Bug_6035_tombstone_moves_the_dcb_tag_version"
REGRESSIONS = "EventSourcingTests.dcb_tag_storage_regressions"
CONDITIONS = "EventSourcingTests.dcb_append_condition_exploration"
BOUNDARIES = "EventSourcingTests.dcb_boundary_regressions"
VERSIONS = "position(':' in tag_table) = 0"
"""The rows of `mt_dcb_tag_version` for a tag, without those for the tag with a type of events."""


class LedgerId(RootModel[UUID], frozen=True):
    pass


class Auditor(RootModel[str], frozen=True):
    pass


class Booked(BaseModel):
    amount: int


class GuidLedger(BaseModel, frozen=True):
    id: UUID
    total: int = 0

    @classmethod
    def evolve(cls, state: GuidLedger | None, event: Event[Booked]) -> GuidLedger:
        return cls(id=event.stream_id, total=(state.total if state else 0) + event.data.amount)  # type: ignore[arg-type]


class StringLedger(BaseModel, frozen=True):
    id: str
    total: int = 0

    @classmethod
    def evolve(cls, state: StringLedger | None, event: Event[Booked]) -> StringLedger:
        return cls(id=event.stream_id, total=(state.total if state else 0) + event.data.amount)  # type: ignore[arg-type]


class Total(BaseModel, frozen=True):
    """What a decision is based on."""

    amount: int = 0
    count: int = 0

    @staticmethod
    def evolve(state: Total | None, event: Booked) -> Total:
        state = state or Total()
        return Total(amount=state.amount + event.amount, count=state.count + 1)


class Book(BaseModel):
    amount: int
    ledger: LedgerId
    limit: int = 1000


class LimitReachedError(Exception):
    pass


def book(command: Book, total: Total | None) -> Iterator[NewEvent[Booked]]:
    if command.amount + (total.amount if total else 0) > command.limit:
        raise LimitReachedError
    yield NewEvent(Booked(amount=command.amount), tags=[command.ledger])


class Ledgers:
    """A store, and one tenant of it if it has any."""

    def __init__(self, conninfo: str, store: DocumentStore) -> None:
        self._conninfo, self.store = conninfo, store
        self.tenants: tuple[str | None, ...] = (
            ("a", "b") if store.options.tenancy is TenancyStyle.CONJOINED else (None,)
        )
        self.is_string = store.options.stream_identity is StreamIdentity.STRING
        self.model: type[GuidLedger | StringLedger] = StringLedger if self.is_string else GuidLedger

    async def start(
        self, *amounts: int, tags: tuple[RootModel[UUID] | RootModel[str], ...], tenant: str | None
    ) -> StreamId:
        async with self.store.lightweight_session(tenant=tenant) as session:
            stream_id = str(uuid4()) if self.is_string else uuid4()
            events = [NewEvent(Booked(amount=amount), tags=tags) for amount in amounts]
            session.events.start_stream(stream_id, *events, aggregate=self.model)
            await session.save_changes()
        return stream_id

    async def amounts(self, tag: RootModel[UUID] | RootModel[str], tenant: str | None) -> list[int]:
        async with self.store.query_session(tenant=tenant) as session:
            events = await session.events.query_by_tags(TagQuery(tag))
        return [event.data.amount for event in events if isinstance(event.data, Booked)]

    async def rows(self, table: str, where: str = "true") -> int:
        async with await psycopg.AsyncConnection.connect(self._conninfo) as connection:
            name = sql.Identifier(self.store.options.schema, table)
            query = sql.SQL("select count(*) from {} where {}").format(name, sql.SQL(where))
            [count] = await (await connection.execute(query)).fetchone() or [0]
        return int(count)

    async def execute(self, statement: str) -> None:
        async with await psycopg.AsyncConnection.connect(self._conninfo, autocommit=True) as connection:
            await connection.execute(sql.SQL(statement).format(schema=sql.Identifier(self.store.options.schema)))


@pytest.fixture(
    params=itertools.product(TagStorage, TenancyStyle, (False, True), StreamIdentity),
    ids=lambda p: "-".join(
        (p[0].name.lower(), p[1].name.lower(), "partitioned" if p[2] else "flat", p[3].name.lower())
    ),
)
async def ledgers(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> AsyncIterator[Ledgers]:
    storage, tenancy, partitioned, identity = request.param
    options = StoreOptions(
        schema=f"ledgers_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tag_storage=storage,
        tenancy=tenancy,
        partition_archived_streams=partitioned,
        stream_identity=identity,
    )
    conninfo = marten_databases.empty()
    store = DocumentStore(conninfo, options)
    store.events.register_tag(LedgerId, "ledger")
    store.events.register_tag(Auditor, "auditor")
    async with store:
        yield Ledgers(conninfo, store)


@pytest.mark.baseline(
    f"{SKIPPED}.query_by_tags_leaves_skipped_events_out",
    f"{SKIPPED}.aggregate_by_tags_does_not_fold_skipped_events",
    f"{SKIPPED}.events_exist_does_not_count_a_skipped_event",
    f"{SKIPPED}.batched_reads_leave_skipped_events_out",
    f"{SKIPPED}.fetch_for_writing_by_tags_does_not_fold_skipped_events_and_can_still_save",
)
async def test_skipped_events_are_not_found(ledgers: Ledgers) -> None:
    store, tag, tenant = ledgers.store, LedgerId(uuid4()), ledgers.tenants[0]
    await ledgers.start(1, 10, 100, tags=(tag,), tenant=tenant)
    lonely = Auditor("only skipped")
    await ledgers.start(5, tags=(lonely,), tenant=tenant)
    async with store.query_session(tenant=tenant) as session:
        events = await session.events.query_all_raw_events().to_list()
    skipped = [event.sequence for event in events if event.data in (Booked(amount=10), Booked(amount=5))]
    await store.mark_events_as_skipped(skipped)

    query = TagQuery(tag)
    async with store.lightweight_session(tenant=tenant) as session:
        assert await ledgers.amounts(tag, tenant) == [1, 100]
        assert await session.events.aggregate_by_tags(Total, query) == Total(amount=101, count=2)
        assert not await session.events.events_exist(TagQuery(lonely))
        found, total, exists = await session.batch(
            session.events.query_by_tags(query),
            session.events.aggregate_by_tags(Total, query),
            session.events.events_exist(TagQuery(lonely)),
        )
        assert (len(found), total, exists) == (2, Total(amount=101, count=2), False)
    boundary = await store.decide_by_tags(Total, query, book, Book(amount=1000, ledger=tag, limit=1101), tenant=tenant)
    assert boundary.aggregate == Total(amount=101, count=2)
    assert await ledgers.amounts(tag, tenant) == [1, 100, 1000]


@pytest.mark.baseline(
    f"{DELETING}.compacting_a_tagged_stream_deletes_the_tag_rows_of_the_folded_events",
    f"{DELETING}.compacting_deletes_the_rows_of_every_registered_tag_table",
    f"{DELETING}.compacting_a_tagged_stream_under_conjoined_tenancy_leaves_other_tenants_alone",
    f"{DELETING}.compacting_a_tagged_stream_under_archived_stream_partitioning",
    f"{DELETING}.compacting_a_tagged_string_identified_stream",
    f"{DELETING}.compacting_in_hstore_mode_still_works",
    f"{REGRESSIONS}.compaction_and_the_tombstone_delete_the_same_tag_rows",
    f"{REGRESSIONS}.neither_deletes_tag_rows_under_hstore",
)
@pytest.mark.parametrize("how", ["compact", "tombstone"])
async def test_removed_events_take_their_tags_along(ledgers: Ledgers, how: str) -> None:
    store, tag, auditor = ledgers.store, LedgerId(uuid4()), Auditor("Ann")
    streams = [await ledgers.start(1, 2, 3, tags=(tag, auditor), tenant=tenant) for tenant in ledgers.tenants]
    neighbour = await ledgers.start(7, tags=(tag,), tenant=ledgers.tenants[0])
    async with store.lightweight_session(tenant=ledgers.tenants[0]) as session:
        if how == "compact":
            await session.events.compact_stream(ledgers.model, streams[0])
        else:
            session.events.tombstone_stream(streams[0])
        await session.save_changes()
        state = await session.events.aggregate_stream(ledgers.model, streams[0])
        assert (state.total if state else None) == (6 if how == "compact" else None)
        assert len(await session.events.fetch_stream(neighbour)) == 1
    others = [1, 2, 3] if len(streams) > 1 else []
    assert await ledgers.amounts(tag, ledgers.tenants[0]) == [7]
    assert await ledgers.amounts(auditor, ledgers.tenants[0]) == []
    if others:
        assert await ledgers.amounts(tag, ledgers.tenants[1]) == await ledgers.amounts(auditor, "b") == others
    if store.options.tag_storage is TagStorage.TABLES:
        # The event that replaces the others keeps the tags of the last one.
        left = len(others) + (how == "compact")
        assert await ledgers.rows("mt_event_tag_ledger") == 1 + left
        assert await ledgers.rows("mt_event_tag_auditor") == left


@pytest.mark.baseline(
    f"{TOMBSTONES}.a_boundary_that_read_a_tombstoned_stream_conflicts",
    f"{TOMBSTONES}.every_tag_type_on_the_stream_moves",
    f"{TOMBSTONES}.a_boundary_over_another_tag_value_is_not_disturbed",
    f"{TOMBSTONES}.under_conjoined_tenancy_only_the_tombstoned_tenant_moves",
    f"{TOMBSTONES}.tombstoning_an_untagged_stream_still_works",
    "EventSourcingTests.dcb_boundary_regressions.deleting_a_stream_in_one_tenant_leaves_the_other_tenant_alone",
)
@pytest.mark.parametrize("read", ["ledger", "auditor", "another", "another tenant"])
async def test_a_tombstone_conflicts_with_what_was_read(ledgers: Ledgers, read: str) -> None:
    store, tag, auditor, another = ledgers.store, LedgerId(uuid4()), Auditor("Ann"), LedgerId(uuid4())
    streams = [await ledgers.start(1, 2, tags=(tag, auditor), tenant=tenant) for tenant in ledgers.tenants]
    await ledgers.start(5, tags=(another,), tenant=ledgers.tenants[0])
    untagged = await ledgers.start(5, tags=(), tenant=ledgers.tenants[0])
    tenant = ledgers.tenants[-1] if read == "another tenant" else ledgers.tenants[0]
    queries = {"auditor": TagQuery(auditor), "another": TagQuery(another)}
    query = queries.get(read, TagQuery(tag))
    conflicts = read in ("ledger", "auditor") or (read == "another tenant" and len(ledgers.tenants) == 1)
    async with store.lightweight_session(tenant=tenant) as session:
        boundary = await session.events.fetch_for_writing_by_tags(Total, query)
        async with store.lightweight_session(tenant=ledgers.tenants[0]) as other:
            other.events.tombstone_stream(streams[0])
            other.events.tombstone_stream(untagged)
            await other.save_changes()
            assert await other.events.fetch_stream(untagged) == []
        boundary.append(NewEvent(Booked(amount=100), tags=[tag]))
        if conflicts:
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()
        else:
            await session.save_changes()
    assert (100 in await ledgers.amounts(tag, tenant)) != conflicts


@pytest.mark.baseline(f"{DELETING}.deleting_all_of_a_tenants_data_takes_its_tag_rows")
async def test_deleting_the_data_of_a_tenant(ledgers: Ledgers) -> None:
    if len(ledgers.tenants) == 1:
        pytest.skip("has no tenants")
    tag, auditor = LedgerId(uuid4()), Auditor("Ann")
    for tenant in ledgers.tenants:
        await ledgers.start(1, 2, tags=(tag, auditor), tenant=tenant)
    await ledgers.store.clean.delete_all_tenant_data("a")
    assert await ledgers.amounts(tag, "a") == []
    assert await ledgers.amounts(tag, "b") == [1, 2]
    if ledgers.store.options.tag_storage is TagStorage.TABLES:
        assert await ledgers.rows("mt_event_tag_ledger") == await ledgers.rows("mt_event_tag_auditor") == 2
    # The tenant can come back, and its decisions start from nothing.
    boundary = await ledgers.store.decide_by_tags(Total, TagQuery(tag), book, Book(amount=9, ledger=tag), tenant="a")
    assert boundary.aggregate is None
    assert await ledgers.amounts(tag, "a") == [9]


@pytest.mark.baseline(
    f"{DELETING}.every_tag_table_has_an_index_leading_with_seq_id",
    f"{DELETING}.an_existing_tag_table_gains_the_index_by_an_additive_migration",
    f"{DELETING}.an_index_built_out_of_band_is_left_alone_by_the_migration",
)
async def test_a_missing_index_is_only_added(ledgers: Ledgers) -> None:
    if ledgers.store.options.tag_storage is TagStorage.HSTORE:
        pytest.skip("has no tables for tags")
    storage = ledgers.store.storage
    await storage.apply_all_configured_changes_to_database()
    assert (await storage.create_migration()).update_sql == ""
    names = [f"idx_mt_event_tag_{suffix}_seq_id" for suffix in ("ledger", "auditor")]
    for name in names:
        await ledgers.execute(f"drop index {{schema}}.{name}")
    await ledgers.execute(f"create index {names[1]} on {{schema}}.mt_event_tag_auditor (seq_id)")
    change = (await storage.create_migration()).update_sql.lower()
    assert names[0] in change
    assert names[1] not in change
    assert "drop" not in change
    assert "alter table" not in change
    await storage.apply_all_configured_changes_to_database()
    assert (await storage.create_migration()).update_sql == ""


@pytest.mark.baseline(
    f"{REGRESSIONS}.an_event_matched_by_two_values_of_one_tag_type_is_read_once",
    f"{REGRESSIONS}.append_stores_three_tags_of_one_type_alongside_another_type",
    f"{REGRESSIONS}.the_same_tag_value_twice_on_one_event_stores_one_row",
    f"{REGRESSIONS}.multiple_events_in_one_append_each_keep_their_tags",
    f"{REGRESSIONS}.hstore_mode_refuses_two_tags_of_one_type_rather_than_dropping_one",
)
async def test_several_tags_of_one_type(ledgers: Ledgers) -> None:
    store, tenant = ledgers.store, ledgers.tenants[0]
    tags, auditor = [LedgerId(uuid4()) for _ in range(3)], Auditor("Ann")
    if store.options.tag_storage is TagStorage.HSTORE:
        with pytest.raises(Exception, match="LedgerId"):
            await ledgers.start(1, tags=(*tags, auditor), tenant=tenant)
        return
    await ledgers.start(1, tags=(*tags, tags[0], auditor), tenant=tenant)
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(
            None if not ledgers.is_string else "several",
            *(NewEvent(Booked(amount=10 + i), tags=[tag]) for i, tag in enumerate(tags)),
        )
        await session.save_changes()
        query = TagQuery(tags[0]) | TagQuery(tags[1]) | TagQuery(auditor)
        found = [event.data.amount for event in await session.events.query_by_tags(query)]
        assert found == [1, 10, 11]
        assert await session.events.aggregate_by_tags(Total, query) == Total(amount=22, count=3)
    assert [await ledgers.amounts(tag, tenant) for tag in tags] == [[1, 10], [1, 11], [1, 12]]
    assert await ledgers.rows("mt_event_tag_ledger") == 6


@pytest.mark.baseline(
    f"{CONDITIONS}.a_rejected_append_writes_nothing",
    f"{CONDITIONS}.disjoint_boundaries_in_parallel_never_conflict",
    f"{CONDITIONS}.a_raced_username_is_claimed_exactly_once",
    f"{CONDITIONS}.concurrently_allocated_invoice_numbers_are_gapless_and_unique",
    f"{CONDITIONS}.raced_course_subscriptions_respect_both_limits",
)
async def test_a_limit_holds_however_many_decide_at_once(ledgers: Ledgers) -> None:
    store, tenant, tag = ledgers.store, ledgers.tenants[0], LedgerId(uuid4())

    async def decide(ledger: LedgerId, *, retries: int) -> object:
        command = Book(amount=1, ledger=ledger, limit=4)
        try:
            return await store.decide_by_tags(Total, TagQuery(ledger), book, command, tenant=tenant, retries=retries)
        except LimitReachedError as error:
            return error

    # Whoever loses decides again, on what the others have saved, until the limit is reached.
    results = await asyncio.gather(*(decide(tag, retries=30) for _ in range(7)))
    assert [isinstance(result, LimitReachedError) for result in results].count(True) == 3
    assert await ledgers.amounts(tag, tenant) == [1, 1, 1, 1]
    # Decisions about different ledgers have nothing to repeat.
    others = [LedgerId(uuid4()) for _ in range(6)]
    await asyncio.gather(*(decide(other, retries=0) for other in others))
    assert [await ledgers.amounts(other, tenant) for other in others] == [[1]] * 6


@pytest.mark.baseline(
    f"{BOUNDARIES}.a_tombstone_does_not_create_a_row",
    f"{BOUNDARIES}.a_tenant_only_loses_its_own_row",
    f"{BOUNDARIES}.erased_with_or_without_archived_partitioning",
    f"{BOUNDARIES}.a_tag_only_compacted_events_carried_keeps_its_row",
)
async def test_versions_of_tags_go_with_the_last_event(ledgers: Ledgers) -> None:
    """They hold personal data if tags do."""
    store, tenant = ledgers.store, ledgers.tenants[0]
    own, shared, compacted = LedgerId(uuid4()), LedgerId(uuid4()), LedgerId(uuid4())
    doomed, *_ = [await ledgers.start(1, tags=(own, Auditor("Ann")), tenant=each) for each in ledgers.tenants]
    other = await ledgers.start(1, tags=(shared,), tenant=tenant)
    await ledgers.start(2, tags=(shared,), tenant=tenant)
    folded = await ledgers.start(1, tags=(compacted,), tenant=tenant)

    async def versions(tag: LedgerId) -> int:
        return await ledgers.rows("mt_dcb_tag_version", f"{VERSIONS} and tag_value = '{tag.root}'")

    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(folded, Booked(amount=3))
        await session.save_changes()
        await session.events.compact_stream(ledgers.model, folded)
        await session.save_changes()
        for stream in (doomed, other, folded):
            session.events.tombstone_stream(stream)
        await session.save_changes()
    assert await versions(own) == len(ledgers.tenants) - 1
    assert await versions(shared) == 1
    # Compacting removed the tag from its event already, so that nothing led to this row any more, as in .NET.
    assert await versions(compacted) == 1
    last = await ledgers.start(1, tags=(own,), tenant=tenant)
    await ledgers.execute("delete from {schema}.mt_dcb_tag_version")
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.tombstone_stream(last)
        await session.save_changes()
    assert await ledgers.rows("mt_dcb_tag_version") == 0


@pytest.mark.baseline(f"{REGRESSIONS}.assign_tag_where_tags_only_the_session_tenants_events")
async def test_tagging_events_later(ledgers: Ledgers) -> None:
    store, tag, e = ledgers.store, LedgerId(uuid4()), fields(Event)
    for amount, tenant in enumerate(ledgers.tenants, start=1):
        await ledgers.start(amount, amount * 10, tags=(), tenant=tenant)
    async with store.lightweight_session(tenant=ledgers.tenants[0]) as session:
        session.events.assign_tag_where(tag, (e.type_name == "booked") | (e.type_name == "nothing"))
        await session.save_changes()
    assert await ledgers.amounts(tag, ledgers.tenants[0]) == [1, 10]
    if len(ledgers.tenants) > 1:
        assert await ledgers.amounts(tag, ledgers.tenants[1]) == []


@pytest.mark.baseline(f"{REGRESSIONS}.the_streaming_import_writes_the_tags_across_several_blocks")
@pytest.mark.parametrize("keep", [False, True])
async def test_imported_events_keep_their_tags(ledgers: Ledgers, *, keep: bool) -> None:
    tags, tenant = [LedgerId(uuid4()) for _ in range(5)], ledgers.tenants[-1]
    stream: StreamId = "imported" if ledgers.is_string else uuid4()
    now = datetime.now(UTC)
    events = [
        Event(
            data=Booked(amount=i),
            id=uuid4(),
            sequence=i,
            version=i,
            timestamp=now,
            stream_id=stream,
            tenant_id=tenant or DEFAULT_TENANT,
            type_name="booked",
            tags=(tag,),
        )
        for i, tag in enumerate(tags, start=1)
    ]
    state = StreamState(
        id=stream,
        version=5,
        aggregate_type=None,
        last_timestamp=now,
        created=now,
        is_archived=False,
        tenant_id=tenant or DEFAULT_TENANT,
    )
    assert await ledgers.store.import_events([state], events, tenant=tenant, keep_sequences=keep) == 5
    assert [await ledgers.amounts(tag, tenant) for tag in tags] == [[1], [2], [3], [4], [5]]
    assert await ledgers.rows("mt_dcb_tag_version", VERSIONS) == 5
