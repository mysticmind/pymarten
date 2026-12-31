"""Documents that are built from the events with a tag, and lists of tags.

Ports ``SingleTagProjectionCompliance``, ``DcbIdentityFromTagCompliance``, ``TagValueListingCompliance`` and the rest of
``DcbDateOnlyTagCompliance``.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import date, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncConnection
from pydantic import BaseModel, RootModel

from pymarten import (
    ConfigurationError,
    DocumentStore,
    EventTag,
    MultiStreamProjection,
    ProjectionLifecycle,
    SnapshotLifecycle,
    TagStorage,
    TenancyStyle,
    applies,
)
from pymarten.events.tag_storage import TagPage, TagUsage
from tests.compliance.tagging import TagStores, append, ports, tagged

SINGLE, IDENTITY, LISTING, LIFE, DAYS = (
    "SingleTagProjection",
    "DcbIdentityFromTag",
    "TagValueListing",
    "DcbTagLifecycle",
    "DcbDateOnlyTag",
)
INLINE, ASYNC = SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC


class CabinNumber(RootModel[int]):
    pass


class CabinBooked(BaseModel):
    nights: int


class CabinCleaned(BaseModel):
    pass


class CabinRetired(BaseModel):
    pass


class CabinTally(BaseModel):
    id: int
    nights: int = 0
    cleanings: int = 0

    @applies
    def on_booked(self, event: CabinBooked) -> None:
        self.nights += event.nights

    @applies
    def on_cleaned(self, _: CabinCleaned) -> None:
        self.cleanings += 1

    def should_delete(self, _: CabinRetired) -> bool:
        return True


class CabinCard(BaseModel):
    """Has the tag itself as its id."""

    id: CabinNumber
    nights: int = 0

    @applies
    def on_booked(self, event: CabinBooked) -> None:
        self.nights += event.nights


def register_cabins(lifecycle: SnapshotLifecycle = INLINE) -> Callable[[DocumentStore], None]:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(CabinNumber, "cabin")
        for model in (CabinTally, CabinCard):
            store.projections.snapshot(model, lifecycle, by_tag=CabinNumber)

    return register


@pytest.fixture
async def cabins(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register_cabins()) as store:
        yield store


async def seed(store: DocumentStore) -> None:
    first, second = CabinNumber(101), CabinNumber(102)
    await append(store, CabinBooked(nights=3), first)
    await append(store, CabinCleaned(), first)
    await append(store, CabinBooked(nights=2), second)
    await append(store, CabinCleaned(), second)


async def load[T: BaseModel](store: DocumentStore, model: type[T], document_id: Any) -> T | None:  # noqa: ANN401
    async with store.query_session() as session:
        return await session.load(model, document_id)


async def corrupt(store: DocumentStore, document: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(document)
        await session.save_changes()


async def catch_up(store: DocumentStore) -> None:
    async with store.projection_daemon() as daemon:
        await daemon.catch_up()


# One document for each tag


@pytest.mark.baseline(
    "EventSourcingTests.single_tag_projections.an_inline_projection_subclass_folds_events_from_many_streams_by_tag",
    "EventSourcingTests.single_tag_projections.a_struct_tag_can_be_the_documents_identity",
    "EventSourcingTests.single_tag_projections.an_aggregate_by_tag_document_registers_with_snapshot",
)
@ports(
    SINGLE,
    "events_from_many_streams_fold_into_the_document_their_tag_names",
    "a_document_keyed_by_the_tag_itself",
    "an_aggregate_by_tag_document_is_keyed_by_its_identity_member",
    "an_untagged_event_reaches_no_document",
    "should_delete_removes_only_that_tag_values_document",
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_builds_a_document_for_each_tag(tag_stores: TagStores, lifecycle: SnapshotLifecycle) -> None:
    async with tag_stores.open(register_cabins(lifecycle)) as store:

        async def settle() -> None:
            if lifecycle is ASYNC:
                await catch_up(store)

        await seed(store)
        await append(store, CabinBooked(nights=9))
        await settle()
        await append(store, CabinBooked(nights=4), CabinNumber(101))
        await settle()
        assert await load(store, CabinTally, 101) == CabinTally(id=101, nights=7, cleanings=1)
        assert await load(store, CabinTally, 102) == CabinTally(id=102, nights=2, cleanings=1)
        assert await load(store, CabinCard, CabinNumber(101)) == CabinCard(id=CabinNumber(101), nights=7)
        async with store.query_session() as session:
            assert await session.query(CabinTally).count() == 2
        await append(store, CabinRetired(), CabinNumber(101))
        await settle()
        assert await load(store, CabinTally, 101) is None
        assert await load(store, CabinTally, 102) is not None


async def test_an_event_with_two_tags_belongs_to_two_documents(tag_stores: TagStores) -> None:
    if tag_stores.tag_storage is TagStorage.HSTORE:
        pytest.skip("an event can only have one tag of each type")
    async with tag_stores.open(register_cabins()) as store:
        await seed(store)
        await append(store, CabinCleaned(), CabinNumber(101), CabinNumber(102))
        for number in (101, 102):
            tally = await load(store, CabinTally, number)
            assert tally is not None
            assert tally.cleanings == 2
        await store.projection_daemon().rebuild_identity(CabinTally, 102)
        assert await load(store, CabinTally, 102) == CabinTally(id=102, nights=2, cleanings=2)


@pytest.mark.compliance(
    "SingleTagProjectionCompliance.rebuilding_one_tag_value_of_an_async_projection_with_no_daemon_folds_up_to_the_committed_position",
)
@pytest.mark.baseline(
    "EventSourcingTests.single_tag_projections.rebuilding_one_tag_value_of_an_inline_projection",
    "EventSourcingTests.single_tag_projections.rebuilding_an_async_projection_with_no_daemon_folds_up_to_the_committed_position",
)
@ports(
    SINGLE,
    "the_store_says_whether_it_rebuilds_one_tag_value",
    "rebuilding_one_tag_value_folds_only_its_document_again",
    "the_tag_value_can_be_given_as_the_value_it_wraps",
    "an_aggregate_by_tag_document_can_be_rebuilt",
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
@pytest.mark.parametrize("number", [101, CabinNumber(101)])
async def test_rebuilds_one_document(
    tag_stores: TagStores, lifecycle: SnapshotLifecycle, number: int | CabinNumber
) -> None:
    async with tag_stores.open(register_cabins(lifecycle)) as store:
        await seed(store)
        if lifecycle is ASYNC:
            await catch_up(store)
            await append(store, CabinBooked(nights=4), CabinNumber(101))
        await corrupt(store, CabinTally(id=101, nights=99))
        await corrupt(store, CabinTally(id=102, nights=99))
        await store.projection_daemon().rebuild_identity(CabinTally, number)
        assert await load(store, CabinTally, 101) == CabinTally(id=101, nights=3, cleanings=1)
        assert await load(store, CabinTally, 102) == CabinTally(id=102, nights=99)
        if lifecycle is ASYNC:
            # The daemon goes on where it was.
            await catch_up(store)
        else:
            await append(store, CabinBooked(nights=4), CabinNumber(101))
        assert await load(store, CabinTally, 101) == CabinTally(id=101, nights=7, cleanings=1)


async def test_a_rebuilt_document_has_the_version_of_the_daemon(tag_stores: TagStores) -> None:
    async with tag_stores.open(register_cabins(ASYNC)) as store, store.query_session() as session:
        await seed(store)
        await catch_up(store)
        document = await session.load(CabinTally, 101)
        assert document is not None
        before = await session.metadata_for(document)
        await store.projection_daemon().rebuild_identity(CabinTally, 101)
        after = await session.metadata_for(document)
        assert before is not None
        assert after is not None
        assert before.version == after.version


async def test_a_rebuild_waits_for_a_save_under_way(cabins: DocumentStore) -> None:
    await seed(cabins)
    written, release = asyncio.Event(), asyncio.Event()

    async def hold(_: AsyncConnection[Any]) -> None:
        written.set()
        await release.wait()

    async with cabins.lightweight_session() as session:
        session.events.append(uuid4(), tagged(CabinBooked(nights=4), CabinNumber(101)))
        session.add_transaction_participant(hold)
        saving = asyncio.create_task(session.save_changes())
        await written.wait()
        rebuilding = asyncio.create_task(cabins.projection_daemon().rebuild_identity(CabinTally, 101))
        await asyncio.wait([rebuilding], timeout=0.3)
        assert not rebuilding.done()
        release.set()
        await saving
        await rebuilding
    assert await load(cabins, CabinTally, 101) == CabinTally(id=101, nights=7, cleanings=1)


async def test_does_not_rebuild_what_the_daemon_has_not_begun(tag_stores: TagStores) -> None:
    async with tag_stores.open(register_cabins(ASYNC)) as store:
        await seed(store)
        await store.projection_daemon().rebuild_identity(CabinTally, 101)
        assert await load(store, CabinTally, 101) is None
        await catch_up(store)
        assert await load(store, CabinTally, 101) == CabinTally(id=101, nights=3, cleanings=1)


@ports(SINGLE, "a_tag_value_with_no_events_leaves_no_document", "a_tag_value_that_folds_to_a_delete_leaves_no_document")
async def test_a_rebuild_can_delete_the_document(cabins: DocumentStore) -> None:
    await seed(cabins)
    await append(cabins, CabinRetired(), CabinNumber(101))
    for number in (101, 303):
        await corrupt(cabins, CabinTally(id=number, nights=1))
        await cabins.projection_daemon().rebuild_identity(CabinTally, number)
        assert await load(cabins, CabinTally, number) is None


@pytest.mark.baseline(
    "EventSourcingTests.single_tag_projections.rebuilding_refuses_a_document_no_single_tag_projection_produces",
)
@ports(
    SINGLE,
    "a_document_no_single_tag_projection_produces_is_refused",
    "a_value_of_the_wrong_type_is_refused_before_anything_is_written",
)
async def test_refuses_to_rebuild_what_is_no_such_document(cabins: DocumentStore) -> None:
    daemon = cabins.projection_daemon()
    with pytest.raises(ConfigurationError, match="no inline or async projection"):
        await daemon.rebuild_identity(CabinBooked, 101)
    with pytest.raises(ConfigurationError, match="is not an id of CabinTally"):
        await daemon.rebuild_identity(CabinTally, uuid4())
    with pytest.raises(ConfigurationError, match="is not a CabinNumber"):
        await daemon.rebuild_identity(CabinTally, LedgerTag(uuid4()))


@pytest.mark.compliance(
    "SingleTagProjectionCompliance.an_aggregate_by_tag_document_is_a_member_of_a_composite",
)
@pytest.mark.baseline(
    "EventSourcingTests.single_tag_projections.an_aggregate_by_tag_document_in_a_composite",
)
async def test_can_be_a_part_of_a_composite_projection(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(CabinNumber, "cabin")
        store.projections.composite("cabins").snapshot(CabinTally, by_tag=CabinNumber)

    async with tag_stores.open(register) as store:
        await seed(store)
        await catch_up(store)
        assert await load(store, CabinTally, 101) == CabinTally(id=101, nights=3, cleanings=1)


class CabinStay(BaseModel):
    id: int
    nights: int = 0


class CabinStays(MultiStreamProjection[CabinStay]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(CabinNumber)

    @applies
    def on_booked(self, event: CabinBooked, stay: CabinStay) -> None:
        stay.nights += event.nights


@pytest.mark.compliance(
    "SingleTagProjectionCompliance.a_single_tag_projection_and_an_aggregate_by_tag_document_share_a_composite",
    "SingleTagProjectionCompliance.a_single_tag_projection_is_a_member_of_a_composite",
)
@pytest.mark.baseline(
    "EventSourcingTests.single_tag_projections.a_single_tag_projection_and_an_aggregate_by_tag_document_in_one_composite"
)
async def test_two_parts_of_a_composite_projection(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(CabinNumber, "cabin")
        cabins = store.projections.composite("cabins")
        cabins.snapshot(CabinTally, by_tag=CabinNumber)
        cabins.add(CabinStays())

    async with tag_stores.open(register) as store:
        await seed(store)
        if tag_stores.tag_storage is not TagStorage.HSTORE:
            await append(store, CabinCleaned(), CabinNumber(101), CabinNumber(102))
        await catch_up(store)
        cleanings = 1 if tag_stores.tag_storage is TagStorage.HSTORE else 2
        for number, nights in ((101, 3), (102, 2)):
            assert await load(store, CabinTally, number) == CabinTally(id=number, nights=nights, cleanings=cleanings)
            assert await load(store, CabinStay, number) == CabinStay(id=number, nights=nights)


@pytest.mark.compliance(
    "SingleTagProjectionCompliance.rebuilding_one_tag_value_of_an_async_projection_goes_through_the_running_daemon",
)
@pytest.mark.baseline(
    "EventSourcingTests.single_tag_projections.rebuilding_an_async_projection_goes_through_the_running_daemon"
)
async def test_a_running_daemon_rebuilds(tag_stores: TagStores) -> None:
    async with tag_stores.open(register_cabins(ASYNC)) as store:
        await seed(store)
        async with store.projection_daemon() as daemon:
            await store.wait_for_non_stale_projection_data(timedelta(seconds=30))
            await corrupt(store, CabinTally(id=101, nights=99))
            await daemon.rebuild_identity(CabinTally, CabinNumber(101))
            assert await load(store, CabinTally, 101) == CabinTally(id=101, nights=3, cleanings=1)
            await append(store, CabinBooked(nights=4), CabinNumber(101))
            await store.wait_for_non_stale_projection_data(timedelta(seconds=30))
            assert await load(store, CabinTally, 101) == CabinTally(id=101, nights=7, cleanings=1)


class Nameless(BaseModel):
    nights: int = 0

    @applies
    def on_booked(self, event: CabinBooked) -> None:
        self.nights += event.nights


@ports(SINGLE, "an_aggregate_by_tag_document_with_no_identity_member_is_refused_where_documents_need_one")
def test_a_document_needs_an_id() -> None:
    store = DocumentStore("")
    store.events.register_tag(CabinNumber, "cabin")
    with pytest.raises(ConfigurationError, match="Nameless has no field 'id'"):
        store.projections.snapshot(Nameless, INLINE, by_tag=CabinNumber)


async def test_the_id_must_fit_the_tag(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.projections.snapshot(CabinTally, INLINE, by_tag=LedgerTag)

    with pytest.raises(ConfigurationError, match=r"CabinTally\.id must be a LedgerTag, or what that holds"):
        async with tag_stores.open(register):
            pass


# Projections with a rule for tags


class LedgerTag(RootModel[UUID]):
    pass


class LedgerCredited(BaseModel):
    amount: int


class LedgerDebited(BaseModel):
    amount: int


class LedgerInterestPaid(BaseModel):
    ledger: Annotated[LedgerTag, EventTag()]
    amount: int


class Balance(BaseModel):
    id: UUID
    amount: int = 0


class LedgerBalances(MultiStreamProjection[Balance]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(LedgerTag)

    @applies
    def on_credit(self, event: LedgerCredited | LedgerInterestPaid, balance: Balance) -> None:
        balance.amount += event.amount

    @applies
    def on_debit(self, event: LedgerDebited, balance: Balance) -> None:
        balance.amount -= event.amount


@ports(
    IDENTITY,
    "events_from_many_streams_are_grouped_by_their_tag_inline",
    "an_untagged_event_reaches_no_identity",
    "a_declared_dcb_tag_groups_the_event",
    "the_async_lifecycle_reads_the_stored_tags",
    "a_rebuild_reproduces_the_grouping",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_a_projection_can_group_by_tags(tag_stores: TagStores, lifecycle: ProjectionLifecycle) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(LedgerTag, "ledger")
        store.projections.add(LedgerBalances(), lifecycle)

    checking, savings = LedgerTag(uuid4()), LedgerTag(uuid4())
    async with tag_stores.open(register) as store:
        await append(store, LedgerCredited(amount=100), checking)
        await append(store, LedgerDebited(amount=30), checking)
        await append(store, LedgerCredited(amount=40), savings)
        await append(store, LedgerInterestPaid(ledger=savings, amount=2))
        await append(store, LedgerCredited(amount=1000))
        if lifecycle is ProjectionLifecycle.ASYNC:
            await catch_up(store)
        for _ in range(2):
            assert await load(store, Balance, checking.root) == Balance(id=checking.root, amount=70)
            assert await load(store, Balance, savings.root) == Balance(id=savings.root, amount=42)
            await store.projection_daemon().rebuild(LedgerBalances)


@ports(IDENTITY, "grouping_by_an_unregistered_tag_type_is_refused")
async def test_cannot_group_by_unregistered_tags(tag_stores: TagStores) -> None:
    class Unregistered(MultiStreamProjection[Balance]):
        def __init__(self) -> None:
            super().__init__()
            self.identity_from_tag(DepotId)

        @applies
        def on_credit(self, event: LedgerCredited, balance: Balance) -> None:
            balance.amount += event.amount

    def register(store: DocumentStore) -> None:
        store.projections.add(Unregistered(), ProjectionLifecycle.INLINE)

    async with tag_stores.open(register) as store:
        with pytest.raises(ConfigurationError, match="groups events by DepotId, which is not a registered tag type"):
            await append(store, LedgerCredited(amount=1))


async def test_other_rules_prevent_single_rebuilds(tag_stores: TagStores) -> None:
    class Mixed(LedgerBalances):
        def __init__(self) -> None:
            super().__init__()
            self.identity(LedgerDebited, lambda _: None)

    def register(store: DocumentStore) -> None:
        store.events.register_tag(LedgerTag, "ledger")
        store.projections.add(Mixed(), ProjectionLifecycle.INLINE)

    async with tag_stores.open(register) as store:
        with pytest.raises(ConfigurationError, match="events of one document of Balance cannot be found"):
            await store.projection_daemon().rebuild_identity(Balance, uuid4())


# Lists of tags


class DepotId(RootModel[UUID]):
    pass


class RouteCode(RootModel[str]):
    pass


class ToteScanned(BaseModel):
    where: str = ""


def register_routes(store: DocumentStore) -> None:
    store.events.register_tag(DepotId, "depot")
    store.events.register_tag(RouteCode, "route")


@pytest.fixture
async def totes(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register_routes) as store:
        yield store


async def scan(store: DocumentStore, *tags: RootModel[Any], tenant: str | None = None) -> int:
    """Append an event with these tags. Returns its sequence number."""
    stream = await append(store, ToteScanned(), *tags, tenant=tenant)
    async with store.query_session(tenant=tenant) as session:
        [event] = await session.events.fetch_stream(stream)
        return event.sequence


def values(page: TagPage) -> list[Any]:
    return [usage.tag.root for usage in page.tags]


@ports(
    LISTING,
    "each_value_is_listed_once_with_its_event_count_and_sequence_span",
    "only_the_named_tag_types_values_are_listed",
    "an_event_carrying_two_tag_types_counts_for_each",
    "a_guid_value_is_listed_in_its_canonical_form",
)
async def test_lists_tags_with_their_events(totes: DocumentStore) -> None:
    north, south, depot = RouteCode("north01"), RouteCode("south01"), DepotId(uuid4())
    first, other = await scan(totes, north), await scan(totes, south, depot)
    await scan(totes)
    await scan(totes, north)
    last = await scan(totes, north)
    page = await totes.fetch_tag_values(RouteCode)
    assert page == TagPage([TagUsage(north, 3, first, last), TagUsage(south, 1, other, other)], None)
    assert await totes.fetch_tag_values(DepotId) == TagPage([TagUsage(depot, 1, other, other)], None)


@ports(
    LISTING,
    "a_tag_no_event_carries_lists_no_values",
    "an_unknown_tag_name_is_refused_not_answered_empty",
    "a_page_size_below_one_is_refused",
)
async def test_an_empty_list(totes: DocumentStore) -> None:
    await scan(totes)
    assert await totes.fetch_tag_values(RouteCode) == TagPage([], None)
    with pytest.raises(ConfigurationError, match="CabinNumber is not a registered tag type"):
        await totes.fetch_tag_values(CabinNumber)
    for limit in (0, -1):
        with pytest.raises(ValueError, match="at least one"):
            await totes.fetch_tag_values(RouteCode, limit=limit)


@ports(
    LISTING,
    "values_are_listed_in_order_whatever_order_they_were_appended_in",
    "paging_walks_every_value_once_and_ends_on_the_last_page",
    "a_full_last_page_is_not_followed_by_an_empty_one",
    "after_is_exclusive_and_need_not_be_a_listed_value",
)
async def test_lists_come_in_pages(totes: DocumentStore) -> None:
    for number in (5, 2, 7, 1, 6, 3):
        await scan(totes, RouteCode(f"route0{number}"))
    pages = [await totes.fetch_tag_values(RouteCode, limit=2)]
    while (after := pages[-1].next_after) is not None:
        pages.append(await totes.fetch_tag_values(RouteCode, limit=2, after=after))
    assert list(map(values, pages)) == [["route01", "route02"], ["route03", "route05"], ["route06", "route07"]]
    assert pages[0].next_after == RouteCode("route02")
    assert values(await totes.fetch_tag_values(RouteCode, after=RouteCode("route04"))) == [
        "route05",
        "route06",
        "route07",
    ]
    assert values(await totes.fetch_tag_values(RouteCode, after=RouteCode("route07"))) == []


@ports(LISTING, "a_prefix_narrows_the_values_and_pages_with_after", "a_prefix_is_matched_case_insensitively")
async def test_lists_tags_with_a_prefix(totes: DocumentStore) -> None:
    depot = DepotId(uuid4())
    await scan(totes, depot)
    for name in ("north01", "south01", "north02", "north03", "east0001"):
        await scan(totes, RouteCode(name))
    first = await totes.fetch_tag_values(RouteCode, prefix="NORTH", limit=2)
    assert values(first) == ["north01", "north02"]
    second = await totes.fetch_tag_values(RouteCode, prefix="north", limit=2, after=first.next_after)
    assert (values(second), second.next_after) == (["north03"], None)
    assert values(await totes.fetch_tag_values(DepotId, prefix=str(depot.root)[:8].upper())) == [depot.root]
    assert values(await totes.fetch_tag_values(RouteCode, prefix="n%")) == []


@ports(LISTING, "archived_events_do_not_count")
@ports(LIFE, "a_tombstoned_value_is_no_longer_listed")
@pytest.mark.parametrize("delete", [True, False])
async def test_events_that_are_gone_do_not_count(totes: DocumentStore, delete: bool) -> None:
    kept, gone = RouteCode("north01"), RouteCode("south01")
    sequence = await scan(totes, kept)
    async with totes.lightweight_session() as session:
        stream = session.events.start_stream(None, tagged(ToteScanned(), kept), tagged(ToteScanned(), gone))
        await session.save_changes()
        (session.events.tombstone_stream if delete else session.events.archive_stream)(stream)
        await session.save_changes()
    assert (await totes.fetch_tag_values(RouteCode)).tags == [TagUsage(kept, 1, sequence, sequence)]


@ports(LISTING, "a_tenant_lists_only_its_own_values_and_counts")
async def test_lists_the_tags_of_a_tenant(tag_stores: TagStores) -> None:
    north, south = RouteCode("north01"), RouteCode("south01")
    async with tag_stores.open(register_routes, tenancy=TenancyStyle.CONJOINED) as store:
        a1, b1 = await scan(store, north, tenant="acme"), await scan(store, north, tenant="globex")
        a2, b2 = await scan(store, north, tenant="acme"), await scan(store, south, tenant="globex")
        listed = {
            tenant: (await store.fetch_tag_values(RouteCode, tenant=tenant)).tags
            for tenant in ("acme", "globex", "initech", None)
        }
    assert listed == {
        "acme": [TagUsage(north, 2, a1, a2)],
        "globex": [TagUsage(north, 1, b1, b1), TagUsage(south, 1, b2, b2)],
        "initech": [],
        None: [TagUsage(north, 3, a1, a2), TagUsage(south, 1, b2, b2)],
    }


# Days


class StayDay(RootModel[date]):
    pass


class StayBooked(BaseModel):
    day: Annotated[StayDay, EventTag()]


class StayTally(BaseModel):
    id: date
    bookings: int = 0

    @applies
    def on_booked(self, _: StayBooked) -> None:
        self.bookings += 1


@ports(
    DAYS,
    "a_projection_keyed_by_the_raw_day_folds_each_days_events",
    "the_tag_value_listing_shows_the_canonical_text_in_date_order",
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_days_have_documents_and_are_listed(tag_stores: TagStores, lifecycle: SnapshotLifecycle) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(StayDay)
        store.projections.snapshot(StayTally, lifecycle, by_tag=StayDay)

    days = [date(1999, 3, 10), date(1999, 3, 2), date(1999, 3, 21), date(1999, 3, 2), date(2001, 1, 1)]
    async with tag_stores.open(register) as store:
        for day in days:
            await append(store, StayBooked(day=StayDay(day)))
        if lifecycle is ASYNC:
            await catch_up(store)
        assert await load(store, StayTally, days[1]) == StayTally(id=days[1], bookings=2)
        page = await store.fetch_tag_values(StayDay, prefix="1999-03")
        assert values(page) == sorted(set(days[:4]))
        page = await store.fetch_tag_values(StayDay, prefix="1999-03", after=StayDay(days[1]))
        assert values(page) == [days[0], days[2]]
