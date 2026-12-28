"""Projections as the documentation of .NET Marten shows them, and aggregates of unusual shapes."""

from collections import defaultdict
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import date
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    EventGrouping,
    EventProjection,
    MultiStreamProjection,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    projects,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
GROUPS = "multi_stream_projections_should_work"
UNNAMED = f"{EVENTS}.live_aggregation_without_an_aggregate_identifier"
STATES = f"{EVENTS}.fetching_stream_state_before_aggregator_is_registered"
ALL_LIFECYCLES = pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])


class UserRegistered(BaseModel):
    user_id: UUID
    name: str


class LicenseAssigned(BaseModel):
    user_id: UUID
    license_id: UUID


class FeatureToggled(BaseModel):
    license_id: UUID
    feature: str


class UserAssigned(BaseModel):
    group_id: UUID
    user_id: UUID


class UsersAssigned(BaseModel):
    group_id: UUID
    user_ids: list[UUID]


class Allocation(BaseModel):
    day: date
    hours: float


class Allocated(BaseModel):
    employee_id: UUID
    allocations: list[Allocation]


class AllocatedInMonth(BaseModel):
    employee_id: UUID
    month: date
    hours: float


type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    schema = f"samples_{uuid4().hex}"
    async with AsyncExitStack[Any]() as stack:

        async def create(**settings: object) -> DocumentStore:
            given = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            return await stack.enter_async_context(DocumentStore(conninfo, StoreOptions(**given)))  # type: ignore[arg-type]

        yield create


async def append(store: DocumentStore, *streams: tuple[StreamId, BaseModel], tenant: str | None = None) -> None:
    """Append all of these events in one save."""
    async with store.lightweight_session(tenant=tenant) as session:
        for stream_id, event in streams:
            session.events.append(stream_id, event)
        await session.save_changes()


async def every[T: BaseModel](store: DocumentStore, model: type[T], tenant: str | None = None) -> list[T]:
    await store.projection_daemon().catch_up()
    async with store.query_session(tenant=tenant) as query:
        return await query.query(model).to_list()


class Features(BaseModel):
    id: UUID
    license_id: UUID | None = None
    features: list[str] = []


class FeaturesOfUsers(MultiStreamProjection[Features]):
    """Asks the database whom an event concerns."""

    def __init__(self) -> None:
        super().__init__()
        self.identity(UserRegistered, lambda event: event.user_id)
        self.identity(LicenseAssigned, lambda event: event.user_id)
        self.custom_grouping(self._group)

    @staticmethod
    async def _group(session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        toggled = [event for event in events if isinstance(event.data, FeatureToggled)]
        if not toggled:
            return
        licenses = {event.data.license_id for event in toggled}
        users = await session.query(Features).where(fields(Features).license_id.in_(licenses)).to_list()
        for event in toggled:
            for user in users:
                if user.license_id == event.data.license_id:
                    grouping.add_event(user.id, event)

    @applies
    def assigned(self, event: LicenseAssigned, features: Features) -> None:
        features.license_id = event.license_id

    @applies
    def toggled(self, event: FeatureToggled, features: Features) -> None:
        features.features.append(event.feature)


@pytest.mark.baseline(f"{EVENTS}.custom_grouper_with_document_session.{GROUPS}")
@ALL_LIFECYCLES
async def test_groups_from_a_query(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    store: DocumentStore = await open_store()
    store.projections.add(FeaturesOfUsers(), lifecycle)
    free, premium = uuid4(), uuid4()
    users = {uuid4(): each for each in (premium, free, premium, free)}
    await append(store, *((user, UserRegistered(user_id=user, name="?")) for user in users))
    await append(
        store, *((user, LicenseAssigned(user_id=user, license_id=license_id)) for user, license_id in users.items())
    )
    await every(store, Features)
    await append(
        store,
        (free, FeatureToggled(license_id=free, feature="login")),
        (premium, FeatureToggled(license_id=premium, feature="login")),
        (premium, FeatureToggled(license_id=premium, feature="invite")),
    )
    assert {each.id: each.features for each in await every(store, Features)} == {
        user: ["login", "invite"] if license_id == premium else ["login"] for user, license_id in users.items()
    }


class Memberships(BaseModel):
    id: UUID
    groups: list[UUID] = []


class _Membership(MultiStreamProjection[Memberships]):
    @applies
    def registered(self, event: UserRegistered, memberships: Memberships) -> None:
        memberships.id = event.user_id

    @applies
    def one(self, event: UserAssigned, memberships: Memberships) -> None:
        memberships.groups.append(event.group_id)

    @applies
    def several(self, event: UsersAssigned, memberships: Memberships) -> None:
        memberships.groups.append(event.group_id)


class MembershipByRules(_Membership):
    def __init__(self) -> None:
        super().__init__()
        self.identity(UserRegistered, lambda event: event.user_id)
        self.identity(UserAssigned, lambda event: event.user_id)
        self.identities(UsersAssigned, lambda event: event.user_ids)


class MembershipByFunction(_Membership):
    def __init__(self) -> None:
        super().__init__()
        self.custom_grouping(self._group)

    @staticmethod
    async def _group(_: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        for event in events:
            match event.data:
                case UserRegistered(user_id=user) | UserAssigned(user_id=user):
                    grouping.add_event(user, event)
                case UsersAssigned(user_ids=users):
                    for user in users:
                        grouping.add_event(user, event)


@pytest.mark.baseline(
    f"{EVENTS}.custom_slicer.{GROUPS}",
    f"{EVENTS}.simple_multi_stream_projection.{GROUPS}",
    f"{EVENTS}.simple_multi_stream_projection_with_one_to_many.{GROUPS}",
)
@ALL_LIFECYCLES
@pytest.mark.parametrize("projection", [MembershipByRules, MembershipByFunction])
async def test_groups_of_users(
    open_store: OpenStore, lifecycle: ProjectionLifecycle, projection: type[_Membership]
) -> None:
    store: DocumentStore = await open_store()
    store.projections.add(projection(), lifecycle)
    anna, john, maggie, alan = users = [uuid4() for _ in range(4)]
    regular, admin = uuid4(), uuid4()
    await append(store, *((user, UserRegistered(user_id=user, name="?")) for user in users))
    await append(
        store,
        (admin, UsersAssigned(group_id=admin, user_ids=[anna, maggie])),
        (regular, UserAssigned(group_id=regular, user_id=anna)),
        (regular, UsersAssigned(group_id=regular, user_ids=[john, alan])),
    )
    assert {each.id: each.groups for each in await every(store, Memberships)} == {
        anna: [admin, regular],
        john: [regular],
        maggie: [admin],
        alan: [regular],
    }


class MonthOfEmployee(BaseModel):
    id: str
    employee_id: UUID | None = None
    month: date | None = None
    hours: float = 0


class MonthsOfEmployees(MultiStreamProjection[MonthOfEmployee]):
    """Applies events that are not stored, but made of those that are."""

    def __init__(self) -> None:
        super().__init__()
        self.custom_grouping(self._group)

    @staticmethod
    async def _group(_: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        for event in events:
            if isinstance(event.data, Allocated):
                months: dict[date, float] = defaultdict(float)
                for each in event.data.allocations:
                    months[each.day.replace(day=1)] += each.hours
                for month, hours in months.items():
                    data = AllocatedInMonth(employee_id=event.data.employee_id, month=month, hours=hours)
                    grouping.add_event(f"{data.employee_id}|{month}", replace(event, data=data))

    @applies
    def allocated(self, event: AllocatedInMonth, month: MonthOfEmployee) -> None:
        month.employee_id, month.month = event.employee_id, event.month
        month.hours += event.hours


@pytest.mark.baseline(f"{EVENTS}.custom_grouper_with_events_transformation.{GROUPS}")
@ALL_LIFECYCLES
async def test_groups_of_other_events(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    store: DocumentStore = await open_store()
    store.projections.add(MonthsOfEmployees(), lifecycle)
    first, second = uuid4(), uuid4()
    hours = {first: (9, 4, 10, 7), second: (1, 2, 3, 8)}
    days = (date(2021, 9, 3), date(2021, 9, 4), date(2021, 10, 3), date(2021, 10, 4))

    def allocated(employee: UUID) -> Allocated:
        found = [Allocation(day=day, hours=each) for day, each in zip(days, hours[employee], strict=True)]
        return Allocated(employee_id=employee, allocations=found)

    await append(store, (first, allocated(first)), (second, allocated(second)))
    await append(store, (first, allocated(first)))
    september, october = date(2021, 9, 1), date(2021, 10, 1)
    found = {(each.employee_id, each.month): each.hours for each in await every(store, MonthOfEmployee)}
    assert found == {(first, september): 26, (first, october): 34, (second, september): 3, (second, october): 11}


class Letter(BaseModel):
    text: str


class Letters(BaseModel):
    """Has no id."""

    text: str = ""

    @applies
    def letter(self, event: Letter) -> None:
        self.text += event.text


class Outer:
    class Letters(Letters):
        pass


@pytest.mark.baseline(
    f"{UNNAMED}.live_aggregation_with_guid_identifiers",
    f"{UNNAMED}.live_aggregation_with_string_identifiers",
    f"{EVENTS}.Bug_1679_use_inner_type_for_stream_aggregation.try_live_stream_aggregation_with_inner_class",
)
@pytest.mark.parametrize("identity", StreamIdentity)
@pytest.mark.parametrize("model", [Letters, Outer.Letters])
async def test_aggregates_without_an_id(open_store: OpenStore, identity: StreamIdentity, model: type[Letters]) -> None:
    store: DocumentStore = await open_store(stream_identity=identity)
    stream_id: StreamId = uuid4() if identity is StreamIdentity.GUID else "letters"
    await append(store, *((stream_id, Letter(text=each)) for each in "abbc"))
    async with store.lightweight_session() as session:
        assert await session.events.aggregate_stream(model, stream_id) == model(text="abbc")
        assert await session.events.fetch_latest(model, stream_id) == model(text="abbc")
        assert (await session.events.fetch_for_writing(model, stream_id)).aggregate == model(text="abbc")


@pytest.mark.baseline(
    f"{STATES}.bug_705_order_of_operation",
    f"{STATES}.other_try",
    f"{EVENTS}.aggregateTo_linq_operator_tests.can_aggregate_events_to_aggregate_type_asynchronously",
)
async def test_states_and_aggregates_of_another_store(open_store: OpenStore) -> None:
    first, second = uuid4(), uuid4()
    await append(await open_store(), (first, Letter(text="a")), (second, Letter(text="b")), (first, Letter(text="c")))
    store: DocumentStore = await open_store()
    store.projections.live_stream_aggregation(Letters)
    async with store.query_session() as query:
        state = await query.events.fetch_stream_state(first)
        assert state is not None
        assert state.version == 2
        assert await query.events.aggregate_stream(Letters, first) == Letters(text="ac")
        everything = query.events.query_all_raw_events().order_by(fields(Event).sequence)
        assert await everything.aggregate_to(Letters) == Letters(text="acb")


class Seen(BaseModel):
    id: UUID
    stream: UUID
    order: int
    sequence: int


class Ordered(EventProjection):
    def __init__(self) -> None:
        self._count = 0

    @projects
    def seen(self, event: Event[Letter]) -> Seen:
        self._count += 1
        assert isinstance(event.stream_id, UUID)
        return Seen(id=event.id, stream=event.stream_id, order=self._count, sequence=event.sequence)


@pytest.mark.baseline(f"{EVENTS}.EventProjectionOrderingTests.ShouldRespectGlobalOrdering")
async def test_a_rebuild_keeps_the_order_of_all_events(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    store.projections.add(Ordered(), ProjectionLifecycle.ASYNC)
    first, second = uuid4(), uuid4()
    for stream in (first, second, first, second, second):
        await append(store, (stream, Letter(text="a")))
    await store.projection_daemon().rebuild(Ordered)
    async with store.query_session() as query:
        found = await query.query(Seen).order_by(fields(Seen).sequence).to_list()
    assert [each.stream for each in found] == [first, second, first, second, second]
    assert [each.order for each in found] == [1, 2, 3, 4, 5]


class LocationCreated(BaseModel):
    name: str


class Location(BaseModel):
    id: UUID
    name: str = ""


class Locations(SingleStreamProjection[Location]):
    """Decides everything itself, with a session."""

    def __init__(self) -> None:
        self.tenants: list[str] = []

    @override
    async def evolve_async(
        self, snapshot: Location | None, identity: Any, session: QuerySession, event: Event[Any], /
    ) -> Location | None:
        self.tenants += [session.tenant_id, event.tenant_id]
        assert await session.query(Location).count() == 0
        return Location(id=identity, name=event.data.name)


@pytest.mark.baseline(
    f"{EVENTS}.ConjoinedTenancyProjectionsTests.ForEventsAppendedToTenantedSession_CustomProjection",
)
async def test_a_projection_works_for_the_tenant_of_the_events(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(tenancy=TenancyStyle.CONJOINED)
    store.projections.add(locations := Locations(), ProjectionLifecycle.INLINE)
    store.documents.register(Location, soft_deleted=True, tenancy=TenancyStyle.CONJOINED)
    await append(store, (stream_id := uuid4(), LocationCreated(name="New York")), tenant="acme")
    assert set(locations.tenants) == {"acme"}
    assert await every(store, Location, "acme") == [Location(id=stream_id, name="New York")]
    assert await every(store, Location, "other") == []


class LetterCount(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def letter(self, _: Letter) -> None:
        self.count += 1


@pytest.mark.baseline(
    f"{EVENTS}.Bug_4745_async_daemon_fetch_filters_archived_streams"
    ".fetch_sql_constrains_stream_is_archived_when_partitioning_is_on",
    f"{EVENTS}.Bug_4745_async_daemon_fetch_filters_archived_streams"
    ".fetch_sql_does_not_constrain_stream_is_archived_when_including_archived_events",
    f"{EVENTS}.Bug_4745_async_daemon_fetch_filters_archived_streams"
    ".fetch_sql_does_not_constrain_stream_is_archived_when_partitioning_is_off",
)
@pytest.mark.parametrize("partitioned", [True, False])
@pytest.mark.parametrize("included", [True, False])
async def test_archived_events_and_the_daemon(open_store: OpenStore, *, partitioned: bool, included: bool) -> None:
    store: DocumentStore = await open_store(partition_archived_streams=partitioned)
    store.projections.snapshot(LetterCount, SnapshotLifecycle.ASYNC, include_archived_events=included)
    archived, active = uuid4(), uuid4()
    await append(store, (archived, Letter(text="a")), (active, Letter(text="b")))
    async with store.lightweight_session() as session:
        session.events.archive_stream(archived)
        await session.save_changes()
    assert {each.id for each in await every(store, LetterCount)} == ({archived, active} if included else {active})


class Product(BaseModel):
    id: UUID
    name: str


class OrderPlaced(BaseModel):
    product_id: UUID
    product: str = ""


class Order(BaseModel):
    id: UUID
    product: str = ""


class Orders(SingleStreamProjection[Order]):
    """Looks up what it needs in another store."""

    def __init__(self, products: DocumentStore) -> None:
        super().__init__()
        self._products = products

    @override
    async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]], /) -> None:
        placed = [event for event in events if isinstance(event.data, OrderPlaced)]
        async with self._products.query_session() as query:
            found = await query.load_many(Product, [event.data.product_id for event in placed])
        names = {product.id: product.name for product in found}
        for event in placed:
            event.data.product = names[event.data.product_id]

    @applies
    def placed(self, event: OrderPlaced, order: Order) -> None:
        order.product = event.product


@pytest.mark.baseline(
    f"{EVENTS}.ancillary_store_enrichment_tests.enrichment_from_ancillary_store_resolves_entity_and_maps_to_projection"
)
async def test_what_another_store_knows(open_store: OpenStore) -> None:
    products: DocumentStore = await open_store(schema=f"products_{uuid4().hex}")
    store: DocumentStore = await open_store()
    store.projections.add(Orders(products), ProjectionLifecycle.ASYNC)
    product = Product(id=uuid4(), name="Widget Pro")
    async with products.lightweight_session() as session:
        session.store(product)
        await session.save_changes()
    await append(store, (order_id := uuid4(), OrderPlaced(product_id=product.id)))
    assert await every(store, Order) == [Order(id=order_id, product="Widget Pro")]


class V1:
    class CustomerCreated(BaseModel):
        name: str


class V2:
    class CustomerCreated(BaseModel):
        name: str
        email: str


class Customer(BaseModel):
    id: UUID
    versions: list[int] = []
    email: str = ""

    @applies
    def first(self, _: V1.CustomerCreated) -> None:
        self.versions.append(1)

    @applies
    def second(self, event: V2.CustomerCreated) -> None:
        self.versions.append(2)
        self.email = event.email


@pytest.mark.baseline(f"{EVENTS}.event_type_regressions.smarter_and_full_naming_also_dispatch_correctly")
async def test_events_of_the_same_name(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        event_names=lambda event_type: event_type.__qualname__.replace(".", "_").lower()
    )
    stream_id = uuid4()
    await append(
        store,
        (stream_id, V1.CustomerCreated(name="Alice")),
        (stream_id, V2.CustomerCreated(name="Alice", email="alice@example.com")),
    )
    async with store.query_session() as query:
        assert await query.events.aggregate_stream(Customer, stream_id) == Customer(
            id=stream_id, versions=[1, 2], email="alice@example.com"
        )
        names = [event.type_name for event in await query.events.fetch_stream(stream_id)]
        assert names == ["v1_customercreated", "v2_customercreated"]


class NoId(BaseModel):
    @applies
    def letter(self, _: Letter) -> None:
        pass


@pytest.mark.baseline(
    f"{EVENTS}.event_store_with_string_identifiers_for_stream.smoke_test_being_able_to_create_database_objects",
    f"{EVENTS}.event_store_with_string_identifiers_for_stream.use_string_id_if_as_string_identifiers",
)
async def test_tables_for_string_ids(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store(stream_identity=StreamIdentity.STRING)
    store.events.register(Letter)
    await store.storage.apply_all_configured_changes_to_database()
    with psycopg.connect(conninfo) as connection:
        found = connection.execute(
            "select column_name, data_type from information_schema.columns"
            " where table_schema = %s and table_name = 'mt_streams' order by ordinal_position limit 1",
            [store.options.schema],
        ).fetchall()
    assert found == [("id", "character varying")]
    with pytest.raises(ConfigurationError, match="NoId"):
        store.projections.snapshot(NoId, SnapshotLifecycle.INLINE)
