"""How event types are named, told apart, and found again."""

import asyncio
from collections.abc import Callable
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, JsonValue, RootModel

from pymarten import (
    Archived,
    AutoCreate,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventRange,
    NewStream,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TagQuery,
    TenancyStyle,
    UnknownEventTypeError,
    applies,
    fields,
    projects,
)
from pymarten.events.registry import EventRegistry
from pymarten.schema import migration
from tests.database import MartenDatabases

TYPES, GRAPH, BULK = (
    f"EventSourcingTests.{name}"
    for name in ("event_type_regressions", "EventGraphTests", "bulk_insert_events_regressions")
)
type NewStore = Callable[..., DocumentStore]


@pytest.fixture
def new_store(marten_databases: MartenDatabases) -> NewStore:
    schema = f"types_{uuid4().hex}"

    def new(**settings: Any) -> DocumentStore:  # noqa: ANN401
        settings = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE, **settings}
        return DocumentStore(marten_databases.empty(), StoreOptions(**settings))

    return new


# Types that share a name


class PlacedV1(BaseModel):
    total: int


class PlacedV2(BaseModel):
    total: int
    currency: str


class Paid(BaseModel):
    pass


class PlacedV3(PlacedV2):
    pass


def share(store: DocumentStore) -> None:
    store.events.register_as("placed", PlacedV1, dotnet_type="Shop.V1.Placed, Shop")
    store.events.register_as("placed", PlacedV2, dotnet_type="Shop.V2.Placed, Shop")


OLD, NEW = PlacedV1(total=1), PlacedV2(total=2, currency="INR")


class Sales(BaseModel):
    id: UUID
    old: int = 0
    new: int = 0

    @applies
    def on_old(self, event: PlacedV1) -> None:
        self.old += event.total

    @applies
    def on_new(self, event: PlacedV2) -> None:
        self.new += event.total


class NewSales(BaseModel):
    """Is only about one of the types."""

    id: UUID
    total: int = 0

    @applies
    def on_new(self, event: PlacedV2) -> None:
        self.total += event.total


class Receiving(Subscription):
    event_types = (PlacedV2,)

    def __init__(self) -> None:
        self.received = list[BaseModel]()

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> None:
        self.received += [event.data for event in page.events]


async def test_types_that_share_a_name(new_store: NewStore) -> None:
    receiving = Receiving()
    async with new_store() as store, store.lightweight_session() as session:
        share(store)
        store.projections.snapshot(Sales, SnapshotLifecycle.INLINE)
        store.projections.snapshot(NewSales, SnapshotLifecycle.ASYNC)
        store.projections.subscribe(receiving)
        stream = session.events.start_stream(None, OLD, NEW, Paid(), NEW)
        await session.save_changes()
        many = uuid4()
        await store.bulk_insert_streams([NewStream(id=many, events=[NEW, OLD])])
        await store.projection_daemon().catch_up()
        assert await session.load(Sales, stream) == Sales.model_validate({"id": stream, "old": 1, "new": 4})
        assert await session.load(NewSales, stream) == NewSales.model_validate({"id": stream, "total": 4})
        assert await session.load(NewSales, many) == NewSales(id=many, total=2)
        assert receiving.received == [NEW] * 3
        events = session.events
        assert [event.data for event in await events.fetch_stream(many)] == [NEW, OLD]
        assert await events.query_raw_event_data_only(PlacedV1).to_list() == [OLD] * 2
        assert await events.query_raw_event_data_only(PlacedV2).count() == 3
        assert await events.query_raw_event_data_only(PlacedV2).where(fields(PlacedV2).currency == "INR").count() == 3


async def test_events_whose_class_is_not_known(new_store: NewStore) -> None:
    """The first type with the name gets those that do not say what they are. .NET takes it for all others as well."""
    async with new_store() as store, store.lightweight_session() as session:
        store.events.register_as("placed", PlacedV1)
        stream = session.events.start_stream(None, OLD, OLD)
        await session.save_changes()
    async with new_store() as store, store.lightweight_session() as session:
        share(store)
        assert [event.data for event in await session.events.fetch_stream(stream)] == [OLD, OLD]
        assert await session.events.query_raw_event_data_only(PlacedV1).count() == 2
        assert await session.events.query_raw_event_data_only(PlacedV2).count() == 0
        table = psycopg.sql.Identifier(store.options.schema, "mt_events")
        session.queue_sql(t"update {table:i} set mt_dotnet_type = 'Shop.V3.Placed, Shop' where version = 2")
        await session.save_changes()
        with pytest.raises(UnknownEventTypeError, match=r"placed of Shop\.V3\.Placed"):
            await session.events.fetch_stream(stream)


async def test_changing_events_that_share_a_name(new_store: NewStore) -> None:
    async def types(session: DocumentSession) -> list[str]:
        query = t"select coalesce(e.mt_dotnet_type, '-') from {Event} e order by seq_id"
        return await session.query_rows(str, query)

    async with new_store() as store, store.lightweight_session() as session:
        stream = session.events.start_stream(None, PlacedV1(total=5), Paid())
        store.events.register_as("placed_v1", PlacedV1)
        await session.save_changes()
        assert await types(session) == ["-", "-"]
    async with new_store() as store, store.lightweight_session() as session:
        share(store)
        store.events.register(Paid)
        store.events.upcast("placed_v1", PlacedV1, lambda old: PlacedV1(total=old["Total"]))
        progress = await store.rewrite_stored_events(
            transforms={PlacedV1: lambda old: PlacedV2(total=old.total, currency="EUR")}
        )
        assert progress.rewritten == 1
        assert await types(session) == ["Shop.V2.Placed, Shop", "-"]
        [placed, _] = await session.events.fetch_stream(stream)
        assert placed.data == PlacedV2(total=5, currency="EUR")
        # Nothing is left to do.
        assert (await store.rewrite_stored_events(BaseModel)).rewritten == 0


async def test_the_dotnet_type_is_added_later(new_store: NewStore) -> None:
    async with new_store() as store, store.lightweight_session() as session:
        session.events.start_stream(None, Paid(), Paid())
        await session.save_changes()
        store.events.register_as("paid", Paid, dotnet_type="Shop.Paid, Shop")
        assert (await store.rewrite_stored_events(Paid, dry_run=True)).rewritten == 2
        assert (await store.rewrite_stored_events(Paid)).rewritten == 2
        assert (await store.rewrite_stored_events(Paid)).rewritten == 0
        [event, _] = await session.events.query_all_raw_events().to_list()
        session.events.overwrite_event(event)
        await session.save_changes()
        assert await session.query_rows(str, t"select mt_dotnet_type from {Event}") == ["Shop.Paid, Shop"] * 2


class Customer(RootModel[str]):
    pass


async def test_tags_and_shared_names(new_store: NewStore) -> None:
    async with new_store() as store, store.query_session() as session:
        share(store)
        store.events.register_tag(Customer)
        with pytest.raises(ConfigurationError, match="PlacedV1, because other events have the same name"):
            await session.events.query_by_tags(TagQuery(Customer("a"), types=[PlacedV1]))


def test_mistakes_with_names() -> None:
    registry = EventRegistry()
    registry.register_as("placed", PlacedV1)
    with pytest.raises(ConfigurationError, match="already registered as PlacedV1; both need a dotnet_type"):
        registry.register_as("placed", PlacedV2, dotnet_type="Shop.V2.Placed, Shop")
    registry.register_as("placed", PlacedV1, dotnet_type="Shop.V1.Placed, Shop")
    registry.register_as("placed", PlacedV1)
    for wrong in ("Shop.V1.Placed, Shop", None):
        with pytest.raises(ConfigurationError, match=r"belongs to one event type|both need a dotnet_type"):
            registry.register_as("placed", PlacedV2, dotnet_type=wrong)
    with pytest.raises(ConfigurationError, match="only one to each"):
        registry.register_as("placed", PlacedV1, dotnet_type="Shop.Other, Shop")
    assert not registry.has_shared_names
    registry.register_as("placed", PlacedV2, dotnet_type="Shop.V2.Placed, Shop")
    assert registry.has_shared_names
    assert registry.type_for("placed") is PlacedV1
    assert registry.type_for("renamed", "Shop.V2.Placed, Shop") is PlacedV2
    assert registry.aliases_of((PlacedV2,)) == ["placed"]


@pytest.mark.baseline(
    f"{GRAPH}.default_naming_style_is_classic",
    f"{GRAPH}.override_the_naming_style_3",
    f"{GRAPH}.register_event_types_and_retrieve",
    f"{GRAPH}.find_event_by_event_type_name",
    f"{GRAPH}.has_any_in_starting_state",
    f"{GRAPH}.has_any_is_true_with_any_events",
    f"{GRAPH}.archived_event_type_is_registered_by_default",
    f"{GRAPH}.generic_add_event_type_registers_the_same_mapping_as_the_type_overload",
)
def test_names() -> None:
    registry = EventRegistry()
    assert registry.types == [Archived]
    assert not registry.has_own_types
    registry.register(PlacedV1)
    assert registry.has_own_types
    assert registry.alias_for(PlacedV1) == "placed_v1"
    assert registry.type_for("placed_v1") is PlacedV1
    full = EventRegistry(lambda kind: f"{kind.__module__}.{kind.__qualname__}")
    assert full.alias_for(PlacedV1) == "tests.integration.test_event_types.PlacedV1"


@pytest.mark.baseline(
    f"{GRAPH}.use_mandatory_stream_type_declaration_is_false",
    f"{GRAPH}.archive_partitioning_is_off_by_default",
    f"{GRAPH}.enable_unique_index_on_event_id_is_false_by_default",
    f"{GRAPH}.stream_identity_is_guid_by_default",
    f"{GRAPH}.use_nullo_message_outbox_by_default",
)
def test_defaults() -> None:
    options = StoreOptions()
    assert not options.mandatory_stream_types
    assert not options.partition_archived_streams
    assert not options.unique_event_ids
    assert options.stream_identity is StreamIdentity.GUID
    assert options.message_outbox is None


# Events of all sorts


class Envelope[T](BaseModel):
    value: T
    user: UUID


class Created(BaseModel):
    id: UUID


class Changed(BaseModel):
    text: str
    data: JsonValue = None


@pytest.mark.baseline(
    f"{TYPES}.try_it_out",
    f"{TYPES}.try_to_save_then_load_events",
    f"{TYPES}.try_to_save_then_load_events_across_stores",
)
async def test_generic_events_and_json(new_store: NewStore) -> None:
    user = uuid4()
    first = Envelope[Created](value=Created(id=user), user=user)
    second = Envelope[Changed](value=Changed(text="a", data={"Value": [1, None]}), user=user)
    async with new_store() as store, store.lightweight_session() as session:
        stream = session.events.start_stream(None, first, second)
        await session.save_changes()
        assert [event.data for event in await session.events.fetch_stream(stream)] == [first, second]
    async with new_store() as other, other.query_session() as session:
        other.events.register(Envelope[Created], Envelope[Changed])
        assert [event.data for event in await session.events.fetch_stream(stream)] == [first, second]
        assert len(await session.events.query_all_raw_events().to_list()) == 2


@pytest.mark.baseline(
    f"{TYPES}.unknown_type_should_report_type_name",
    f"{TYPES}.unknown_alias_with_a_null_dotnet_type",
    f"{TYPES}.write_then_read_archived",
)
async def test_unknown_types(new_store: NewStore) -> None:
    async with new_store() as store, store.lightweight_session() as session:
        stream = session.events.start_stream(None, Archived(reason="Old"), Paid())
        await session.save_changes()
        table = psycopg.sql.Identifier(store.options.schema, "mt_events")
        session.queue_sql(t"update {table:i} set mt_dotnet_type = 'Marten.Events.Archived, Marten' where version = 1")
        await session.save_changes()
        [archived, _] = await session.events.fetch_stream(stream)
        assert archived.data == Archived(reason="Old")
        session.queue_sql(t"update {table:i} set type = 'rerouted' where version = 2")
        await session.save_changes()
        with pytest.raises(UnknownEventTypeError, match="rerouted"):
            await session.events.fetch_stream(stream)


class Renamed(BaseModel):
    name: str


class Details(BaseModel):
    id: UUID
    name: str = ""
    status: str = "Active"


class Simple(SingleStreamProjection[Details]):
    """Has no document any more once the stream is archived."""

    @override
    def evolve(self, details: Details | None, identity: UUID, event: Event[Renamed | Archived], /) -> Details | None:
        match event.data:
            case Renamed(name=name):
                return Details(id=identity, name=name)
            case _:
                return None


class ArchivedDetails(Details):
    pass


class Keeping(SingleStreamProjection[ArchivedDetails]):
    @override
    def evolve(
        self, details: ArchivedDetails | None, identity: UUID, event: Event[Renamed | Archived], /
    ) -> ArchivedDetails | None:
        match event.data:
            case Renamed(name=name):
                return ArchivedDetails(id=identity, name=name)
            case _:
                return details and details.model_copy(update={"status": "Archived"})


@pytest.mark.baseline(f"{TYPES}.reproduction")
async def test_projections_that_handle_archived(new_store: NewStore) -> None:
    async with new_store() as store, store.lightweight_session() as session:
        store.projections.add(Simple(), ProjectionLifecycle.INLINE)
        store.projections.add(Keeping(), ProjectionLifecycle.ASYNC)
        stream = session.events.start_stream(None, Renamed(name="some name"))
        await session.save_changes()
        for event in (Renamed(name="other name"), Archived(reason="Archived")):
            session.events.append(stream, event)
            await session.save_changes()
        await store.projection_daemon().catch_up()
        assert await session.load(Details, stream) is None


class Projection(EventProjection):
    """Has the name of its base classes."""

    @projects
    def on_paid(self, event: Event[Paid]) -> Details:
        assert isinstance(event.stream_id, UUID)
        return Details(id=event.stream_id)


@pytest.mark.baseline(f"{TYPES}.codegen_works")
async def test_a_projection_called_projection(new_store: NewStore) -> None:
    async with new_store() as store, store.lightweight_session() as session:
        store.projections.add(Projection(), ProjectionLifecycle.INLINE)
        stream = session.events.start_stream(None, Paid())
        await session.save_changes()
        assert await session.load(Details, stream) == Details(id=stream if isinstance(stream, UUID) else uuid4())


@pytest.mark.baseline(f"{TYPES}.same_store_typed_append_is_upcast_on_read")
async def test_an_old_type_that_is_still_written(new_store: NewStore) -> None:
    async with new_store() as store, store.lightweight_session() as session:
        store.events.upcast(PlacedV1, PlacedV2, lambda old: PlacedV2(total=old.total, currency="INR"))
        stream = session.events.start_stream(None, PlacedV1(total=2))
        await session.save_changes()
        [event] = await session.events.fetch_stream(stream)
        assert event.data == NEW


# Bulk inserts and the schema


def paid(count: int) -> list[NewStream]:
    return [NewStream(events=[Paid(), Paid()]) for _ in range(count)]


@pytest.mark.baseline(
    f"{BULK}.apply_the_schema_at_most_once_across_many_batches",
    f"{BULK}.apply_the_schema_at_most_once_across_many_batches_for_a_tenant",
    f"{BULK}.concurrent_batches_only_apply_the_schema_once",
    f"{BULK}.no_schema_apply_at_all_when_auto_create_is_none",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize("together", [False, True])
async def test_many_batches(
    new_store: NewStore, monkeypatch: pytest.MonkeyPatch, tenancy: TenancyStyle, *, together: bool
) -> None:
    checks, plan = 0, migration.plan

    async def counting(*args: Any, **settings: Any) -> object:  # noqa: ANN401
        nonlocal checks
        checks += 1
        return await plan(*args, **settings)

    monkeypatch.setattr(migration, "plan", counting)
    tenant = "red" if tenancy is TenancyStyle.CONJOINED else None
    for auto_create, expected in ((AutoCreate.CREATE_OR_UPDATE, 1), (AutoCreate.NONE, 0)):
        checks = 0
        async with new_store(tenancy=tenancy, auto_create=auto_create) as store:
            store.events.register(Paid)
            if together:
                await asyncio.gather(*(store.bulk_insert_streams(paid(2), tenant=tenant) for _ in range(5)))
            else:
                for _ in range(5):
                    await store.bulk_insert_streams(paid(2), tenant=tenant)
            assert checks == expected
            assert (await store.fetch_event_store_statistics()).event_count == (20 if expected else 40)


@pytest.mark.baseline(f"{BULK}.one_batch_cancelling_does_not_fail_a_concurrent_sibling_batch")
async def test_a_batch_that_is_cancelled(new_store: NewStore) -> None:
    for delay in (0, 0.001, 0.01, 0.03, 0.1):
        async with new_store(schema=f"cancelled_{uuid4().hex}") as store:
            first = asyncio.create_task(store.bulk_insert_streams(paid(2)))
            second = asyncio.create_task(store.bulk_insert_streams(paid(3)))
            await asyncio.sleep(delay)
            first.cancel()
            await asyncio.wait([first])
            assert await second == 6
            count = (await store.fetch_event_store_statistics()).event_count
            assert count == (6 if first.cancelled() else 10)


@pytest.mark.baseline(
    f"{BULK}.BulkInsertEventsAsync_writes_mt_streams_type_from_AggregateType",
    f"{BULK}.bulk_inserted_stream_with_AggregateType_supports_subsequent_Append_under_mandatory_stream_type_declaration",
)
async def test_the_type_of_streams(new_store: NewStore) -> None:
    async with new_store(mandatory_stream_types=True, tenancy=TenancyStyle.CONJOINED) as store:
        stream = uuid4()
        await store.bulk_insert_streams([NewStream(id=stream, events=[Paid()], aggregate=Sales)], tenant="red")
        async with store.lightweight_session(tenant="red") as session:
            state = await session.events.fetch_stream_state(stream)
            assert state is not None
            assert state.aggregate_type == "sales"
            session.events.append(stream, Paid())
            await session.save_changes()
            assert len(await session.events.fetch_stream(stream)) == 2


@pytest.mark.baseline(
    f"{BULK}.bulk_insert_cannot_reuse_the_id_of_an_archived_stream",
    f"{BULK}.streamed_bulk_import_claims_identity_for_active_and_archived_streams",
)
async def test_ids_of_archived_streams(new_store: NewStore) -> None:
    async with new_store(strict_stream_ids=True, partition_archived_streams=True) as store:
        async with store.lightweight_session() as session:
            stream = session.events.start_stream(None, Paid())
            await session.save_changes()
            session.events.archive_stream(stream)
            await session.save_changes()
        with pytest.raises(StreamAlreadyExistsError):
            await store.bulk_insert_streams([*paid(1), NewStream(id=stream, events=[Paid()])])
        assert (await store.fetch_event_store_statistics()).event_count == 1
        async with (
            new_store(schema=f"copy_{uuid4().hex}", strict_stream_ids=True, partition_archived_streams=True) as copy,
            store.query_session() as query,
        ):
            live = uuid4()
            await store.bulk_insert_streams([NewStream(id=live, events=[Paid()])])
            states = await query.events.query_stream_states().to_list()
            events = await query.events.query_all_raw_events().include_archived().to_list()
            copy.events.register(Paid)
            assert await copy.import_events(states, events) == 2
            for taken in (stream, live):
                async with copy.lightweight_session() as session:
                    session.events.start_stream(taken, Paid())
                    with pytest.raises(StreamAlreadyExistsError):
                        await session.save_changes()
