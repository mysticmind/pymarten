"""What is registered with an event store, what follows from that, and what projections bring along."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    projects,
)
from pymarten.errors import SchemaMismatchError, StreamId
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
EXTRA = f"{EVENTS}.include_extra_schema_objects_from_projections"
VERSIONS = f"{EVENTS}.blue_green_deployment_of_aggregates"
RULES = f"{EVENTS}.aggregation_projection_validation_rules"
ORDER = f"{EVENTS}.fetch_async_plan_orders_events"
PUBLISHED = f"{EVENTS}.Bug_5192_event_projection_with_injected_dependencies"
REGISTERED = f"{EVENTS}.when_registering_a_custom_projection_type"
CLOSED = f"{EVENTS}.closed_shape_event_storage_regressions"


class NameAdded(BaseModel):
    name: str


class Changed(BaseModel):
    number: int


class Widget(BaseModel):
    id: UUID
    steps: list[int] = []

    @applies
    def changed(self, event: Changed) -> None:
        self.steps.append(event.number)


type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"rules_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(**settings: object) -> DocumentStore:
            return await stack.enter_async_context(DocumentStore(conninfo, options(**settings)))

        yield create


async def append(store: DocumentStore, stream_id: StreamId, *events: BaseModel | NewEvent[Any]) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


def rows(conninfo: str, query: str) -> list[tuple[Any, ...]]:
    with psycopg.connect(conninfo, autocommit=True) as connection:
        cursor = connection.execute(query.encode())
        return cursor.fetchall() if cursor.description else []


class Naming(EventProjection):
    """Has a table, a function and SQL of its own."""

    schema_objects = (
        sa.Table(
            "names", sa.MetaData(), sa.Column("name", sa.String, primary_key=True), sa.Column("count", sa.Integer)
        ),
        """create or replace function {schema}.add_name(added varchar) returns void language sql as $$
            insert into {schema}.names (name, count) values (added, 1)
            on conflict (name) do update set count = names.count + 1
        $$""",
    )

    def __init__(self, schema: str) -> None:
        self.schema = schema

    @projects
    async def added(self, event: NameAdded, session: DocumentSession) -> None:
        session.queue_sql(t"select {self.schema:i}.add_name({event.name})")


@pytest.mark.baseline(
    f"{EXTRA}.build_feature_adds_the_table",
    f"{EXTRA}.has_the_additional_table_in_events_schema_feature",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
@pytest.mark.parametrize("beforehand", [False, True])
async def test_objects_of_a_projection(conninfo: str, lifecycle: ProjectionLifecycle, *, beforehand: bool) -> None:
    async with DocumentStore(conninfo, settings := options()) as store:
        store.projections.add(Naming(settings.schema), lifecycle)
        if beforehand:
            with pytest.raises(SchemaMismatchError):
                await store.storage.assert_database_matches_configuration()
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
        await append(store, uuid4(), NameAdded(name="Ada"), NameAdded(name="Grace"), NameAdded(name="Ada"))
        await store.projection_daemon().catch_up()
        assert rows(conninfo, f"select * from {settings.schema}.names order by 1") == [("Ada", 2), ("Grace", 1)]  # noqa: S608


@pytest.mark.baseline(
    f"{VERSIONS}.apply_the_version_suffix_to_table_alias_of_versioned_aggregate",
    f"{VERSIONS}.apply_the_version_suffix_to_table_alias_when_version_attribute_is_on_snapshot_itself",
    f"{VERSIONS}.apply_the_version_suffix_when_document_alias_is_set_via_fluent_api",
)
def test_tables_of_versions() -> None:
    class Second(SingleStreamProjection[Widget]):
        version = 2

        @applies
        def changed(self, event: Changed, widget: Widget) -> None:
            widget.steps.append(event.number)

    class Other(Widget):
        pass

    class Named(Widget):
        pass

    store = DocumentStore("", options())
    store.projections.add(Second(), ProjectionLifecycle.ASYNC)
    store.projections.snapshot(Other, SnapshotLifecycle.ASYNC, version=3)
    store.projections.snapshot(Named, SnapshotLifecycle.ASYNC, version=2)
    store.documents.register(Named, alias="custom")
    tables = {each.model: each.table for each in store.describe_documents()}
    assert {model: tables[model] for model in (Widget, Other, Named)} == {
        Widget: "mt_doc_widget_2",
        Other: "mt_doc_other_3",
        Named: "mt_doc_custom_2",
    }


@pytest.mark.baseline(f"{RULES}.if_the_aggregate_is_multi_tenanted_but_the_events_are_not")
async def test_tenants_of_documents_but_not_of_events(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    with pytest.raises(ConfigurationError):  # noqa: PT012
        store.projections.snapshot(Widget, SnapshotLifecycle.INLINE)
        store.documents.register(Widget, tenancy=TenancyStyle.CONJOINED)
        await append(store, uuid4(), Changed(number=1))


@pytest.mark.baseline(
    f"{ORDER}.cache_hit_applies_delta_events_in_sequence_order_when_heap_order_differs",
    f"{ORDER}.fetch_for_writing_applies_events_in_sequence_order_when_heap_order_differs",
)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.ASYNC])
@pytest.mark.parametrize("cached", [False, True])
async def test_events_are_applied_in_order(
    open_store: OpenStore, conninfo: str, lifecycle: SnapshotLifecycle | None, *, cached: bool
) -> None:
    store: DocumentStore = await open_store()
    if lifecycle:
        store.projections.snapshot(Widget, lifecycle)
    if cached:
        store.events.cache_for_writing(Widget)
    await append(store, stream_id := uuid4(), Changed(number=1))
    if cached:
        async with store.lightweight_session() as session:
            await session.events.fetch_for_writing(Widget, stream_id)
    await append(store, stream_id, Changed(number=2), Changed(number=3))
    # An update moves the row to the end of the table.
    table = f"{store.options.schema}.mt_events"
    rows(conninfo, f"update {table} set headers = null where version = 2")  # noqa: S608
    assert rows(conninfo, f"select version from {table} order by ctid") == [(1,), (3,), (2,)]  # noqa: S608
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Widget, stream_id)
        assert stream.aggregate == Widget(id=stream_id, steps=[1, 2, 3])


class Thing(BaseModel):
    id: UUID


class OtherThing(Thing):
    pass


class Publishing(EventProjection):
    """Gets something from whoever makes it."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix

    @property
    def name(self) -> str:
        return f"{self.prefix}Publishing"

    @projects
    def changed(self, event: Event[Changed]) -> Thing:
        return Thing(id=event.id)

    @projects
    def named(self, event: Event[NameAdded]) -> OtherThing:
        return OtherThing(id=event.id)


@pytest.mark.baseline(
    f"{PUBLISHED}.published_types_are_registered_on_a_container_built_projection",
    f"{PUBLISHED}.published_types_are_registered_on_a_projection_with_a_primary_constructor",
    f"{PUBLISHED}.the_store_provisions_storage_for_the_discovered_published_types",
    f"{REGISTERED}.can_customize_the_projection_lifecycle",
    f"{REGISTERED}.can_customize_the_projection_name",
)
async def test_what_a_projection_stores(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    store.projections.add(Publishing("New"), ProjectionLifecycle.ASYNC)
    [usage] = (await store.describe_event_store()).projections
    assert (usage.name, usage.lifecycle) == ("NewPublishing", ProjectionLifecycle.ASYNC)
    assert set(usage.publishes) == {Thing, OtherThing}
    await store.storage.apply_all_configured_changes_to_database()
    assert {Thing, OtherThing} <= {each.model for each in store.describe_documents()}


class InvoiceId(RootModel[UUID], frozen=True):
    pass


class LineId(RootModel[UUID], frozen=True):
    pass


class TermId(RootModel[UUID], frozen=True):
    pass


class InvoiceEvent(BaseModel):
    invoice: UUID


class Raised(InvoiceEvent):
    amount: int


class LineInvoiced(InvoiceEvent):
    line: UUID


@pytest.mark.baseline(
    f"{EVENTS}.declarative_event_tag_rules.a_typed_rule_tags_the_event_and_reports_its_tag_type",
    f"{CLOSED}.hstore_tags_round_trip_under_closed_shape_flag",
    f"{CLOSED}.hstore_tags_round_trip_with_quick_append_mode",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_rules_for_tags(open_store: OpenStore, storage: TagStorage) -> None:
    store: DocumentStore = await open_store(tag_storage=storage)
    for tag_type in (InvoiceId, LineId, TermId):
        store.events.register_tag(tag_type)
    store.events.tag_with(InvoiceEvent, lambda event: InvoiceId(event.invoice))
    store.events.tag_with(LineInvoiced, lambda event: LineId(event.line))
    store.events.tag_with(Raised, lambda event: TermId(event.invoice) if event.amount else None)
    free, paid, line = uuid4(), uuid4(), uuid4()
    await append(
        store,
        uuid4(),
        *(Raised(invoice=free, amount=0), Raised(invoice=paid, amount=5), LineInvoiced(invoice=paid, line=line)),
    )

    async def found(tag: RootModel[UUID]) -> list[int]:
        async with store.query_session() as query:
            return [event.version for event in await query.events.query_by_tags(TagQuery(tag))]

    assert [await found(InvoiceId(free)), await found(InvoiceId(paid))] == [[1], [2, 3]]
    assert [await found(TermId(free)), await found(TermId(paid)), await found(LineId(line))] == [[], [2], [3]]
    async with store.query_session() as query:
        [event] = await query.events.query_by_tags(TagQuery(LineId(line)), include_tags=True)
        assert set(event.tags or ()) == {InvoiceId(paid), LineId(line)}
