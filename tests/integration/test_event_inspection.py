"""Looking into an event store: pages of events, streams, descriptions, and rewriting what is stored."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamState,
    applies,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
SAMPLES = f"{EVENTS}.read_only_event_store_samples"
SEAM = f"{EVENTS}.rewriting_through_the_event_store_seam"
GROUPED = f"{EVENTS}.tag_grouped_projection_samples"


class Loaded(BaseModel):
    kind: str
    tonnes: int


class Unloaded(BaseModel):
    kind: str


class Warehouse(BaseModel):
    id: UUID
    crates: int = 0

    @applies
    def loaded(self, _: Loaded) -> None:
        self.crates += 1

    @applies
    def unloaded(self, _: Unloaded) -> None:
        self.crates -= 1


type OpenStore = Callable[..., Any]
type Query = Callable[[DocumentStore, str], list[tuple[Any, ...]]]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    schema = f"inspect_{uuid4().hex}"
    async with AsyncExitStack[Any]() as stack:

        async def create(**settings: object) -> DocumentStore:
            given = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            return await stack.enter_async_context(DocumentStore(conninfo, StoreOptions(**given)))  # type: ignore[arg-type]

        yield create


@pytest.fixture
def execute(conninfo: str) -> Query:
    def run(store: DocumentStore, query: str) -> list[tuple[Any, ...]]:
        with psycopg.connect(conninfo, autocommit=True) as connection:
            cursor = connection.execute(query.replace("{schema}", store.options.schema).encode())
            return cursor.fetchall() if cursor.description else []

    return run


async def append(store: DocumentStore, stream_id: StreamId, *events: BaseModel | NewEvent[Any]) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


@pytest.mark.baseline(f"{SAMPLES}.query_events_by_page", f"{SAMPLES}.query_with_linq")
async def test_searching_events_and_streams(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(event_metadata=True)
    e, s, yesterday = fields(Event), fields(StreamState), datetime.now(UTC) - timedelta(days=1)
    crates = [Loaded(kind="Coal", tonnes=100), Loaded(kind="Ore", tonnes=5), Unloaded(kind="Coal")]
    busy = uuid4()
    async with store.lightweight_session() as session:
        session.metadata.correlation_id = "import-1"
        session.events.start_stream(busy, *crates, aggregate=Warehouse)
        await session.save_changes()
    await append(store, uuid4(), Loaded(kind="Grain", tonnes=200))
    async with store.query_session() as query:
        found = query.events.query_all_raw_events().where(
            e.type_name.in_(["loaded", "unloaded"]), e.correlation_id == "import-1", e.timestamp > yesterday
        )
        page = await found.order_by(e.sequence).to_page(1, 2)
        assert ([event.data for event in page.items], page.total) == (crates[:2], 3)
        streams = query.events.query_stream_states().where(s.aggregate_type == Warehouse, ~s.is_archived, s.version > 1)
        assert [state.id for state in await streams.order_by(s.version.desc()).limit(20).to_list()] == [busy]
        big = query.events.query_raw_event_data_only(Loaded).where(fields(Loaded).tonnes >= 100)
        assert {crate.kind for crate in await big.to_list()} == {"Coal", "Grain"}


@pytest.mark.baseline(
    f"{EVENTS}.projection_floor_storage.a_database_without_the_floor_table_reports_no_floor_instead_of_failing"
)
async def test_a_database_without_floors(open_store: OpenStore, execute: Query) -> None:
    store: DocumentStore = await open_store()
    store.projections.snapshot(Warehouse, SnapshotLifecycle.ASYNC)
    await append(store, uuid4(), Loaded(kind="Coal", tonnes=1))
    execute(store, "drop table {schema}.mt_event_projection_floors")
    assert await store.fetch_projection_floor(Warehouse) is None


@pytest.mark.baseline(
    f"{EVENTS}.quick_append_end_to_end_with_server_timestamps.make_sure_the_migration_is_end_to_end",
    f"{EVENTS}.Bug_4765_quick_occ_no_sequence_gap.quick_append_function_is_idempotent_with_expected_version",
)
async def test_applying_the_schema_twice(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    store.events.register(Loaded)
    assert await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()
    assert not await store.storage.apply_all_configured_changes_to_database()


class LabelledBefore(BaseModel):
    text: str


class Labelled(BaseModel):
    label: str


class Weighed(BaseModel):
    kilos: int


@pytest.mark.baseline(
    f"{SEAM}.a_definition_that_names_an_old_alias_selects_every_name_its_type_is_stored_under",
    f"{SEAM}.a_stored_name_no_type_answers_to_is_read_and_left_alone",
)
async def test_rewriting(open_store: OpenStore, execute: Query) -> None:
    before: DocumentStore = await open_store()
    old, current, retired = uuid4(), uuid4(), uuid4()
    await append(before, old, LabelledBefore(text="old"))
    await append(before, retired, Weighed(kilos=10))
    execute(before, "update {schema}.mt_events set type = 'gone', mt_dotnet_type = 'Gone, Gone' where type = 'weighed'")

    store: DocumentStore = await open_store()
    store.events.upcast(LabelledBefore, Labelled, lambda event: Labelled(label=event.text))
    await append(store, current, Labelled(label="new"))
    progress = await store.rewrite_stored_events(Labelled)
    assert (progress.visited, progress.rewritten, progress.completed) == (2, 1, True)
    async with store.query_session() as query:
        assert [event.data for event in await query.events.fetch_stream(old)] == [Labelled(label="old")]
        assert [event.data for event in await query.events.fetch_stream(current)] == [Labelled(label="new")]
    everything = await store.rewrite_stored_events(BaseModel)
    assert (everything.visited, everything.unknown_types, everything.rewritten) == (3, 1, 0)
    assert everything.completed
    assert execute(store, "select type from {schema}.mt_events order by seq_id") == [
        ("labelled",),
        ("gone",),
        ("labelled",),
    ]


class Account(RootModel[UUID], frozen=True):
    pass


class Charged(BaseModel):
    account: UUID
    amount: int


class Balance(BaseModel):
    id: Account
    amount: int = 0


class OtherBalance(BaseModel):
    id: UUID
    amount: int = 0


class Balances(MultiStreamProjection[Balance]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(Account)

    @applies
    def charged(self, event: Charged, balance: Balance) -> None:
        balance.amount -= event.amount


class OtherBalances(MultiStreamProjection[OtherBalance]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Charged, lambda event: event.account)

    @applies
    def charged(self, event: Charged, balance: OtherBalance) -> None:
        balance.amount -= event.amount


@pytest.mark.baseline(
    f"{GROUPED}.describe_shows_how_each_projection_finds_one_identity",
)
async def test_documents_by_tag(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    store.events.register_tag(Account)
    store.projections.add(Balances(), ProjectionLifecycle.ASYNC)
    store.projections.add(OtherBalances(), ProjectionLifecycle.ASYNC)
    store.events.tag_with(Charged, lambda event: Account(event.account))
    mine, other = uuid4(), uuid4()
    await append(store, uuid4(), Charged(account=mine, amount=5))
    await append(store, uuid4(), NewEvent(Charged(account=mine, amount=10), tags=[Account(other)]))
    await store.projection_daemon().catch_up()
    async with store.query_session() as query:
        found = {each.id.root: each.amount for each in await query.query(Balance).to_list()}
        by_body = {each.id: each.amount for each in await query.query(OtherBalance).to_list()}
    # In .NET, where the event is built first, the tag would be added to that of the rule. See `tag_with`.
    assert found == {mine: -5, other: -10}
    assert by_body == {mine: -15}
    access = {each.name: each.identity_access for each in (await store.describe_event_store()).projections}
    assert {name: value.name for name, value in access.items() if value} == {
        "Balance": "TAG",
        "OtherBalance": "SCAN_ONLY",
    }


class FolioCode(RootModel[str], frozen=True):
    pass


@pytest.mark.baseline(
    f"{EVENTS}.stream_identity_tags.a_string_stream_identity_on_a_guid_store_is_refused_when_the_store_is_built"
)
async def test_a_tag_of_another_type_than_streams(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    with pytest.raises(ConfigurationError, match="FolioCode"):  # noqa: PT012
        store.events.register_tag(FolioCode, stream_identity=True)
        await append(store, uuid4(), Loaded(kind="Coal", tonnes=1))
