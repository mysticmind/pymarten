"""Names that .NET has given to events, kinds of failures, and the simplest projections."""

from collections.abc import AsyncIterator
from dataclasses import FrozenInstanceError
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import Column, MetaData, Table, Text, Uuid

from pymarten import (
    Archived,
    AutoCreate,
    DocumentStore,
    FlatTableProjection,
    ProjectionLifecycle,
    SerializationError,
    SingleStreamProjection,
    StoreOptions,
    applies,
)
from pymarten.errors import UnknownEventTypeError
from pymarten.events.progress import _categorize
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
FAILURES = "CoreTests.EventFailureContextTests"


class MembersJoined(BaseModel):
    name: str


class Site(BaseModel):
    id: UUID
    name: str = ""


class Sites(SingleStreamProjection[Site]):
    @applies
    def joined(self, event: MembersJoined, site: Site) -> None:
        site.name = event.name


class SiteRows(FlatTableProjection):
    table = Table("site_rows", MetaData(), Column("id", Uuid, primary_key=True), Column("name", Text))

    def __init__(self) -> None:
        super().__init__()
        self.project(MembersJoined).map("name")


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"names_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


@pytest.mark.baseline(
    f"{EVENTS}.EventMappingTests.event_name_for_event_type",
    "CoreTests.read_only_view_of_store_options_on_document_store.have_the_readonly_options",
)
def test_what_a_store_tells_before_it_is_open() -> None:
    store = DocumentStore("", StoreOptions(schema="read_only"))
    assert store.events.alias_for(MembersJoined) == "members_joined"
    assert store.options.schema == "read_only"
    with pytest.raises(FrozenInstanceError):
        store.options.schema = "other"  # type: ignore[misc]


@pytest.mark.baseline(f"{EVENTS}.EventGraphTests.get_backwards_compatible_name_for_archived")
async def test_reads_archived_under_its_earlier_name(store: DocumentStore) -> None:
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, MembersJoined(name="ann"), Archived(reason="done"))
        await session.save_changes()
        session.queue_sql(
            t"update {store.options.schema:i}.mt_events set mt_dotnet_type = 'Marten.Events.Archived, Marten'"
            t" where type = 'archived'"
        )
        await session.save_changes()
        assert [event.data for event in await session.events.fetch_stream(stream)] == [
            MembersJoined(name="ann"),
            Archived(reason="done"),
        ]


@pytest.mark.baseline(
    f"{EVENTS}.event_type_regressions.TestAggregation",
    f"{EVENTS}.flat_table_projection_with_stream_id_identifier_end_to_end.try_compilation",
)
async def test_one_event_for_two_inline_projections(store: DocumentStore) -> None:
    store.projections.add(Sites(), ProjectionLifecycle.INLINE)
    store.projections.add(SiteRows(), ProjectionLifecycle.INLINE)
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, MembersJoined(name="one"))
        await session.save_changes()
        assert await session.load(Site, stream) == Site(id=stream, name="one")
        assert await session.query_rows(str, t"select name from {store.options.schema:i}.site_rows") == ["one"]


@pytest.mark.baseline(
    f"{FAILURES}.unknown_event_type_is_a_separate_category_from_serialization",
)
def test_kinds_of_failures() -> None:
    unknown = UnknownEventTypeError("trip_started")
    assert _categorize(unknown) == "UnknownEventType"
    assert unknown.type_name == "trip_started"
    assert _categorize(SerializationError("no")) != "UnknownEventType"
