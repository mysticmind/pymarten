"""Documents together with the events and streams that they belong to."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel
from sqlalchemy import func

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    NewEvent,
    StoreOptions,
    StreamState,
    TenancyStyle,
    fields,
    has_tag,
)
from tests.database import MartenDatabases

FIXES = "LinqTests.ordering_regressions"


class Place(RootModel[str], frozen=True):
    pass


class Item(BaseModel):
    id: UUID
    code: str
    parent: UUID | None = None


class Touched(BaseModel):
    item: UUID
    by: str
    count: int = 0


class Moved(BaseModel):
    to: Place


ROOT, FIRST, SECOND = ITEMS = [
    Item(id=uuid4(), code="17"),
    Item(id=uuid4(), code="1700"),
    Item(id=uuid4(), code="1800"),
]
i, t, e, s = fields(Item), fields(Touched), fields(Event), fields(StreamState)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.new(None), StoreOptions(auto_create=AutoCreate.ALL)) as store:
        store.events.register_tag(Place)
        async with store.lightweight_session() as session:
            session.store(*ITEMS)
            session.events.start_stream(FIRST.id, Touched(item=FIRST.id, by="Ann", count=1), Moved(to=Place("shelf")))
            session.events.start_stream(SECOND.id, Touched(item=FIRST.id, by="Bo", count=2))
            session.events.start_stream(uuid4(), Touched(item=uuid4(), by="Cid"))
            await session.save_changes()
        yield store


@pytest.mark.baseline(f"{FIXES}.join_to_raw_event_data_keyed_on_an_event_member")
async def test_data_of_events(store: DocumentStore) -> None:
    async with store.query_session() as session:
        touched = session.events.query_raw_event_data_only(Touched)
        query = session.query(Item).join(touched, t.item == i.id).order_by(t.by)
        assert await query.select(i.code, t.by).to_list() == [("1700", "Ann"), ("1700", "Bo")]
        assert await query.select(i, t).first() == (FIRST, Touched(item=FIRST.id, by="Ann", count=1))
        assert await query.where(t.count > 1).select(t.by).to_list() == ["Bo"]
        assert await query.count() == 2
        assert await query.select(i.code, e.sequence, e.version).to_list() == [("1700", 1, 1), ("1700", 3, 1)]
        assert await query.sum(t.count) == 3


async def test_conditions_of_the_events(store: DocumentStore) -> None:
    async with store.query_session() as session:
        by_bo = session.events.query_raw_event_data_only(Touched).where(t.by == "Bo")
        inner = session.query(Item).join(by_bo, t.item == i.id)
        assert await inner.select(i.code).to_list() == ["1700"]
        # They limit what is joined, not which documents are found.
        outer = session.query(Item).outer_join(by_bo, t.item == i.id).order_by(i.code)
        assert await outer.select(i.code, t.by, t.count).to_list() == [
            ("17", None, None),
            ("1700", "Bo", 2),
            ("1800", None, None),
        ]
        assert await outer.select(t).to_list() == [None, Touched(item=FIRST.id, by="Bo", count=2), None]


@pytest.mark.baseline(f"{FIXES}.join_to_raw_events_keyed_on_a_column")
async def test_events_of_the_same_stream(store: DocumentStore) -> None:
    async with store.query_session() as session:
        events = session.events.query_all_raw_events()
        query = session.query(Item).join(events, e.stream_id == i.id).order_by(e.sequence)
        rows = await query.select(i.code, e.type_name).to_list()
        assert rows == [("1700", "touched"), ("1700", "moved"), ("1800", "touched")]
        moved = session.query(Item).join(events.of_types(Moved), e.stream_id == i.id)
        assert await moved.select(i.code).to_list() == ["1700"]
        counts = session.query(Item).outer_join(events, e.stream_id == i.id).group_by(i.code).order_by(i.code)
        assert await counts.select(i.code, func.count(e.id)).to_list() == [("17", 0), ("1700", 2), ("1800", 1)]


async def test_streams(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.events.archive_stream(SECOND.id)
        await session.save_changes()
        query = session.query(Item).outer_join(session.events.query_stream_states(), s.id == i.id).order_by(i.code)
        assert await query.select(i.code, s.version).to_list() == [("17", None), ("1700", 2), ("1800", 1)]
        # Archived events are left out, as in any query for events.
        events = session.events.query_all_raw_events()
        both = query.join(events, e.stream_id == s.id).select(i.code).distinct()
        assert await both.to_list() == ["1700"]
        everything = query.join(events.include_archived(), e.stream_id == s.id).select(i.code).distinct()
        assert set(await everything.to_list()) == {"1700", "1800"}


async def test_tags(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.events.append(ROOT.id, NewEvent(Moved(to=Place("box")), tags=[Place("box")]))
        await session.save_changes()
        tagged = session.events.query_all_raw_events().where(has_tag(Place("box")))
        assert await session.query(Item).join(tagged, e.stream_id == i.id).select(i.code).to_list() == ["17"]


async def test_a_page_and_other_documents(store: DocumentStore) -> None:
    parent = fields(Item, alias="parent")
    async with store.lightweight_session() as session:
        session.store(Item(id=SECOND.id, code="1800", parent=FIRST.id))
        await session.save_changes()
        touched = session.events.query_raw_event_data_only(Touched)
        query = session.query(Item).join(parent, parent.id == i.parent).join(touched, t.item == parent.id)
        assert await query.order_by(t.by).select(i.code, parent.code, t.by).to_list() == [
            ("1800", "1700", "Ann"),
            ("1800", "1700", "Bo"),
        ]
        page = session.query(Item).order_by(i.code).offset(1).limit(1).from_self()
        assert await page.join(touched, t.item == i.id).order_by(t.by).select(t.by).to_list() == ["Ann", "Bo"]


@pytest.mark.parametrize("documents_too", [False, True])
async def test_tenants(marten_databases: MartenDatabases, documents_too: bool) -> None:
    options = StoreOptions(auto_create=AutoCreate.ALL, tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.new(None), options) as store:
        store.documents.register(Item, tenancy=TenancyStyle.CONJOINED if documents_too else TenancyStyle.SINGLE)
        for tenant in "a", "b":
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(FIRST)
                session.events.start_stream(FIRST.id, Touched(item=FIRST.id, by=tenant))
                await session.save_changes()

        async with store.query_session(tenant="a") as session:
            touched = session.events.query_raw_event_data_only(Touched)
            query = session.query(Item)
            assert await query.join(touched, t.item == i.id).select(t.by).to_list() == ["a"]
            everywhere = touched.for_all_tenants()
            if documents_too:
                rows = query.for_all_tenants().join(touched, t.item == i.id).order_by(t.by)
                assert await rows.select(t.by).to_list() == ["a", "b"]
                with pytest.raises(ConfigurationError, match="choose the tenants of the documents"):
                    await query.join(everywhere, t.item == i.id).to_list()
            else:
                rows = query.join(everywhere, t.item == i.id).order_by(t.by)
                assert await rows.select(t.by).to_list() == ["a", "b"]


async def test_what_cannot_be_joined(store: DocumentStore) -> None:
    async with store.query_session() as session:
        touched, query = session.events.query_raw_event_data_only(Touched), session.query(Item)
        with pytest.raises(ConfigurationError, match="needs a condition"):
            query.join(touched)
        with pytest.raises(ConfigurationError, match="needs a document type"):
            query.join(session.query(Item), i.id == i.parent)  # type: ignore[arg-type]
        with pytest.raises(ConfigurationError, match="Touched is in this query already"):
            query.join(touched, t.item == i.id).join(touched, t.item == i.id)

        changed: list[Any] = [touched.limit(1), touched.order_by(t.by), touched.select(t.by)]
        for other in changed:
            with pytest.raises(ConfigurationError, match="can only have conditions"):
                await query.join(other, t.item == i.id).to_list()
        both = query.join(touched, t.item == i.id).join(session.events.query_all_raw_events(), e.stream_id == i.id)
        with pytest.raises(ConfigurationError, match="joins several that have fields of Event"):
            await both.to_list()
        with pytest.raises(ConfigurationError, match="cannot use a field of Event"):
            await query.where(e.version == 1).to_list()


async def test_whole_events_among_selected_values(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.events.query_raw_event_data_only(Touched).order_by(e.sequence).limit(1)
        assert await query.select(t).to_list() == [Touched(item=FIRST.id, by="Ann", count=1)]
        assert await query.select(e.version, t).to_list() == [(1, Touched(item=FIRST.id, by="Ann", count=1))]
