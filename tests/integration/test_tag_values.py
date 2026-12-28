"""Tags of every type are found by exactly their value, in both kinds of storage."""

from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import AutoCreate, DocumentStore, Int64, NewEvent, StoreOptions, TagQuery, TagStorage
from tests.database import MartenDatabases

VALUES = "EventSourcingTests.hstore_tag_value_types_tests"


class Text(RootModel[str]):
    pass


class Key(RootModel[UUID]):
    pass


class Number(RootModel[int]):
    pass


class Large(RootModel[Int64]):
    pass


class Happened(BaseModel):
    label: str


ONE, OTHER = uuid4(), uuid4()


@pytest.fixture
def store(marten_databases: MartenDatabases, tag_storage: TagStorage) -> DocumentStore:
    options = StoreOptions(
        schema=f"tag_values_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tag_storage=tag_storage
    )
    store = DocumentStore(marten_databases.empty(), options)
    for tag_type in (Text, Key, Number, Large):
        store.events.register_tag(tag_type)
    return store


@pytest.fixture(params=TagStorage)
def tag_storage(request: pytest.FixtureRequest) -> TagStorage:
    assert isinstance(request.param, TagStorage)
    return request.param


@pytest.mark.baseline(
    f"{VALUES}.string_tag_round_trips",
    f"{VALUES}.string_tag_preserves_case_sensitivity",
    f"{VALUES}.guid_tag_round_trips",
    f"{VALUES}.int_tag_round_trips",
    f"{VALUES}.int_tag_negative_value_round_trips",
    f"{VALUES}.long_tag_round_trips",
    f"{VALUES}.short_tag_round_trips",
)
@pytest.mark.parametrize(
    ("hit", "miss"),
    [
        (Text("north"), Text("south")),
        (Text("Foo"), Text("foo")),
        (Text('it\'s "a" => b, \\c'), Text("it's")),
        (Text("ಮೈಸೂರು"), Text("ಮೈಸೂರ")),
        (Key(ONE), Key(OTHER)),
        (Number(7), Number(8)),
        (Number(-(2**31)), Number(2**31 - 1)),
        (Large(2**63 - 1), Large(2**63 - 2)),
        (Number(2**15 - 1), Number(-(2**15))),
    ],
)
async def test_finds_exactly_the_value(store: DocumentStore, hit: RootModel[Any], miss: RootModel[Any]) -> None:
    async with store, store.lightweight_session() as session:
        session.events.append(uuid4(), NewEvent(Happened(label="e1"), tags=[hit]))
        await session.save_changes()
        [event] = await session.events.query_by_tags(TagQuery(hit), include_tags=True)
        assert list(event.tags or ()) == [hit]
        assert await session.events.query_by_tags(TagQuery(miss)) == []


@pytest.mark.baseline(f"{VALUES}.mixed_tag_types_in_single_or_query", f"{VALUES}.events_exist_async_across_tag_types")
async def test_one_event_with_a_tag_of_each_type(store: DocumentStore) -> None:
    tags: list[RootModel[Any]] = [Text("a"), Key(ONE), Number(7), Large(2**40)]
    async with store, store.lightweight_session() as session:
        session.events.append(uuid4(), NewEvent(Happened(label="mixed"), tags=tags))
        await session.save_changes()
        assert len(await session.events.query_by_tags(TagQuery(*tags))) == 1
        for tag in tags:
            assert len(await session.events.query_by_tags(TagQuery(tag))) == 1
            assert await session.events.events_exist(TagQuery(tag))
        others: list[RootModel[Any]] = [Text("nope"), Key(OTHER), Number(8), Large(8)]
        for missing in others:
            assert not await session.events.events_exist(TagQuery(missing))
        assert await session.events.events_exist(TagQuery(Text("nope"), Number(7)))
