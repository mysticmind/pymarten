"""Whole queries in SQL, with documents, JSON and values in the result."""

from collections.abc import AsyncIterator
from contextlib import aclosing
from enum import Enum
from uuid import uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import AutoCreate, Casing, Concurrency, ConfigurationError, DocumentStore, JsonOptions, StoreOptions
from tests.database import MartenDatabases

TESTS = "DocumentDbTests.advanced_sql_query"


class Player(BaseModel):
    id: int
    name: str
    version: int = 0


class Details(BaseModel):
    id: int
    detail: str


class Summary(BaseModel):
    how_many: int
    names: list[str]


class Level(Enum):
    LOW = 1
    HIGH = 2


class Score(RootModel[int], frozen=True):
    pass


@pytest.fixture(params=Casing)
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"rows_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(casing=request.param),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Player, concurrency=Concurrency.REVISIONS, duplicated=["name"])
        async with store.lightweight_session() as session:
            session.store(Player(id=1, name="Max"), Player(id=2, name="Michael"), Player(id=3, name="Anne"))
            session.store(Details(id=2, detail="plays chess"), Details(id=3, detail="hates soap operas"))
            await session.save_changes()
        yield store


@pytest.mark.baseline(
    f"{TESTS}.can_query_scalar",
    f"{TESTS}.can_query_multiple_scalars",
    f"{TESTS}.can_query_with_parameters",
)
async def test_values(store: DocumentStore) -> None:
    async with store.query_session() as session:
        assert await session.query_rows(str, t"select name from {Player} where id = {1}") == ["Max"]
        assert await session.query_rows((int, str, bool), t"select 5, {'foo'}::text, true") == [(5, "foo", True)]
        assert await session.query_rows((Level, Score), t"select 2, 7") == [(Level.HIGH, Score(7))]
        assert await session.query_rows((int | None,), t"select null::int") == [(None,)]


@pytest.mark.baseline(f"{TESTS}.can_query_non_document_classes_from_json")
async def test_json(store: DocumentStore) -> None:
    names = {Casing.CAMEL: ("howMany", "names"), Casing.SNAKE: ("how_many", "names")}.get(
        store.options.json.casing, ("HowMany", "Names")
    )
    query = t"""
        select jsonb_build_object({names[0]}::text, count(*), {names[1]}::text, jsonb_agg(name order by id)),
            json_agg(id order by id)
        from {Player}
    """
    async with store.query_session() as session:
        assert await session.query_rows((Summary, list[int]), query) == [
            (Summary(how_many=3, names=["Max", "Michael", "Anne"]), [1, 2, 3])
        ]


@pytest.mark.baseline(
    f"{TESTS}.can_query_documents",
    f"{TESTS}.can_query_documents_and_will_set_metadata_on_result_documents",
    f"{TESTS}.can_query_multiple_documents_and_scalar",
)
async def test_documents(store: DocumentStore) -> None:
    async with store.identity_session() as session:
        anne = await session.load(Player, 3)
        found = await session.query_rows(Player, t"select {Player:p} from {Player} p order by p.name")
        assert [player.name for player in found] == ["Anne", "Max", "Michael"]
        assert found[0] is anne
        assert found[0].version == 1
        rows = await session.query_rows(
            (Player, Details, int),
            t"""
            select {Player:a}, {Details:b}, count(*) over ()
            from {Player} a left join {Details} b on a.id = b.id order by a.id limit {2}
            """,
        )
        assert rows == [
            (Player(id=1, name="Max", version=1), None, 3),
            (Player(id=2, name="Michael", version=1), Details(id=2, detail="plays chess"), 3),
        ]


async def test_wrong_types(store: DocumentStore) -> None:
    async with store.query_session() as session:
        with pytest.raises(ConfigurationError, match="returns 2 columns, but its types need 1"):
            await session.query_rows(int, t"select 1, 2")
        with pytest.raises(ConfigurationError, match="Player is selected, but not at its place"):
            await session.query_rows((int, Details), t"select 1, {Player:p} from {Player} p")


@pytest.mark.baseline(
    f"{TESTS}.can_async_stream_multiple_documents_and_scalar",
    "DocumentDbTests.querying_regressions.can_stream_bytea_scalar",
)
async def test_streams(store: DocumentStore) -> None:
    query = t"""
        select {Player:p}, {Details:d}, count(*) over () from {Player} p left join {Details} d on d.id = p.id
        where p.id > {1} order by p.name
    """
    anne, michael = Player(id=3, name="Anne", version=1), Player(id=2, name="Michael", version=1)
    expected = [(anne, Details(id=3, detail="hates soap operas"), 2), (michael, Details(id=2, detail="plays chess"), 2)]
    async with store.query_session() as session:
        for size in (1, 2, 1000):
            assert [row async for row in session.stream_rows((Player, Details, int), query, size)] == expected
        assert [row async for row in session.stream_rows(bytes, t"select {b'a\0b'}::bytea")] == [b"a\0b"]
        assert [row async for row in session.stream_rows(int, t"select 1 where false")] == []


async def test_streams_read_as_much_as_they_need(store: DocumentStore) -> None:
    schema = store.options.schema
    async with store.lightweight_session() as session:
        session.queue_sql(t"create sequence {schema:i}.reads")
        await session.save_changes()
    async with store.query_session() as session:
        counted = t"select nextval({f'{schema}.reads'}::regclass) from generate_series(1, 1000)"
        async with aclosing(session.stream_rows(int, counted, 5)) as numbers:
            async for number in numbers:
                if number == 7:
                    break
        assert await session.query_rows(int, t"select last_value from {schema:i}.reads") == [10]


async def test_streams_that_cannot_work(store: DocumentStore) -> None:
    async with store.query_session() as session:
        with pytest.raises(ConfigurationError, match="the query returns 2 columns, but its types need 1"):
            [row async for row in session.stream_rows(int, t"select 1, 2")]
        assert await session.query_rows(int, t"select 1") == [1]


async def test_rows_in_a_batch(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), StoreOptions()) as store, store.query_session() as session:
        found = await session.batch(
            session.query_rows(int, t"select 1"), session.query_rows((int, str), t"select 2, {'x'}")
        )
        assert found == ([1], [(2, "x")])
        with pytest.raises(ConfigurationError, match="returns 2 columns, but its types need 1"):
            await session.batch(session.query_rows(int, t"select 1, 2"), session.query_rows(int, t"select 1"))
