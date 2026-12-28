"""Ids and fields with a type of their own, in includes, pages and comparisons. From ``ValueTypeTests``."""

import asyncio
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field, RootModel

from pymarten import AutoCreate, DocumentStore, Query, QuerySession, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields

INCLUDES = "ValueTypeTests.include_usage"
PAGES = "ValueTypeTests.cursor_paging_with_value_type_ids"


class TeacherId(RootModel[UUID], frozen=True):
    pass


class Limit(RootModel[int], frozen=True):
    pass


class Name(RootModel[str], frozen=True):
    pass


class Teacher(BaseModel):
    id: TeacherId = Field(default_factory=lambda: TeacherId(uuid4()))
    name: Name | None = None
    rank: int = 0
    lower: Limit = Limit(0)


class Class(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    teacher_id: TeacherId | None = None
    others: list[TeacherId] = []


t, c = fields(Teacher), fields(Class)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"value_ids_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


@pytest.mark.baseline(f"{INCLUDES}.include_a_single_reference", f"{INCLUDES}.include_multiple_references")
async def test_includes(store: DocumentStore) -> None:
    teachers = [Teacher(rank=n) for n in range(4)]
    lesson = Class(teacher_id=teachers[3].id, others=[each.id for each in teachers[:3]])
    async with store.lightweight_session() as session:
        session.store(*teachers, lesson)
        await session.save_changes()
        one: list[Teacher] = []
        several: list[Teacher] = []
        query = session.query(Class).where(c.id == lesson.id)
        assert await query.include(Teacher, one, on=c.teacher_id).one() == lesson
        assert await query.include(Teacher, several, on=c.others).one() == lesson
        assert one == teachers[3:]
        assert sorted(each.rank for each in several) == [0, 1, 2]


@pytest.mark.baseline(
    f"{PAGES}.pages_through_all_documents_when_the_configured_identity_is_a_value_type",
    f"{PAGES}.pages_through_all_documents_when_the_identity_attribute_is_on_a_value_type",
)
async def test_pages(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.store(*(Teacher(rank=rank) for rank in (1, 2, 2, 2, 3, 3, 1)))
        await session.save_changes()
        ordered = session.query(Teacher).order_by(t.rank.desc(), t.id.desc())
        found: list[Teacher] = []
        cursor = None
        for _ in range(4):
            page = await ordered.page_after(cursor, 2)
            found += page.items
            cursor = page.next_cursor
        assert cursor is None
        assert len(found) == 7
        assert found == await ordered.to_list()


def between(session: QuerySession, lower: Limit, upper: Limit) -> Query[Teacher]:
    return session.query(Teacher).where(t.lower > lower, t.lower <= upper).order_by(t.lower)


@pytest.mark.baseline(
    f"{PAGES}.can_use_compare_to_with_a_value_type_in_a_where_clause",
    f"{PAGES}.can_use_compare_to_with_the_inner_value_of_a_value_type_in_a_where_clause",
    "ValueTypeTests.linq_querying_with_value_types.use_value_type_as_parameter_in_compiled_query",
    "ValueTypeTests.value_type_regressions.can_round_trip_and_query_value_type_with_nullable_sibling_factory",
)
async def test_comparisons(store: DocumentStore) -> None:
    teachers = [Teacher(id=TeacherId(UUID(int=n)), name=Name(f"name{n}"), lower=Limit(n)) for n in (1, 2, 3)]
    async with store.lightweight_session() as session:
        session.store(*teachers, Teacher(id=TeacherId(UUID(int=9))))
        await session.save_changes()
        query = session.query(Teacher)
        for smaller in (t.id < teachers[1].id, t.name < Name("name2"), t.name < "name2"):
            assert await query.where(smaller).to_list() == teachers[:1]
        assert await query.where(t.name == Name("name2")).to_list() == teachers[1:2]
        assert await query.where(t.name == None).count() == 1  # noqa: E711
        assert await between(session, Limit(1), Limit(3)).to_list() == teachers[1:]


@pytest.mark.baseline(
    "ValueTypeTests.Bug_6293_strong_typed_id_member_survives_concurrent_linq.id_queries_use_the_id_column_while_the_mapping_is_first_built"
)
async def test_first_queries_at_once(store: DocumentStore) -> None:
    wanted = TeacherId(uuid4())

    async def look() -> str:
        async with store.query_session() as session:
            query = session.query(Teacher).where(t.id == wanted)
            assert await query.to_list() == []
            return (await query.to_command()).sql

    [statement] = set(await asyncio.gather(*(look() for _ in range(8))))
    assert "d.id = " in statement
