"""Queries for the items of lists find the same as loops in Python."""

from collections.abc import AsyncIterator, Callable
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Casing,
    DocumentStore,
    EnumStorage,
    JsonOptions,
    MultipleDocumentsError,
    NoDocumentError,
    StoreOptions,
)
from tests.database import MartenDatabases
from tests.loose import each, fields


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"LinqTests.{group}.{name}" for name in names))


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Friend(BaseModel):
    name: str | None = None
    number: int = 0
    user_id: UUID | None = None


class Inner(BaseModel):
    number: int
    text: str = ""
    inner: Inner | None = None


class Person(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    place: int = 0
    roles: list[str | None] = []
    friends: list[Friend] = []
    inner: Inner | None = None


p = fields(Person)


@pytest.fixture(params=[JsonOptions(), JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING)])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"items_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=request.param)
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


async def save(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


def friends(*names: str | None) -> list[Friend]:
    return [Friend(name=name) for name in names]


PEOPLE = [
    Person(name="Joe", roles=["R1", None], friends=friends("F1", "F1")),
    Person(name="Bill", roles=["R3", "R5"], friends=friends("F1", "F1")),
    Person(name="Sam", roles=["R1", "R2"], friends=friends("F1", "F2")),
    Person(name="Joe", roles=["R1", "R1"], friends=friends(None, None)),
    Person(name="Tom", roles=["R1", "R1"], friends=friends("F2", None)),
    Person(name="Joe", roles=[None, None], friends=friends("F1")),
]

ALL: list[tuple[sa.ColumnElement[bool], Callable[[Person], bool]]] = [
    (p.roles.all(lambda r: r == "R1"), lambda x: all(r == "R1" for r in x.roles)),
    (p.roles.all(lambda r: r == None), lambda x: all(r is None for r in x.roles)),  # noqa: E711
    (p.friends.all(lambda f: f.name == "F1"), lambda x: all(f.name == "F1" for f in x.friends)),
    (p.friends.all(lambda f: f.name == None), lambda x: all(f.name is None for f in x.friends)),  # noqa: E711
]


@marks("all_operator", *(f"invoking_queryable_all_operation_test{number}" for number in range(1, 9)))
async def test_all(store: DocumentStore) -> None:
    await save(store, *PEOPLE)
    async with store.query_session() as session:
        for condition, check in ALL:
            found = await session.query(Person).where(condition).to_list()
            assert {x.id for x in found} == {x.id for x in PEOPLE if check(x)}
            assert found
            for name in ("Joe", "Jean"):
                named = await session.query(Person).where(p.name == name, condition).to_list()
                assert {x.id for x in named} == {x.id for x in PEOPLE if x.name == name and check(x)}


HOLDERS = [
    Person(name="a", place=1, roles=["x", "y"], friends=[Friend(number=n) for n in (1, 5)]),
    Person(name="b", place=2, roles=["y"], friends=[Friend(number=n) for n in (5, 7, 9)]),
    Person(name="c", place=3, friends=[]),
    Person(name="d", place=4, roles=["z"], friends=[Friend(number=2)]),
]


@marks(
    "first_and_single_after_select_many",
    "first_with_predicate_over_child_documents_miss",
    "single_with_predicate_over_child_documents_with_two_matches",
    "single_with_predicate_over_child_documents_miss",
    "single_or_default_with_predicate_over_child_documents_with_two_matches",
    "first_with_predicate_over_a_value_collection",
    "first_with_predicate_over_a_value_collection_miss",
    "single_over_a_value_collection_with_many_rows",
)
@marks("select_many_custom_store_regressions", "single_after_select_many")
async def test_one_item(store: DocumentStore) -> None:
    await save(store, *HOLDERS)
    friend, role = each(p.friends), each(p.roles)
    async with store.query_session() as session:
        numbers = session.query(Person).join(friend).select(friend.number)
        roles = session.query(Person).join(role).select(role)
        assert await numbers.where(friend.number == 100).first() is None
        assert await numbers.where(friend.number == 7).one() == 7
        assert await numbers.where(friend.number == 100).one_or_none() is None
        with pytest.raises(NoDocumentError):
            await numbers.where(friend.number == 100).one()
        for several in (numbers.where(friend.number == 5), roles, roles.where(role == "y")):
            with pytest.raises(MultipleDocumentsError):
                await several.one()
            with pytest.raises(MultipleDocumentsError):
                await several.one_or_none()
        assert await roles.where(role == "y").first() == "y"
        assert await roles.where(role == "q").first() is None


@marks("select_many_regressions", "can_use_select_many_with_long_count", "two_projections_in_a_row")
@marks("select_many_custom_store_regressions", "paged_any", "unpaged_any", "select_many_select_distinct_count")
@marks("select_many_custom_store_regressions", "select_many_select_distinct_to_list_still_works")
@marks("select_many_custom_store_regressions", "select_many_select_count_without_distinct_is_unaffected")
@marks("select_many", "distinct_and_count_long", "select_many_with_stats")
async def test_items_of_a_page_of_documents(store: DocumentStore) -> None:
    await save(store, *HOLDERS)
    friend, role = each(p.friends), each(p.roles)
    everything = [f.number for holder in HOLDERS for f in holder.friends]
    async with store.query_session() as session:
        people = session.query(Person)
        flat = people.join(friend)
        assert await flat.count() == len(everything)
        assert await flat.exists()
        assert sorted(await flat.select(friend.number * 3 + 1).to_list()) == sorted(n * 3 + 1 for n in everything)
        assert sorted(await people.join(role).select(role).distinct().to_list()) == ["x", "y", "z"]
        assert await people.join(role).select(role).distinct().count() == 3
        assert await people.join(role).select(role).count() == 4

        for start, size in ((0, 4), (1, 1), (1, 2), (2, 1), (3, 5)):
            page = people.order_by(p.place).offset(start).limit(size).from_self().join(friend)
            expected = [f.number for holder in HOLDERS[start : start + size] for f in holder.friends]
            assert await page.exists() is bool(expected)
            assert await page.count() == len(expected)
            assert sorted(await page.select(friend.number).to_list()) == sorted(expected)

        found = await flat.where(friend.number > 1).order_by(friend.number).select(friend.number).to_page(1, 2)
        assert (list(found.items), found.total) == ([2, 5], 5)


@marks("select_many", "select_many_with_includes", "select_many_with_includes_async")
async def test_documents_that_items_refer_to(store: DocumentStore) -> None:
    one, two, other = (User(name=name) for name in ("one", "two", "other"))
    people = [
        Person(name="a", friends=[Friend(user_id=one.id), Friend(user_id=two.id), Friend()]),
        Person(name="b", friends=[Friend(user_id=one.id)]),
    ]
    await save(store, one, two, other, *people)
    friend = each(p.friends)
    async with store.query_session() as session:
        users: dict[UUID, User] = {}
        found = (
            await session.query(Person).join(friend).include(User, users, on=friend.user_id).select(friend).to_list()
        )
        assert len(found) == 4
        assert users == {one.id: one, two.id: two}


@marks("paging_regressions", "does_not_blow_up_with_double_take", "does_not_blow_up_with_double_skip", "one_more_try")
async def test_the_last_limit_counts(store: DocumentStore) -> None:
    await save(store, *(Person(name=str(number), place=number) for number in range(30)))
    async with store.query_session() as session:
        query = session.query(Person).order_by(p.place).select(p.place)
        assert await query.limit(4).limit(8).to_list() == [*range(8)]
        assert await query.limit(10).limit(4).to_list() == [*range(4)]
        assert await query.limit(4).offset(4).offset(8).to_list() == [*range(8, 12)]


@marks(
    "deep_searches",
    "order_by_2_deep",
    "query_two_deep_with_containment_operator",
    "query_three_deep_with_containment_operator",
    "order_by_2_deep_with_containment_operator",
)
@marks("using_containment_operator_in_linq_Tests", "query_by_number", "query_by_string")
@marks("using_containment_operator_in_linq_with_camel_casing_Tests", "query_by_number", "query_by_string")
async def test_what_is_deep_inside(store: DocumentStore) -> None:
    store.documents.register(Person, gin_index=True)
    await save(
        store,
        *(
            Person(name=text, place=place, inner=Inner(number=number, text=text, inner=Inner(number=number * 10)))
            for place, (number, text) in enumerate([(1, "Jeremy"), (2, "Max"), (1, "Declan"), (2, "Lindsey")])
        ),
        Person(name="Russell", place=4),
    )
    async with store.query_session() as session:
        query = session.query(Person).select(p.name)
        assert await query.where(p.inner.number == 2).order_by(p.inner.text).to_list() == ["Lindsey", "Max"]
        assert await query.where(p.inner.inner.number == 10).order_by(p.place).to_list() == ["Jeremy", "Declan"]
        assert await query.where(p.place == 4).to_list() == ["Russell"]
        assert await query.where(p.name == "Max").to_list() == ["Max"]
