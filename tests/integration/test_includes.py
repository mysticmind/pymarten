"""Loading documents together with those they refer to."""

from collections import defaultdict
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    DocumentStore,
    JsonOptions,
    StoreOptions,
    TenancyStyle,
    each,
    fields,
)
from tests.database import MartenDatabases


class PersonId(RootModel[UUID], frozen=True):
    pass


class Person(BaseModel):
    id: PersonId
    name: str
    room: str | None = None
    checks: int | None = None
    """The number of an issue."""


class Comment(BaseModel):
    author: PersonId
    text: str = ""


class Issue(BaseModel):
    id: int
    title: str = ""
    assignee_id: PersonId | None = None
    watchers: list[PersonId] = []
    comments: list[Comment] = []
    roles: dict[str, PersonId] = {}


class Room(BaseModel):
    id: UUID
    code: str


i, p, r = fields(Issue), fields(Person), fields(Room)
ANN, BOB, CID, DOT = (
    Person(id=PersonId(uuid4()), name=name, room=room)
    for name, room in (("ann", "1A"), ("bob", "2B"), ("cid", "2B"), ("dot", None))
)
FIRST, SECOND = Room(id=uuid4(), code="1A"), Room(id=uuid4(), code="2B")
ISSUES = [
    Issue(id=1, title="door", assignee_id=ANN.id, watchers=[BOB.id, CID.id], roles={"tester": DOT.id}),
    Issue(id=2, title="roof", assignee_id=BOB.id, watchers=[BOB.id], comments=[Comment(author=CID.id, text="x")]),
    Issue(id=3, title="roof", assignee_id=BOB.id, comments=[Comment(author=ANN.id), Comment(author=CID.id)]),
    Issue(id=4, title="wall"),
    Issue(id=5, title="wall", assignee_id=PersonId(uuid4())),
]


@pytest.fixture(params=[Casing.DEFAULT, Casing.CAMEL, Casing.SNAKE, "duplicated"], ids=str)
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    duplicated = request.param == "duplicated"
    options = StoreOptions(
        schema=f"includes_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(casing=Casing.DEFAULT if duplicated else request.param),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Person, soft_deleted=True, duplicated=["name", "room", "checks"] if duplicated else [])
        if duplicated:
            store.documents.register(Issue, duplicated=["title", "assignee_id"])
            store.documents.register(Room, duplicated=["code"])
        async with store.lightweight_session() as session:
            session.store(ANN, BOB, CID, DOT, FIRST, SECOND, *ISSUES)
            await session.save_changes()
        yield store


WITH_COLUMNS = [
    "include_for_a_single_mapped_document_int_one_to_one",
    "include_for_a_single_mapped_document_string_one_to_one",
    "include_for_a_single_mapped_document_one_to_many_list",
    "include_for_multiple_mapped_document_one_to_many_list",
    "include_for_multiple_mapped_document_many_to_one_list",
    "include_for_multiple_mapped_document_string_many_to_one_dictionary",
    "include_for_multiple_mapped_document_int_many_to_one_dictionary",
    "include_for_multiple_mapped_document_one_to_many_dictionary",
    "include_for_a_single_mapped_document_int_one_to_one_filtered",
    "include_for_a_single_mapped_document_string_one_to_one_filtered",
    "include_for_a_single_mapped_document_one_to_many_list_filtered",
    "include_for_multiple_mapped_document_one_to_many_list_filtered",
    "include_for_multiple_mapped_document_many_to_one_list_filtered",
    "include_for_multiple_mapped_document_string_many_to_one_dictionary_filtered",
    "include_for_multiple_mapped_document_int_many_to_one_dictionary_filtered",
    "include_for_multiple_mapped_document_one_to_many_dictionary_filtered",
]


def names(people: Any) -> list[str]:  # noqa: ANN401
    return sorted(person.name for person in people)


@pytest.mark.baseline(
    "LinqTests.end_to_end_query_with_include.simple_include_for_a_single_document",
    "LinqTests.end_to_end_query_with_include.include_with_containment_where_for_a_single_document",
    "LinqTests.end_to_end_query_with_include.include_with_containment_where_for_a_single_document_with_camel_casing",
    "LinqTests.end_to_end_query_with_include.include_with_any_containment_where_for_a_single_document",
    "LinqTests.end_to_end_query_with_include.include_with_any_containment_where_for_a_single_document_with_camel_casing_2",
    "LinqTests.end_to_end_query_with_include.include_with_any_containment_where_for_a_single_document_with_snake_casing_2",
    "LinqTests.end_to_end_query_with_include.include_with_any_containment_where_for_a_single_document_with_camel_casing",
    "LinqTests.end_to_end_query_with_include.include_with_any_containment_where_for_a_single_document_with_snake_casing",
    "LinqTests.end_to_end_query_with_include.include_with_any_array_containment_where_for_a_single_document",
    "LinqTests.end_to_end_query_with_include.simple_include_for_a_single_document_using_outer_join",
    "LinqTests.end_to_end_query_with_include.include_to_list",
    "LinqTests.end_to_end_query_with_include.include_to_list_using_inner_join",
    "LinqTests.end_to_end_query_with_include.include_to_list_using_outer_join",
    "LinqTests.end_to_end_query_with_include.include_to_dictionary",
    "LinqTests.end_to_end_query_with_include.include_to_dictionary_with_select",
    "LinqTests.end_to_end_query_with_include.include_to_dictionary_using_inner_join",
    "LinqTests.end_to_end_query_with_include.include_to_dictionary_using_outer_join",
    "LinqTests.end_to_end_query_with_include.simple_include_for_a_single_document_async",
    "LinqTests.end_to_end_query_with_include.include_to_list_async",
    "LinqTests.end_to_end_query_with_include.include_to_list_with_orderby_descending_async",
    "LinqTests.end_to_end_query_with_include.include_to_list_with_orderby_ascending_async",
    "LinqTests.end_to_end_query_with_include.include_to_dictionary_async",
    "LinqTests.end_to_end_query_with_include.include_many_to_list",
    "LinqTests.end_to_end_query_with_include.Bug_1752_simple_include_for_a_single_document",
    "LinqTests.end_to_end_query_with_include.include_many_to_list_with_empty_parent_collection",
    "LinqTests.end_to_end_query_with_include.include_with_generic_type",
    "LinqTests.end_to_end_query_with_include.multiple_includes",
    "LinqTests.include_regressions.include_to_list_using_inner_join_and_paging",
    "LinqTests.include_regressions.include_to_list_using_inner_join_and_paging_and_ordering",
    "LinqTests.include_regressions.Bug_2258_get_all_related_documents",
    "LinqTests.include_regressions.include_with_pagination",
    "LinqTests.include_regressions.Bug_2243_include_to_list_using_inner_join_and_paging",
    "LinqTests.include_regressions.should_include_proper_related_documents",
    "LinqTests.include_regressions.test_just_include",
    "LinqTests.include_regressions.WhereStatementIsRespectedWhenIncludingParent",
)
async def test_each_related_document_once(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Issue).order_by(i.id)
        people: list[Person] = []
        assert await query.include(Person, people, on=i.assignee_id).to_list() == ISSUES
        assert names(people) == ["ann", "bob"]

        by_id: dict[PersonId, Person] = {}
        assert await query.where(i.title == "roof").include(Person, by_id, on=i.assignee_id).to_list() == ISSUES[1:3]
        assert by_id == {BOB.id: BOB}

        # Several at once, one of them with a list of ids, and only for the page.
        watchers, testers = list[Person](), list[Person]()
        both = query.include(Person, watchers, on=i.watchers).include(Person, testers, on=i.roles.values())
        assert await both.limit(1).to_list() == ISSUES[:1]
        assert (names(watchers), names(testers)) == (["bob", "cid"], ["dot"])

        # Nothing to load.
        none: list[Person] = []
        assert await query.where(i.id == 4).include(Person, none, on=i.assignee_id).one() == ISSUES[3]
        assert none == []


@pytest.mark.baseline(
    "LinqTests.end_to_end_query_with_include.include_within_batch_query",
    "LinqTests.end_to_end_query_with_include.Bug_1715_simple_include_for_a_single_document_async",
    "LinqTests.end_to_end_query_with_include.Bug_1751_Include_with_select",
    "LinqTests.include_regressions.query_should_return_included_docs",
    "LinqTests.include_regressions.should_work_just_fine",
    "LinqTests.include_regressions.query_multiple_times",
    "LinqTests.include_regressions.include_to_dictionary_with_where_and_projection",
    "LinqTests.include_regressions.test_select_and_include",
    "LinqTests.include_regressions.test_just_select",
    "LinqTests.include_with_stats_and_a_select_projection.a_projected_page_still_counts_every_match",
    "LinqTests.include_with_stats_and_a_select_projection.a_projection_over_the_whole_set_is_unchanged",
)
async def test_other_ways_to_run_the_query(store: DocumentStore) -> None:
    async with store.query_session() as session:
        found: list[Person] = []
        query = session.query(Issue).order_by(i.id).include(Person, found, on=i.assignee_id)

        def take() -> list[str]:
            result = names(found)
            found.clear()
            return result

        assert await query.first() == ISSUES[0]
        assert take() == ["ann"]
        assert await query.last() == ISSUES[4]
        assert take() == []
        assert await query.where(i.id == 2).one() == ISSUES[1]
        assert take() == ["bob"]
        page = await query.to_page(1, 2)
        assert (page.items, page.total, take()) == (ISSUES[:2], 5, ["ann", "bob"])
        after = await query.page_after(None, 1)
        assert (after.items, take()) == (ISSUES[:1], ["ann"])
        after = await query.page_after(after.next_cursor, 1)
        assert (after.items, take()) == (ISSUES[1:2], ["bob"])
        assert [issue async for issue in query.stream(batch_size=1)] == ISSUES
        assert take() == ["ann", "bob"]
        assert await query.select(i.id, i.title).to_list() == [(issue.id, issue.title) for issue in ISSUES]
        assert take() == ["ann", "bob"]
        assert await query.limit(2).from_self().where(i.id > 1).to_list() == ISSUES[1:2]
        assert take() == ["bob"]
        assert (await query.where(i.id == 1).json().to_text()).startswith("[{")
        assert take() == ["ann"]
        # Nobody asks for documents here.
        assert (await query.count(), await query.exists(), take()) == (5, True, [])
        issues, rooms = await session.batch(query.to_list(), session.query(Room).count())
        assert (issues, rooms, take()) == (ISSUES, 2, ["ann", "bob"])


@pytest.mark.baseline(
    "LinqTests.end_to_end_query_with_include.include_using_custom_map",
    "LinqTests.end_to_end_query_with_include.include_to_dictionary_list",
    "LinqTests.includes_with_filtering_on_included_documents.filter_included_documents_to_list",
    "LinqTests.includes_with_filtering_on_included_documents.filter_included_documents_to_dictionary",
    "LinqTests.includes_with_filtering_on_included_documents.filter_included_documents_from_mutiple_identities_on_parent",
    "LinqTests.includes_with_custom_mapping.include_for_a_single_mapped_document_int_one_to_one",
    "LinqTests.includes_with_custom_mapping.include_for_a_single_mapped_document_string_one_to_one",
    "LinqTests.includes_with_custom_mapping.include_for_a_single_mapped_document_one_to_many_list",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_one_to_many_list",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_many_to_one_list",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_string_many_to_one_dictionary",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_int_many_to_one_dictionary",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_one_to_many_dictionary",
    "LinqTests.includes_with_custom_mapping.include_for_a_single_mapped_document_int_one_to_one_filtered",
    "LinqTests.includes_with_custom_mapping.include_for_a_single_mapped_document_string_one_to_one_filtered",
    "LinqTests.includes_with_custom_mapping.include_for_a_single_mapped_document_one_to_many_list_filtered",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_one_to_many_list_filtered",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_many_to_one_list_filtered",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_string_many_to_one_dictionary_filtered",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_int_many_to_one_dictionary_filtered",
    "LinqTests.includes_with_custom_mapping.include_for_multiple_mapped_document_one_to_many_dictionary_filtered",
    "LinqTests.includes_with_custom_mapping.batch_query_mapped_includes",
    *(f"LinqTests.includes_with_custom_mapping.{name}_duplicate_fields" for name in WITH_COLUMNS),
    "LinqTests.include_on_the_queried_document_id.includes_the_children_of_the_queried_document",
    "LinqTests.include_on_the_queried_document_id.includes_the_children_and_counts_every_match",
)
async def test_conditions_and_other_keys(store: DocumentStore) -> None:
    async with store.query_session() as session:
        people: list[Person] = []
        query = session.query(Issue).include(Person, people, p.name.startswith("b"), on=i.assignee_id)
        assert await query.count() == 5
        assert len(await query.to_list()) == 5
        assert names(people) == ["bob"]

        # One room has several people, and one person one room.
        by_room = defaultdict[str, list[Person]](list)
        assert len(await session.query(Room).include(Person, by_room, on=r.code, key=p.room).to_list()) == 2
        assert {code: names(people) for code, people in by_room.items()} == {"1A": ["ann"], "2B": ["bob", "cid"]}
        rooms: dict[str, Room] = {}
        assert await session.query(Person).where(p.name == "cid").include(Room, rooms, on=p.room, key=r.code).one()
        assert rooms == {"2B": SECOND}


async def test_numbers_as_keys(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        for person, number in ((ANN, 1), (BOB, 2), (CID, 2)):
            session.store(person.model_copy(update={"checks": number}))
        await session.save_changes()
        checkers = defaultdict[int, list[Person]](list)
        await session.query(Issue).include(Person, checkers, on=i.id, key=p.checks).to_list()
        assert {number: names(people) for number, people in checkers.items()} == {1: ["ann"], 2: ["bob", "cid"]}
        checked: dict[int, Issue] = {}
        query = session.query(Person).include(Issue, checked, i.title == "roof", on=p.checks)
        assert len(await query.to_list()) == 4
        assert checked == {2: ISSUES[1]}


async def test_after_a_join(store: DocumentStore) -> None:
    comment, author = each(i.comments), fields(Person, alias="author")
    async with store.query_session() as session:
        people: list[Person] = []
        query = session.query(Issue).join(comment).order_by(i.id).include(Person, people, on=comment.author)
        assert await query.select(i.id, comment.text).to_list() == [(2, "x"), (3, ""), (3, "")]
        assert names(people) == ["ann", "cid"]
        rooms: list[Room] = []
        joined = session.query(Issue).join(author, author.id == i.assignee_id).where(i.id == 1)
        assert await joined.include(Room, rooms, on=author.room, key=r.code).select(i, author).one() == (ISSUES[0], ANN)
        assert rooms == [FIRST]


@pytest.mark.baseline(
    "LinqTests.Bug_634_include_against_soft_deleted_docs.correctly_use_include_when_not_deleted",
    "LinqTests.Bug_634_include_against_soft_deleted_docs.include_finds_nothing_when_it_is_soft_deleted",
)
async def test_deleted_documents_are_left_out(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.delete(ANN)
        await session.save_changes()
        people: list[Person] = []
        assert len(await session.query(Issue).include(Person, people, on=i.assignee_id).to_list()) == 5
        assert names(people) == ["bob"]


@pytest.mark.baseline(
    "LinqTests.end_to_end_query_with_include.include_is_running_through_identitymap",
)
async def test_an_identity_session_has_one_object_for_each(store: DocumentStore) -> None:
    async with store.identity_session() as session:
        ann = await session.load(Person, ANN.id)
        people: list[Person] = []
        await session.query(Issue).where(i.id == 1).include(Person, people, on=i.assignee_id).to_list()
        assert people[0] is ann


@pytest.mark.baseline(
    "LinqTests.include_regressions.do_not_blow_up",
)
async def test_mistakes(store: DocumentStore) -> None:
    people: list[Person] = []
    async with store.query_session() as session:
        with pytest.raises(ConfigurationError, match="needs a field"):
            session.query(Issue).include(Person, people, on=i)
        query = session.query(Issue).include(Person, people, on=i.assignee_id).select(i.title)
        with pytest.raises(ConfigurationError, match="needs a field that is selected"):
            await query.distinct().to_list()
        with pytest.raises(ConfigurationError, match="cannot be used with group_by"):
            await query.group_by(i.title).to_list()
        query = query.select(i.assignee_id).where(i.title == "roof").distinct()
        assert await query.to_list() == [BOB.id]
        assert names(people) == ["bob"]


@pytest.mark.baseline(
    "LinqTests.tenancy_and_soft_delete_regressions.tenant_filter_should_apply_to_both_parent_and_child_documents",
    "LinqTests.tenancy_and_soft_delete_regressions.include_with_SingleOrDefault_where_for_a_single_document",
)
async def test_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"includes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Room, tenancy=TenancyStyle.SINGLE)
        for tenant in ("acme", "beta"):
            async with store.lightweight_session(tenant=tenant) as session:
                watchers = [BOB.id] if tenant == "acme" else []
                session.store(Person(id=ANN.id, name=tenant, room="1A"), Person(id=BOB.id, name=f"bob of {tenant}"))
                session.store(Issue(id=1, assignee_id=ANN.id, watchers=watchers))
                if tenant == "acme":
                    session.store(FIRST)
                await session.save_changes()
        async with store.query_session(tenant="acme") as session:
            people, rooms = list[Person](), list[Room]()
            query = session.query(Issue).include(Person, people, on=i.assignee_id)
            assert len(await query.to_list()) == 1
            assert len(await query.for_tenants("beta").to_list()) == 1
            assert [person.name for person in people] == ["acme", "beta"]
            people.clear()
            ids = query.include(Person, people, on=i.watchers).select(i.id)
            for each_tenant in (ids.for_all_tenants(), ids.for_tenants("acme", "beta")):
                assert await each_tenant.to_list() == [1, 1]
                assert names(people) == ["acme", "beta", "bob of acme"]
                people.clear()
            everybody = session.query(Person).for_all_tenants().include(Room, rooms, on=p.room, key=r.code)
            assert len(await everybody.to_list()) == 4
            assert rooms == [FIRST]
