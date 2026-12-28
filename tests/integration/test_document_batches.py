"""Queries for documents of one hierarchy in a batch, and what a unit of work makes of changes in any order."""

from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    Duplicate,
    ForeignKey,
    Int64,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases
from tests.loose import fields

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    user_name: str = ""
    first_name: str = ""
    last_name: str = ""


class AdminUser(User):
    region: str = ""


class SuperUser(User):
    role: str = ""


class Issue(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    tags: list[str] = []
    assignee_id: UUID | None = None


class CriticalIssue(Issue):
    pass


class Company(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Counts(BaseModel):
    id: int = 0
    value: int
    wide: Int64


class Large(BaseModel):
    id: int = 0
    value: int


u = fields(User)

USERS = [
    User(user_name="A1", first_name="Justin", last_name="Houston"),
    User(user_name="B1", first_name="Tamba", last_name="Hali"),
    AdminUser(user_name="A2", first_name="Derrick", last_name="Johnson", region="Midwest"),
    AdminUser(user_name="B2", first_name="Eric", last_name="Berry", region="West Coast"),
    SuperUser(user_name="A3", first_name="Dontari", last_name="Poe", role="Expert"),
    SuperUser(user_name="B3", first_name="Sean", last_name="Smith", role="Master"),
]


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"batches_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(User, subclasses=[AdminUser, SuperUser], duplicated=["first_name", "last_name"])
        store.documents.register(
            Issue, subclasses=[CriticalIssue], foreign_keys=[ForeignKey("assignee_id", references=User)]
        )
        yield store


@marks(
    "batched_querying_acceptance_Tests",
    "can_query_with_compiled_queries",
    "can_query_with_user_supplied_sql",
    "can_query_with_user_supplied_subquery",
    "can_find_the_first_value",
    "can_find_the_first_or_default_value",
    "single_and_single_or_default",
    "can_query_documents",
    "can_query_for_any",
    "can_query_for_count",
    "can_find_one_doc_at_a_time_that_is_not_in_identity_map",
    "can_find_multiple_docs_by_id",
    "can_find_multiple_docs_by_id_2",
    "can_use_select_transformations_to_single_field_in_batch",
    "can_use_select_transformations_to_anonymous_type_in_batch",
)
@marks(
    "batched_querying_with_order_functions",
    "orderby_thenby",
    "orderbydescending_thenby",
    "orderby_thenbydescending",
    "orderbydescending_thenbydescending",
)
async def test_queries_in_a_batch(store: DocumentStore) -> None:
    await store.bulk_insert(USERS)

    async with store.query_session() as session:

        def named(name: str) -> Any:  # noqa: ANN401
            return session.query(User).where(u.first_name == name)

        everyone = session.query(User)
        found: tuple[Any, ...] = await session.batch(
            named("Justin").first(),
            named("not me").first(),
            named("Tamba").one(),
            named("not me").one_or_none(),
            named("Eric").exists(),
            named("not me").exists(),
            everyone.order_by(u.first_name).first(),
            session.query(SuperUser).order_by(fields(SuperUser).first_name).first(),
            session.query(AdminUser).count(),
            session.query_sql(User, t"where first_name = {'Tamba'} and last_name = {'Hali'}"),
            session.load(User, USERS[2].id),
            session.load(User, uuid4()),
            session.load(SuperUser, USERS[2].id),
            session.load_many(User, [USERS[0].id, USERS[5].id]),
            everyone.select(u.first_name).order_by(u.first_name).to_list(),
            everyone.select(u.user_name, u.last_name).order_by(u.user_name).to_list(),
        )
        assert found[:13] == (
            *(USERS[0], None, USERS[1], None, True, False, USERS[2], USERS[4], 2),
            *([USERS[1]], USERS[2], None, None),
        )
        assert sorted(found[13], key=lambda user: user.user_name) == [USERS[0], USERS[5]]
        assert found[14] == sorted(user.first_name for user in USERS)
        assert found[15] == sorted((user.user_name, user.last_name) for user in USERS)
        shuffled, *ordered = await session.batch(
            session.query_sql(User, t"order by (select random())"),
            *(
                everyone.order_by(first, second).to_list()
                for first in (u.last_name, u.last_name.desc())
                for second in (u.first_name, u.first_name.desc())
            ),
        )
        assert len(shuffled) == 6
        by_last_name = sorted(USERS, key=lambda user: user.last_name)
        assert ordered == [by_last_name, by_last_name, by_last_name[::-1], by_last_name[::-1]]


@marks(
    "batched_querying_acceptance_Tests",
    "can_find_docs_by_id_that_should_be_in_identity_map",
    "can_find_multiple_docs_by_id_with_identity_map",
    "can_find_multiple_docs_by_id_with_identity_map_2",
)
async def test_a_batch_in_a_session_that_remembers(store: DocumentStore) -> None:
    await store.bulk_insert(USERS)
    async with store.identity_session() as session:
        first = await session.load(User, USERS[0].id)
        again, many, queried = await session.batch(
            session.load(User, USERS[0].id),
            session.load_many(User, [user.id for user in USERS]),
            session.query(User).where(u.first_name == "Justin").to_list(),
        )
        assert again is first
        assert next(user for user in many if user.id == USERS[0].id) is first
        assert queried[0] is first


@marks(
    "document_tenancy_regressions",
    "load_with_batch_query_should_work_for_multi_tenanted_document",
    "load_with_batch_query_should_not_return_document_from_other_tenant",
    "optimistic_concurrency_version_tracking_is_tenant_scoped",
)
async def test_tenants(store: DocumentStore) -> None:
    store.documents.register(Company, tenancy=TenancyStyle.CONJOINED, concurrency=Concurrency.OPTIMISTIC)
    company = Company(name="one")
    async with store.lightweight_session(tenant="a") as session:
        session.store(company)
        await session.save_changes()
        other = session.for_tenant("b")
        assert await session.batch(session.load(Company, company.id)) == (company,)
        assert await other.batch(other.load(Company, company.id)) == (None,)
        other.store(Company(id=company.id, name="two"))
        await session.save_changes()
        assert await other.load(Company, company.id) == Company(id=company.id, name="two")
        company.name = "three"  # its version is not that of the document of the other tenant
        session.update(company)
        await session.save_changes()
        assert await session.load(Company, company.id) == Company(id=company.id, name="three")


BUSY = User(user_name="busy")
IDLE = User(user_name="idle")
FIRM = Company(name="firm")
ISSUES = [Issue(assignee_id=BUSY.id), Issue(assignee_id=BUSY.id)]


def unrelated_inserts(session: DocumentSession) -> None:
    session.insert(Company())
    session.insert(User())
    session.insert(Issue(assignee_id=BUSY.id))


def unrelated_updates(session: DocumentSession) -> None:
    session.update(FIRM.model_copy(update={"name": "Something else"}))
    session.update(ISSUES[0].model_copy(update={"tags": ["new tag"]}))
    session.update(IDLE.model_copy(update={"first_name": "A different name"}))


def unrelated_deletes(session: DocumentSession) -> None:
    session.delete(FIRM)
    session.delete(ISSUES[0])
    session.delete(IDLE)


def deletes_in_the_wrong_order(session: DocumentSession) -> None:
    session.insert(Company())
    session.delete(BUSY)
    session.delete(ISSUES[0])
    session.delete(ISSUES[1])
    session.insert(CriticalIssue(assignee_id=IDLE.id))


def deletes_in_the_right_order(session: DocumentSession) -> None:
    session.insert(CriticalIssue(assignee_id=IDLE.id))
    session.delete(ISSUES[0])
    session.delete(ISSUES[1])
    session.delete(BUSY)
    session.insert(Company())


@pytest.mark.baseline
@marks(
    "UnitOfWork_Operation_Ordering_Tests",
    "unrelated_inserts_ordered_correctly",
    "unrelated_updates_ordered_correctly",
    "unrelated_deletes",
    "related_deletes_and_unrelated_inserts_ordered_incorrectly",
    "related_deletes_and_unrelated_inserts_ordered_correctly",
)
@pytest.mark.parametrize(
    ("change", "counts"),
    [
        (unrelated_inserts, (2, 3, 3)),
        (unrelated_updates, (1, 2, 2)),
        (unrelated_deletes, (0, 1, 1)),
        (deletes_in_the_wrong_order, (2, 1, 1)),
        (deletes_in_the_right_order, (2, 1, 1)),
    ],
)
async def test_changes_in_any_order(
    store: DocumentStore, change: Callable[[DocumentSession], None], counts: tuple[int, ...]
) -> None:
    async with store.lightweight_session() as session:
        session.store(FIRM, BUSY, IDLE, *ISSUES)
        await session.save_changes()
        change(session)
        await session.save_changes()
        found = await session.batch(*(session.query(model).count() for model in (Company, User, Issue)))
    assert found == counts


STORAGE = "document_storage_regressions"


@marks(
    STORAGE,
    "When_Querying_Using_SystemTextJson_Should_Persist_And_Fetch_BigInteger_Values",
    "bug_1994_pending_changes_after_insert_and_store_on_same_object",
)
async def test_large_numbers_and_a_document_changed_twice(store: DocumentStore) -> None:
    large = Large(value=123456789012345678901234567890123456789012345678901234567890)
    store.documents.register(Company, concurrency=Concurrency.OPTIMISTIC)
    store.documents.register(Large, duplicated=[Duplicate("value", type="numeric")])
    async with store.lightweight_session() as session:
        session.store(large, Large(value=1))
        await session.save_changes()
        assert await session.load(Large, large.id) == large
        assert await session.query(Large).where(fields(Large).value > 1).to_list() == [large]
        assert await session.query(Large).where(fields(Large).value == large.value).to_list() == [large]
    async with store.lightweight_session() as session:
        session.insert(company := Company())
        assert session.pending_changes.inserted == (company,)
        session.update(company)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@marks("querying_shared_store_regressions", "query_with_include", "should_create_an_index_for_the_fk")
async def test_a_foreign_key(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.store(BUSY, *ISSUES)
        await session.save_changes()
        users: list[User] = []
        issues = await session.query(Issue).include(User, users, on=fields(Issue).assignee_id).to_list()
        assert (len(issues), users) == (2, [BUSY])
        rows = await session.query_rows(
            (str,),
            t"select indexname from pg_indexes where schemaname = {store.options.schema}",
        )
        assert ("mt_doc_issue_idx_assignee_id",) in rows


@marks("schema_migration_regressions", "allow_usage_of_same_alias_in_different_schemas")
async def test_the_same_table_in_two_schemas(marten_databases: MartenDatabases, store: DocumentStore) -> None:
    other = replace(store.options, schema=f"batches_{uuid4().hex}")
    async with DocumentStore(marten_databases.empty(), other) as second:
        for each in (store, second):
            each.documents.register(Company, alias="same")
            await each.bulk_insert([Company(name=each.options.schema)])
        for each in (store, second):
            async with each.query_session() as session:
                [found] = await session.query(Company).to_list()
                assert found.name == each.options.schema


@pytest.mark.parametrize("large", [2**31, 2**63, 10**40])
async def test_comparing_with_large_numbers(store: DocumentStore, large: int) -> None:
    value, wide = fields(Counts).value, fields(Counts).wide
    async with store.lightweight_session() as session:
        session.store(Counts(value=1, wide=5))
        await session.save_changes()
        for condition in (value < large, value > -large, value != large, value.in_([1, large]), wide < large):
            assert await session.query(Counts).where(condition).count() == 1
        for condition in (value > large, value == large, value.in_([large]), wide >= large):
            assert await session.query(Counts).where(condition).count() == 0
