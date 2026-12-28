"""Soft deletes with and without partitions. From ``DocumentDbTests/Deleting/soft_deletes.cs``."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import AutoCreate, DocumentStore, Int64, Metadata, StoreOptions, TenancyStyle
from tests.database import MartenDatabases
from tests.loose import fields


class Person(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    is_gone: Annotated[bool, Metadata.DELETED] = False
    gone_at: Annotated[datetime | None, Metadata.DELETED_AT] = None


class Admin(Person):
    pass


class Boss(Person):
    pass


class ByInt(BaseModel):
    id: int = 0


class ByLong(BaseModel):
    id: Int64 = 0


class ByText(BaseModel):
    id: str


class Paper(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    owner: UUID


p = fields(Person)
type ByDeletion = Literal[Metadata.DELETED] | None
LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)


def both(names: str) -> pytest.MarkDecorator:
    classes = ("soft_deletes", "soft_deletes_with_partitioning")
    return pytest.mark.baseline(*(f"DocumentDbTests.{kind}.{name}" for kind in classes for name in names.split()))


def store_of(databases: MartenDatabases, partition_by: ByDeletion, tenancy: TenancyStyle) -> DocumentStore:
    options = StoreOptions(schema=f"gone_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, tenancy=tenancy)
    store = DocumentStore(databases.empty(), options)
    store.documents.register(Person, soft_deleted=True, partition_by=partition_by, subclasses=[Admin, Boss])
    for model in (ByInt, ByLong, ByText, Paper):
        store.documents.register(model, soft_deleted=True, partition_by=partition_by)
    return store


async def rows(session: Any, store: DocumentStore, table: str) -> list[Any]:  # noqa: ANN401
    async with session._connection() as connection:
        found = await connection.execute(
            t"select id, mt_deleted, mt_deleted_at from {store.options.schema:i}.{f'mt_doc_{table}':i}"
        )
        return list(await found.fetchall())


@both("""
    can_query_by_the_deleted_column_if_it_exists initial_state_of_deleted_columns soft_delete_a_document_row_state
    soft_delete_a_document_by_where_row_state un_delete_a_document_by_where_row_state query_soft_deleted_docs
    query_maybe_soft_deleted_docs query_is_soft_deleted_docs query_is_soft_deleted_since_docs
    query_is_soft_deleted_before_docs top_level_of_hierarchy sub_level_of_hierarchy
    sub_level_of_hierarchy_maybe_deleted sub_level_of_hierarchy_is_deleted
""")
@pytest.mark.parametrize("partition_by", [None, Metadata.DELETED])
async def test_deleted_documents_of_a_hierarchy(marten_databases: MartenDatabases, partition_by: ByDeletion) -> None:
    store = store_of(marten_databases, partition_by, TenancyStyle.SINGLE)
    async with store, store.lightweight_session() as session:
        session.store(*(Admin(name=name) for name in ("foo", "bar", "baz", "jack")), Boss(name="big"), Person(name="x"))
        await session.save_changes()
        assert {row[1:] for row in await rows(session, store, "person")} == {(False, None)}

        session.delete_where(Admin, p.name.startswith("b"))
        await session.save_changes()
        found = await rows(session, store, "person")
        assert sorted(row[1] for row in found) == [False] * 4 + [True] * 2
        assert all(row[1] == (row[2] is not None) for row in found)

        admins, people = (session.query(model).order_by(p.name).select(p.name) for model in (Admin, Person))
        assert await admins.to_list() == ["foo", "jack"]
        assert await people.where(p.name != "jack").to_list() == ["big", "foo", "x"]
        assert await admins.include_deleted().to_list() == ["bar", "baz", "foo", "jack"]
        assert await admins.only_deleted().where(p.name != "bar").to_list() == ["baz"]
        assert await people.include_deleted().where(p.is_gone).to_list() == ["bar", "baz"]
        assert await people.include_deleted().where(~p.is_gone).count() == 4
        recently, soon = (datetime.now(UTC) + timedelta(minutes=by) for by in (-5, 5))
        assert await admins.deleted_since(recently).to_list() == ["bar", "baz"]
        assert await admins.deleted_before(recently).to_list() == []
        assert await admins.deleted_before(soon).to_list() == ["bar", "baz"]

        session.undo_delete_where(Admin, p.name == "bar")
        await session.save_changes()
        assert await admins.to_list() == ["bar", "foo", "jack"]
        assert sum(row[2] is not None for row in await rows(session, store, "person")) == 1


@both("""
    hard_delete_a_document_row_state hard_delete_by_linq hard_delete_a_document_row_state_int
    hard_delete_a_document_row_state_long hard_delete_a_document_row_state_string
    hard_delete_by_document_and_tenant_by_string hard_delete_by_document_and_tenant_by_int
    hard_delete_by_document_and_tenant_by_long hard_delete_by_document_and_tenant_by_Guid
""")
@pytest.mark.baseline("DocumentDbTests.soft_deletes.hard_delete_where_still_removes_already_soft_deleted_rows")
@pytest.mark.parametrize("partition_by", [None, Metadata.DELETED])
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_hard_deletes_by_every_type_of_id(
    marten_databases: MartenDatabases, partition_by: ByDeletion, tenancy: TenancyStyle
) -> None:
    store = store_of(marten_databases, partition_by, tenancy)
    tenants = ("red", "blue") if tenancy is TenancyStyle.CONJOINED else (None,)
    documents: list[list[Any]] = [
        [Person(name="a"), Person(name="b"), Person(name="c")],
        *([model(id=number) for number in (1, 2, 3)] for model in (ByInt, ByLong)),
        [ByText(id=name) for name in "abc"],
    ]
    async with store:
        for tenant in tenants:
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(*(each for some in documents for each in some))
                await session.save_changes()
        async with store.lightweight_session(tenant=tenants[0]) as session:
            for first, second, third in documents:
                session.delete(third)  # and once more for good
                await session.save_changes()
                session.hard_delete(first)
                session.hard_delete(type(second), second.id)
                session.hard_delete_where(type(third), fields(type(third)).id == third.id)
                await session.save_changes()
                assert not await session.query(type(first)).include_deleted().exists()
                left = await rows(session, store, type(first).__name__.lower())
                assert len(left) == 3 * (len(tenants) - 1)


@pytest.mark.baseline(
    "DocumentDbTests.soft_deletes_with_partitioning"
    ".repeated_soft_delete_of_a_sub_class_keeps_deleted_at_on_a_partitioned_table",
    "DocumentDbTests.soft_deletes.delete_where_does_not_restamp_deleted_at_on_already_deleted_rows",
    "DocumentDbTests.soft_deletes.delete_does_not_restamp_deleted_at_on_already_deleted_document",
    "DocumentDbTests.soft_deletes.delete_does_not_restamp_deleted_at_on_already_deleted_multi_tenanted_document",
)
@pytest.mark.parametrize("partition_by", [None, Metadata.DELETED])
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_the_first_delete_counts(
    marten_databases: MartenDatabases, partition_by: ByDeletion, tenancy: TenancyStyle
) -> None:
    store = store_of(marten_databases, partition_by, tenancy)
    tenant = "red" if tenancy is TenancyStyle.CONJOINED else None
    async with store, store.lightweight_session(tenant=tenant) as session:
        admin = Admin(name="a")
        session.store(admin)
        await session.save_changes()
        session.delete(admin)
        await session.save_changes()
        async with session._connection() as connection:
            await connection.execute(t"update {store.options.schema:i}.mt_doc_person set mt_deleted_at = {LONG_AGO}")
        session.delete(admin)
        session.delete(Admin, admin.id)
        session.delete(Person, admin.id)
        session.delete_where(Admin, p.name == "a")
        await session.save_changes()
        assert [row[1:] for row in await rows(session, store, "person")] == [(True, LONG_AGO)]


@pytest.mark.baseline(
    "DocumentDbTests.soft_deletes.delete_sets_ISoftDeleted_properties_on_in_memory_document",
    "DocumentDbTests.soft_deletes.repeated_delete_does_not_move_ISoftDeleted_DeletedAt_on_in_memory_document",
)
async def test_a_document_learns_that_it_is_deleted(marten_databases: MartenDatabases) -> None:
    store = store_of(marten_databases, None, TenancyStyle.SINGLE)
    async with store, store.identity_session() as session:
        person = Person(name="a")
        session.store(person)
        await session.save_changes()
        session.delete(person)
        await session.save_changes()
        assert person.is_gone
        assert person.gone_at is not None
        first = person.gone_at
        session.delete(person)
        await session.save_changes()
        assert person.gone_at == first


@both("soft_deleted_documents_work_with_linq_include")
@pytest.mark.parametrize("partition_by", [None, Metadata.DELETED])
async def test_deleted_documents_are_included(marten_databases: MartenDatabases, partition_by: ByDeletion) -> None:
    store = store_of(marten_databases, partition_by, TenancyStyle.SINGLE)
    async with store, store.lightweight_session() as session:
        person = Person(name="a")
        papers = [Paper(owner=person.id), Paper(owner=person.id)]
        session.store(person, *papers)
        await session.save_changes()
        session.delete(papers[0])
        await session.save_changes()
        people: list[Person] = []
        query = session.query(Paper).include(Person, people, on=fields(Paper).owner)
        assert await query.to_list() == [papers[1]]
        assert await query.include_deleted().count() == 2
        assert [each.name for each in people] == ["a"]
