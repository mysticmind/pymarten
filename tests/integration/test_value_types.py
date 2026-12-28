"""Ids and other fields with a type of their own, from ``ValueTypeTests``, for each type they can be based on."""

from collections.abc import AsyncIterator, Callable, Iterable
from itertools import count
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    ConfigurationError,
    DocumentStore,
    Int64,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from pymarten.documents.query import Query
from tests.database import MartenDatabases
from tests.loose import fields

GUIDS = (
    "guid_id_document_operations",
    "guid_id_document_operations_with_non_nullable_identifier",
    "fsharp_discriminated_union_document_operations",
)
INT, SURE_INT = "int_based_document_operations", "int_based_document_operations_with_non_nullable_id"
LONG, SURE_LONG = "long_based_document_operations", "long_based_document_operations_with_non_nullable_id"
STRING, SURE_STRING = "string_id_document_operations", "string_id_document_operations_with_non_nullable_id"
INTS, LONGS, STRINGS = (INT, SURE_INT), (LONG, SURE_LONG), (STRING, SURE_STRING)


def baseline(suite: str, names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"ValueTypeTests.{suite}.{name}" for name in names.split()))


def suites(names: str, *kinds: str) -> pytest.MarkDecorator:
    found = (f"ValueTypeTests.{kind}.{name}" for kind in kinds for name in names.split())
    return pytest.mark.baseline(*found)


class InvoiceId(RootModel[UUID], frozen=True):
    pass


class OrderNumber(RootModel[int], frozen=True):
    pass


class IssueNumber(RootModel[Int64], frozen=True):
    pass


class TeamName(RootModel[str], frozen=True):
    pass


class WrongId(RootModel[UUID], frozen=True):
    pass


class WrongName(RootModel[str], frozen=True):
    pass


class Named(BaseModel):
    name: str = ""


class Invoice(Named):
    id: InvoiceId | None = None


class SureInvoice(Named):
    id: InvoiceId = InvoiceId(UUID(int=0))


class Order(Named):
    id: OrderNumber | None = None


class SureOrder(Named):
    id: OrderNumber = OrderNumber(0)


class Issue(Named):
    id: IssueNumber | None = None


class SureIssue(Named):
    id: IssueNumber = IssueNumber(0)


class Team(Named):
    id: TeamName | None = None


_numbers = count(1)


def numbered(kind: Callable[[Any], Any], start: int = 0) -> Callable[[], Any]:
    return lambda: kind(start + next(_numbers))


KINDS: dict[type[Named], Callable[[], Any]] = {
    Invoice: lambda: InvoiceId(uuid4()),
    SureInvoice: lambda: InvoiceId(uuid4()),
    Order: numbered(OrderNumber, 1_000_000),
    SureOrder: numbered(OrderNumber, 1_000_000),
    Issue: numbered(IssueNumber, 2**40),
    SureIssue: numbered(IssueNumber, 2**40),
    Team: lambda: TeamName(f"Team {next(_numbers)}"),
}
ASSIGNED = [model for model in KINDS if model is not Team]
each_kind = pytest.mark.parametrize("model", KINDS)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


async def three(store: DocumentStore, model: Any) -> list[Any]:  # noqa: ANN401
    """Stored documents, in the order of their ids."""
    made = [model(id=KINDS[model](), name=name) for name in ("a", "b", "c")]
    async with store.lightweight_session() as session:
        session.store(*made)
        await session.save_changes()
    return sorted(made, key=lambda document: document.id.root)


@suites("store_document_will_assign_the_identity", *GUIDS, *INTS, *LONGS)
@pytest.mark.baseline(
    "ValueTypeTests.value_type_regressions.the_hilo_objects_are_part_of_the_schema_when_the_only_numeric_id_is_strong_typed"
)
@pytest.mark.parametrize("model", ASSIGNED)
@pytest.mark.parametrize("bulk", [True, False])
async def test_ids_are_assigned(store: DocumentStore, model: Any, bulk: bool) -> None:  # noqa: ANN401
    made = [model(name=str(number)) for number in range(3)]
    if bulk:
        assert await store.bulk_insert(made) == 3
    else:
        async with store.lightweight_session() as session:
            session.store(*made)
            await session.save_changes()
    ids = {document.id for document in made}
    assert len(ids) == 3
    assert {type(each) for each in ids} == {type(KINDS[model]())}
    assert None not in ids
    async with store.query_session() as session:
        assert {document.id for document in await session.load_many(model, ids)} == ids


@suites(
    "store_a_document_smoke_test insert_a_document_smoke_test load_document delete_by_document",
    *GUIDS,
    INT,
    LONG,
    STRING,
)
@suites("update_a_document_smoke_test delete_by_id", *GUIDS, *INTS, *LONGS, *STRINGS)
@pytest.mark.baseline(
    *(
        f"ValueTypeTests.check_exists_with_strong_typed_ids.check_exists_{how}"
        for kind in ("guid", "int", "long", "string")
        for id_type in [f"with_{kind}_strong_typed_id"]
        for how in (f"{id_type}_hit", f"{id_type}_miss", f"in_batch_{id_type}")
    ),
    "ValueTypeTests.using_in_batch_queries.load_one_at_a_time",
)
@each_kind
async def test_storing_and_deleting(store: DocumentStore, model: Any) -> None:  # noqa: ANN401
    first, second = model(id=KINDS[model](), name="one"), model(id=KINDS[model](), name="two")
    async with store.lightweight_session() as session:
        session.store(first)
        session.insert(second)
        await session.save_changes()
        first.name = "changed"
        session.update(first)
        await session.save_changes()
        assert await session.batch(
            session.load(model, first.id),
            session.load(model, second.id),
            session.check_exists(model, first.id),
            session.check_exists(model, KINDS[model]()),
        ) == (first, second, True, False)
        session.delete(first)
        session.delete(model, second.id)
        await session.save_changes()
        assert await session.query(model).to_list() == []


@suites("use_within_identity_map usage_within_dirty_checking", *GUIDS, *INTS, *LONGS, *STRINGS)
@each_kind
async def test_sessions_that_remember(store: DocumentStore, model: Any) -> None:  # noqa: ANN401
    stored, *_ = await three(store, model)
    async with store.identity_session() as session:
        found = await session.load(model, stored.id)
        assert found == stored
        assert await session.load(model, type(stored.id)(stored.id.root)) is found
        [again] = await session.load_many(model, [stored.id])
        assert again is found
        assert await session.query(model).where(fields(model).id == stored.id).first() is found
    async with store.dirty_tracked_session() as session:
        found = await session.load(model, stored.id)
        assert found is not None
        found.name = "changed"
        await session.save_changes()
    async with store.query_session() as session:
        assert await session.query(model).where(fields(model).name == "changed").select(fields(model).id).to_list() == [
            stored.id
        ]


@suites("bulk_writing_async bulk_writing_sync", *GUIDS, *INTS, *LONGS)
@each_kind
async def test_inserting_in_bulk(store: DocumentStore, model: Any) -> None:  # noqa: ANN401
    made = [model(id=KINDS[model](), name=str(number)) for number in range(100)]
    await store.bulk_insert(made)
    changed = [document.model_copy(update={"name": "changed"}) for document in made[:10]]
    await store.bulk_insert(changed, BulkInsertMode.IGNORE_DUPLICATES)
    async with store.query_session() as session:
        by_name = session.query(model).where(fields(model).name == "changed")
        assert await by_name.count() == 0
        await store.bulk_insert(changed, BulkInsertMode.OVERWRITE_EXISTING)
        assert await by_name.count() == 10
        assert await session.query(model).count() == 100


@suites("load_many", GUIDS[0], *INTS, *LONGS, *STRINGS)
@suites("load_many_through_linq", GUIDS[0], GUIDS[1])
@suites("load_many_LINQ_is_one_of_clause", GUIDS[2])
@suites("contains_over_a_captured_collection_of_ids", SURE_LONG)
@suites("use_in_LINQ_where_clause use_in_LINQ_select_clause", *GUIDS, INT, LONG, STRING)
@suites("use_in_LINQ_select_clause", SURE_LONG)
@suites("use_in_LINQ_order_clause", *GUIDS, INT, *STRINGS)
@suites("use_in_LINQ_where_any_clause", GUIDS[0])
@suites("use_in_LINQ_issue_clause", LONG)
@each_kind
async def test_queries(store: DocumentStore, model: Any) -> None:  # noqa: ANN401
    one, two, three_ = await three(store, model)
    m = fields(model)
    async with store.query_session() as session:
        assert sorted((await session.load_many(model, [one.id, two.id])), key=lambda each: each.id.root) == [one, two]
        ordered = session.query(model).order_by(m.id)
        assert await ordered.where(m.id == two.id).to_list() == [two]
        assert await ordered.where(m.id.in_([one.id, three_.id])).to_list() == [one, three_]
        assert await ordered.where(m.id.not_in([one.id, three_.id])).to_list() == [two]
        assert await session.query(model).where(m.id == two.id).exists()
        if model is not Team:
            assert await ordered.where(m.id > one.id).to_list() == [two, three_]
        assert await ordered.select(m.id).to_list() == [one.id, two.id, three_.id]
        assert await ordered.select(m.id, m.name).limit(1).to_list() == [(one.id, one.name)]
        assert await session.query(model).order_by(m.id.desc()).limit(2).to_list() == [three_, two]


@suites("throw_id_mismatch_when_wrong", *GUIDS, INT, *LONGS, *STRINGS)
@suites("can_not_use_just_guid_as_id", *GUIDS, *INTS, LONG)
@suites("can_not_use_another_guid_based_strong_typed_id_as_id", *GUIDS, *INTS, *LONGS)
@suites("can_not_use_just_string_as_id can_not_use_another_string_based_strong_typed_id_as_id", *STRINGS)
@each_kind
async def test_ids_of_other_types_are_refused(store: DocumentStore, model: Any) -> None:  # noqa: ANN401
    wrong = (1, "text", uuid4(), 2**40, WrongId(uuid4()), WrongName("text"), KINDS[model]().root)
    async with store.lightweight_session() as session:
        for value in wrong:
            with pytest.raises(ConfigurationError, match="is not an id of"):
                await session.load(model, value)
            with pytest.raises(ConfigurationError, match="is not an id of"):
                await session.load_many(model, [KINDS[model](), value])
            with pytest.raises(ConfigurationError, match="is not an id of"):
                session.delete(model, value)


# Other fields


class LowerLimit(RootModel[int], frozen=True):
    pass


class UpperLimit(RootModel[int], frozen=True):
    pass


class Limited(BaseModel):
    id: UUID
    lower: LowerLimit
    upper: UpperLimit | None = None
    more: list[UpperLimit] = []


@baseline(
    "linq_querying_with_value_types",
    """
    store_several_and_order_by store_several_and_query_by store_several_and_query_by_with_paging
    store_several_and_use_in_LINQ_order_by store_several_and_use_in_LINQ_where_clause
    store_several_and_use_in_LINQ_is_one_of store_several_and_use_in_LINQ_select
    """,
)
@baseline(
    "duplicated_value_type_field_operations",
    """
    store_a_document_smoke_test load_document load_many use_in_LINQ_where_clause use_in_LINQ_duplicatedDoc_clause
    use_in_LINQ_select_clause
    """,
)
@baseline("value_type_regressions", "run_queries")
@pytest.mark.parametrize("duplicated", [True, False])
async def test_fields(marten_databases: MartenDatabases, duplicated: bool) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    d = fields(Limited)
    store = DocumentStore(marten_databases.new(options), options)
    if duplicated:
        store.documents.register(Limited, duplicated=["lower", "upper"])
    async with store:
        limits = [(1, 20), (5, 25), (4, 15), (3, 10), (9, None)]
        made = [
            Limited(
                id=uuid4(), lower=LowerLimit(low), upper=None if up is None else UpperLimit(up), more=[UpperLimit(low)]
            )
            for low, up in limits
        ]
        first, last, third, second, endless = made
        async with store.lightweight_session() as session:
            session.store(*made)
            await session.save_changes()
        async with store.query_session() as session:
            ordered = session.query(Limited).order_by(d.lower)
            assert await ordered.select(d.id).to_list() == [each.id for each in (first, second, third, last, endless)]
            assert await ordered.where(d.upper == UpperLimit(10)).to_list() == [second]
            page = await ordered.where(d.upper == UpperLimit(10)).to_page(1, 10)
            assert (list(page.items), page.total) == ([second], 1)
            assert await ordered.where(d.upper.in_([UpperLimit(10), UpperLimit(25)])).to_list() == [second, last]
            assert await ordered.where(d.upper.is_(None)).to_list() == [endless]
            assert await ordered.where(d.lower >= LowerLimit(5)).to_list() == [last, endless]
            assert await ordered.where(d.more.contains(UpperLimit(5))).to_list() == [last]
            assert await ordered.select(d.lower, d.upper).limit(1).to_list() == [(LowerLimit(1), UpperLimit(20))]
            assert await session.query(Limited).min(d.lower) in (1, LowerLimit(1))
            assert await session.load(Limited, third.id) == third
            if duplicated:
                command = await ordered.where(d.upper == UpperLimit(10)).to_command()
                assert "->>" not in command.sql.partition("where")[2]


# Pages


class KeyedByTag(BaseModel):
    id: UUID
    key: InvoiceId | None = None


async def pages(query: Query[Any]) -> list[Any]:
    found, cursor = [], None
    while True:
        page = await query.page_after(cursor, 2)
        found.extend(page.items)
        cursor = page.next_cursor
        if cursor is None:
            return found


def paging(names: Iterable[str]) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"ValueTypeTests.cursor_paging_with_value_type_ids.{name}" for name in names))


@paging(
    [
        "pages_through_all_documents_when_the_id_member_is_a_value_type",
        "pages_through_all_documents_when_the_id_member_is_a_nullable_value_type",
        "pages_through_all_documents_when_the_value_type_wraps_a_number",
        "malformed_cursor_value_throws_argument_exception",
    ]
)
@each_kind
async def test_pages_in_the_order_of_ids(store: DocumentStore, model: Any) -> None:  # noqa: ANN401
    m = fields(model)
    async with store.lightweight_session() as session:
        session.store(*(model(id=KINDS[model](), name=str(number % 2)) for number in range(7)))
        await session.save_changes()
        for ordered in (
            session.query(model).order_by(m.name.desc(), m.id.desc()),
            session.query(model).order_by(m.name, m.id.desc()),
            session.query(model).order_by(m.id),
        ):
            assert await pages(ordered) == await ordered.to_list()
        with pytest.raises(ValueError, match="cursor"):
            await session.query(model).order_by(m.id).page_after("not-a-cursor", 2)


@paging(
    [
        "pages_through_every_row_when_a_nullable_value_type_leading_key_holds_nulls",
        "pages_through_all_documents_when_a_leading_key_is_a_duplicated_value_type_field",
    ]
)
@pytest.mark.parametrize("duplicated", [True, False])
async def test_pages_in_the_order_of_a_field(marten_databases: MartenDatabases, duplicated: bool) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    k, shared = fields(KeyedByTag), InvoiceId(uuid4())
    store = DocumentStore(marten_databases.new(options), options)
    if duplicated:
        store.documents.register(KeyedByTag, duplicated=["key"])
    async with store, store.lightweight_session() as session:
        keys = [None, None, shared, None, shared, InvoiceId(uuid4()), None]
        session.store(*(KeyedByTag(id=uuid4(), key=key) for key in keys))
        await session.save_changes()
        for ordered in (
            session.query(KeyedByTag).order_by(k.key, k.id),
            session.query(KeyedByTag).order_by(k.key.desc(), k.id.desc()),
        ):
            expected = await ordered.to_list()
            assert len(expected) == len(keys)
            assert await pages(ordered) == expected


# Aggregates


class Paid(BaseModel):
    amount: int


class Balance(BaseModel):
    id: InvoiceId
    total: int = 0

    @applies
    def on_paid(self, event: Paid) -> None:
        self.total += event.amount


@pytest.mark.baseline(
    "ValueTypeTests.value_type_regressions.fetch_for_writing_with_identity_map_and_strong_typed_guid_id",
    "ValueTypeTests.value_type_regressions.fetch_for_writing_twice_with_identity_map_and_strong_typed_guid_id",
)
async def test_fetching_for_writing_in_an_identity_session(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    store = DocumentStore(marten_databases.new(options), options)
    store.projections.snapshot(Balance, SnapshotLifecycle.INLINE)
    async with store, store.identity_session() as session:
        balance_id = InvoiceId(uuid4())
        session.events.start_stream(balance_id.root, Paid(amount=1), aggregate=Balance)
        await session.save_changes()
        for total in (1, 11):
            stream = await session.events.fetch_for_writing(Balance, balance_id.root)
            assert stream.aggregate == Balance(id=balance_id, total=total)
            stream.append(Paid(amount=10))
            await session.save_changes()
        found = await session.load(Balance, balance_id)
        assert found is not None
        assert found.total == 21
