"""Queries that .NET Marten once got wrong. From ``LinqTests``."""

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field, JsonValue

from pymarten import AutoCreate, Casing, DocumentStore, Index, JsonOptions, StoreOptions
from tests.database import MartenDatabases
from tests.loose import each, fields

TREES = "LinqTests.query_with_inheritance"
type NewStore = Callable[..., DocumentStore]


@pytest.fixture
def new_store(marten_databases: MartenDatabases) -> NewStore:
    def new(**settings: Any) -> DocumentStore:  # noqa: ANN401
        settings = {"schema": f"regr_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE, **settings}
        return DocumentStore(marten_databases.empty(), StoreOptions(**settings))

    return new


class Smurf(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    ability: str = ""


class PapaSmurf(Smurf):
    pass


class BrainySmurf(PapaSmurf):
    pass


class PapySmurf(PapaSmurf):
    pass


@pytest.mark.baseline(
    f"{TREES}.get_all_subclasses_of_an_interface_and_instantiate_them",
    f"{TREES}.get_all_subclasses_of_an_interface_and_instantiate_them_async",
    f"{TREES}.get_all_subclasses_of_an_interface",
    "LinqTests.sub_class_hierarchies.get_all_subclasses_of_a_subclass",
)
async def test_a_class_in_the_middle(new_store: NewStore) -> None:
    async with new_store() as store, store.lightweight_session() as session:
        store.documents.register(Smurf, subclasses=[PapaSmurf, BrainySmurf, PapySmurf])
        smurf, papa = Smurf(ability="Follow the herd"), PapaSmurf(ability="Lead")
        brainy, papy = BrainySmurf(ability="Invent"), PapySmurf(ability="Lead")
        session.store(smurf, papa, brainy, papy)
        await session.save_changes()
        assert await session.query(Smurf).count() == 4
        found = await session.query(PapaSmurf).order_by(fields(PapaSmurf).ability).to_list()
        assert found[0] == brainy
        assert {type(each) for each in found} == {PapaSmurf, BrainySmurf, PapySmurf}
        assert await session.query(BrainySmurf).to_list() == [brainy]


class Account(BaseModel):
    id: int
    name: str


class Activity(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    account: int = 0


class StatusActivity(Activity):
    text: str = ""


@pytest.mark.baseline(
    "LinqTests.Bug_276_Query_by_abstract_type_in_hierarchy.persist_and_load_subclass_with_abstract_parent",
    "LinqTests.Bug_490_hierarchy_and_include.load_abstract_type_with_include",
    "LinqTests.Bug_490_hierarchy_and_include.load_abstract_type_with_include_async",
)
async def test_related_documents_of_a_subclass(new_store: NewStore) -> None:
    async with new_store() as store:
        store.documents.register(Activity, subclasses=[StatusActivity])
        activity, account = StatusActivity(text="testing", account=1), Account(id=1, name="Paul")
        async with store.identity_session() as session:
            session.store(activity, account)
            await session.save_changes()
            assert await session.load(Activity, activity.id) is activity
            assert await session.load(StatusActivity, activity.id) is activity
        async with store.query_session() as query:
            accounts: dict[int, Account] = {}
            found = await query.query(Activity).include(Account, accounts, on=fields(Activity).account).to_list()
            assert found == [activity]
            assert accounts == {1: account}


class Paper(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int


class Invoice(Paper):
    pass


@pytest.mark.baseline("LinqTests.hierarchy_regressions.performs_soft_delete_then_store_operations_in_order")
async def test_a_deleted_document_makes_room(new_store: NewStore) -> None:
    unique = Index("number", unique=True, where="mt_deleted = false")
    async with new_store() as store, store.lightweight_session() as session:
        store.documents.register(Paper, subclasses=[Invoice], soft_deleted=True, indexes=[unique])
        old, new = Invoice(number=1), Invoice(number=1)
        session.store(old)
        await session.save_changes()
        session.delete(old)
        session.store(new)
        await session.save_changes()
        assert await session.query(Paper).to_list() == [new]


class Loose(BaseModel):
    id: int
    data: dict[str, JsonValue] = {}
    name: str = ""
    items: list[JsonValue] = []


@pytest.mark.baseline(
    "LinqTests.dictionary_regressions.try_to_query_through_dictionary_and_do_not_blow_up",
    "LinqTests.dictionary_regressions.broken_linq_condition_3",
    "LinqTests.child_collection_regressions.can_query_when_string_array_local_is_method_initialised",
    "LinqTests.child_collection_regressions.can_query_when_collection_expression_has_convert_wrapper",
    "LinqTests.string_compare_operator.string_compare_works",
)
async def test_values_from_elsewhere(new_store: NewStore) -> None:
    d = fields(Loose)
    async with new_store() as store, store.lightweight_session() as session:
        names = "Apple", "Banana", "Cherry", "Durian"
        session.store(*(Loose(id=n, data={"hello": n}, name=name) for n, name in enumerate(names, start=1)))
        await session.save_changes()
        query = session.query(Loose).order_by(d.id).select(d.id)
        assert await query.where(d.data["hello"] == 3).to_list() == [3]
        for given in (["Apple", "Durian"], ("Apple", "Durian"), {"Apple", "Durian"}, (n for n in ("Apple", "Durian"))):
            assert await query.where(d.name.in_(given)).to_list() == [1, 4]
        assert await query.where(d.name > "Cherry").to_list() == [4]


OPEN: dict[int, JsonValue] = {1: 3, 2: 3.0, 3: 2.5, 4: "3", 5: True, 6: None, 7: [3], 8: "text", 9: 2**40, 10: False}


async def test_values_that_can_be_of_any_kind(new_store: NewStore) -> None:
    """A number only equals a number, and is less or greater than numbers alone. As in .NET, a text equals what the JSON
    looks like as text, so also a number.
    """
    d, item = fields(Loose), each(fields(Loose).items)
    v = d.data["x"]
    async with new_store() as store, store.lightweight_session() as session:
        session.store(*(Loose(id=n, data={"x": value}, items=[value]) for n, value in OPEN.items()), Loose(id=11))
        await session.save_changes()
        query = session.query(Loose).order_by(d.id).select(d.id)
        for condition, expected in (
            (v == 3, [1, 2]),
            (v == Decimal("2.5"), [3]),
            (v == 2.5, [3]),
            (v == True, [5]),  # noqa: E712
            (v == False, [10]),  # noqa: E712
            (v == "3", [1, 4]),
            (v == "text", [8]),
            (v.is_(None), [6, 11]),
            (v != 3, [3, 4, 5, 7, 8, 9, 10]),
            (v > 2.5, [1, 2, 9]),
            (v <= 3, [1, 2, 3]),
            (v.between(2, 3), [1, 2, 3]),
            (v.in_([3, "text", True]), [1, 2, 5, 8]),
            (v.in_([2.5, None]), [3, 6, 11]),
            (v.in_(["3", "text"]), [1, 4, 8]),
            (d.items.any(lambda x: x == 3), [1, 2]),
        ):
            assert await query.where(condition).to_list() == expected, str(expected)
        assert await session.query(Loose).join(item).where(item >= 3).order_by(d.id).select(d.id).to_list() == [1, 2, 9]


@pytest.mark.baseline(
    "LinqTests.select_regressions.projected_jsonelement_constant_is_parameterized_not_injected",
    "LinqTests.select_regressions.projected_jsonelement_constant_is_bound_as_parameter",
)
async def test_selected_constants_are_no_sql(new_store: NewStore) -> None:
    evil = "(select 1)) as evil, (select 1"
    d = fields(Loose)
    async with new_store() as store, store.lightweight_session() as session:
        session.store(Loose(id=1, name="first"))
        await session.save_changes()
        query = session.query(Loose).select(sa.literal(evil), d.name)
        assert await query.to_list() == [(evil, "first")]
        command = await query.to_command()
        assert "evil" not in command.sql
        assert evil in command.parameters.values()


class Meeting(BaseModel):
    id: int
    at: datetime
    day: date


@pytest.mark.baseline(
    "LinqTests.date_time_regressions.can_index_against_datetime_offset",
    "LinqTests.date_type_usage.can_index_against_datetime_offset",
)
async def test_an_index_on_a_time(new_store: NewStore) -> None:
    now, m = datetime.now(UTC), fields(Meeting)
    async with new_store() as store, store.lightweight_session() as session:
        store.documents.register(Meeting, indexes=[Index("at"), Index("day")])
        times = [now + timedelta(hours=hours) for hours in (24, 1, -2, -3, 2)]
        session.store(*(Meeting(id=n, at=at, day=at.date()) for n, at in enumerate(times, start=1)))
        await session.save_changes()
        assert await session.query(Meeting).where(m.at > now).order_by(m.at).select(m.id).to_list() == [2, 5, 1]
        assert (await store.storage.create_migration()).update_sql == ""


@pytest.mark.baseline("LinqTests.select_regressions.property_names_follow_the_serializer_naming_policy")
@pytest.mark.parametrize("casing", Casing)
async def test_names_in_json_of_documents(new_store: NewStore, casing: Casing) -> None:
    async with new_store(json=JsonOptions(casing=casing)) as store, store.lightweight_session() as session:
        session.store(Loose(id=1, name="first"))
        await session.save_changes()
        text = await session.query(Loose).json().to_text()
        name = "Name" if casing is Casing.DEFAULT else "name"
        assert f'"{name}"' in text
        assert text.lstrip().startswith("[")


class Named(BaseModel):
    system_id: str
    id: str


class Score(BaseModel):
    id: int
    category: str
    scores: dict[str, int]
    parent: int | None = None


KEYS = ["first", "second"]


@pytest.mark.baseline(
    "LinqTests.custom_identity_members.get_by_id_member_property",
    "LinqTests.custom_identity_members.get_by_id_property",
)
async def test_an_id_with_another_name(new_store: NewStore) -> None:
    n = fields(Named)
    async with new_store() as store, store.lightweight_session() as session:
        store.documents.register(Named, id_field="system_id")
        session.store(*(Named(id=own, system_id=key) for own, key in (("qwe", "123"), ("asd", "456"), ("zxc", "789"))))
        await session.save_changes()
        wanted = ["123", "456"]
        assert await session.query(Named).where(n.id.in_(wanted)).count() == 0
        assert await session.query(Named).where(n.system_id.in_(wanted)).count() == 2
        assert await session.load(Named, "123") == Named(id="qwe", system_id="123")


@pytest.mark.baseline(
    "LinqTests.where_clause_regressions.order_by_document_dictionary_by_static_array_key",
    "LinqTests.ordering_regressions.then_by_sql_extends_the_later_ordering",
    "LinqTests.ordering_regressions.order_by_inner_id_when_the_inner_key_is_not_id",
    "LinqTests.grouped_projection_ordering.order_by_sql_passes_through_after_a_grouped_projection",
    "LinqTests.grouped_projection_ordering.order_by_sql_passes_through_on_a_scalar_projection",
    "LinqTests.grouped_projection_ordering.an_unordered_grouped_projection_still_emits_no_ordering",
)
async def test_orders(new_store: NewStore) -> None:
    s, child = fields(Score), fields(Score, alias="child")
    scores = [
        Score(id=1, category="b", scores={"second": 5}),
        Score(id=2, category="a", scores={"second": 7}, parent=1),
        Score(id=3, category="b", scores={"second": 1}, parent=1),
        Score(id=4, category="a", scores={"second": 6}, parent=2),
    ]
    async with new_store() as store, store.lightweight_session() as session:
        session.store(*scores)
        await session.save_changes()
        query = session.query(Score)
        assert await query.order_by(s.scores[KEYS[1]].desc()).select(s.id).to_list() == [2, 4, 1, 3]
        by_sql = sa.text("CAST(d.data -> 'Scores' ->> 'second' as integer)")
        assert await query.order_by(s.category, by_sql).select(s.id).to_list() == [4, 2, 3, 1]
        children = query.outer_join(child, child.parent == s.id).where(child.id.is_not(None))
        assert await children.order_by(child.id).select(child.id).to_list() == [2, 3, 4]
        groups = query.group_by(s.category).select(s.category)
        assert await groups.order_by(sa.text("sum(CAST(d.data -> 'Scores' ->> 'second' as integer))")).to_list() == [
            "b",
            "a",
        ]
        assert "order by" not in (await groups.to_command()).sql.lower()


@pytest.mark.baseline(
    "LinqTests.include_with_stats_and_a_select_projection.a_projection_into_a_named_type_counts_every_match",
    "LinqTests.statistics_and_paged_list.can_use_json_streaming_with_statistics",
    "LinqTests.includes_with_filtering_on_included_documents.filter_included_documents_to_lambda",
    "LinqTests.includes_with_filtering_on_included_documents.filter_included_documents_to_list_with_compiled_query",
    "LinqTests.where_clause_regressions.Bug_3150_query_multiple_times",
)
async def test_a_page_with_related_documents(new_store: NewStore) -> None:
    s = fields(Score)

    class Summary(BaseModel):
        number: int
        name: str

    async with new_store() as store, store.lightweight_session() as session:
        session.store(*(Score(id=n, category="ab"[n % 2], scores={}, parent=n - 1) for n in range(1, 8)))
        await session.save_changes()
        for category in ("a", "b", "a"):
            related: list[Score] = []
            query = session.query(Score).where(s.id > 1).order_by(s.id)
            query = query.include(Score, related, s.category == category, on=s.parent)
            page = await query.select_as(Summary, number=s.id, name=s.category).to_page(1, 3)
            assert (page.items[0], page.total, len(page.items)) == (Summary(number=2, name="a"), 6, 3)
            assert related
            assert {each.category for each in related} == {category}
