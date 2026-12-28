"""Values of many kinds in conditions, orders and selections, compared with the same in Python."""

from collections.abc import AsyncIterator, Callable
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import AwareDatetime, BaseModel, ByteSize, EmailStr, Field, FutureDatetime, PastDate

from pymarten import (
    AutoCreate,
    Casing,
    DocumentStore,
    EnumStorage,
    FullTextIndex,
    Index,
    Int64,
    JsonOptions,
    MultipleDocumentsError,
    NoDocumentError,
    StoreOptions,
    TenancyStyle,
    text_search,
)
from pymarten.documents.mapping import unwrap
from tests.database import MartenDatabases
from tests.loose import each, fields


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"LinqTests.{group}.{name}" for name in names))


class Color(Enum):
    RED = 0
    BLUE = 1
    GREEN = 2


class Money(BaseModel):
    amount: Decimal
    currency: str = "EUR"


class Sub(BaseModel):
    amount: int = 0


class Line(BaseModel):
    sku: str = ""
    owner: UUID | None = None
    day: date | None = None
    subs: list[Sub] = []


class Deep(BaseModel):
    text: str | None = None
    deep: Deep | None = None


class Thing(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int
    rank: int | None = None
    big: Int64 = 0
    until: PastDate = date(2020, 1, 1)
    size: ByteSize = ByteSize(0)
    name: str = ""
    at: AwareDatetime = datetime(2024, 1, 1, tzinfo=UTC)
    day: date = date(2024, 1, 1)
    color: Color = Color.RED
    colors: list[Color] = []
    price: Money = Money(amount=Decimal(1))
    tags: list[str | None] = []
    ids: list[UUID] = []
    numbers: list[int] = []
    grid: list[list[int]] = []
    lines: list[Line] = []
    by_id: dict[UUID, UUID] = {}
    by_color: dict[Color, str] = {}
    colored: dict[str, Color] = {}
    deep: Deep | None = None
    owner_id: UUID | None = None


ABROAD = timezone(timedelta(hours=5, minutes=30))
U = [uuid4() for _ in range(5)]
THINGS = [
    Thing(
        number=1,
        rank=5,
        big=10**12,
        name="Item A",
        at=datetime(2024, 5, 1, 3, tzinfo=ABROAD),
        day=date(2024, 5, 1),
        tags=["tag-1", "tag-2"],
        ids=[U[0], U[1]],
        numbers=[1, 2, 3],
        grid=[[1, 2], [3, 4]],
        lines=[Line(sku="a", owner=U[0], subs=[Sub(amount=6), Sub(amount=99)]), Line(sku="b", subs=[Sub(amount=1)])],
        by_id={U[0]: U[1]},
        by_color={Color.BLUE: "x"},
        colored={"k": Color.GREEN},
        deep=Deep(deep=Deep(text="y")),
    ),
    Thing(
        number=2,
        name="Item B",
        until=date(2021, 1, 1),
        size=ByteSize(2**40),
        at=datetime(2024, 4, 30, 23, tzinfo=UTC),
        color=Color.BLUE,
        colors=[Color.RED],
        price=Money(amount=Decimal("9.99"), currency="USD"),
        tags=["tag-1", None],
        ids=[U[2]],
        numbers=[3, 4, 5],
        lines=[Line(sku="a", day=date(2024, 2, 2), subs=[Sub(amount=2), Sub(amount=7)])],
        by_id={U[0]: U[2]},
        deep=Deep(text="z"),
    ),
    Thing(
        number=3,
        rank=7,
        big=3,
        name="100% done",
        color=Color.GREEN,
        colors=[Color.BLUE, Color.GREEN],
        tags=["other"],
        ids=[U[1], U[3]],
        numbers=[5, 6],
        grid=[[3], [9, 1]],
        colored={"k": Color.RED},
        by_color={Color.GREEN: "g", Color.BLUE: "h"},
    ),
    Thing(number=4, rank=5, name="100 done", tags=[], lines=[Line(sku="c", owner=U[1])], deep=Deep()),
    Thing(number=5, name=r"path\to_file", day=date(2025, 1, 1), numbers=[2], deep=Deep(deep=Deep())),
]
t = fields(Thing)
WANTED = "Item A"
NOBODY: str | None = None


def text(item: str | None) -> str:
    return "" if item is None else item


type Case = tuple[sa.ColumnElement[bool], Callable[[Thing], bool]]
CASES: dict[str, Case] = {
    "a time elsewhere": (
        t.at < datetime(2024, 5, 1, 4, tzinfo=ABROAD),
        lambda x: x.at < datetime(2024, 5, 1, 4, tzinfo=ABROAD),
    ),
    "the same time": (
        t.at == datetime(2024, 4, 30, 21, 30, tzinfo=UTC),
        lambda x: x.at == datetime(2024, 4, 30, 21, 30, tzinfo=UTC),
    ),
    "a day": (t.day == date(2024, 5, 1), lambda x: x.day == date(2024, 5, 1)),
    "a past day": (t.until > date(2020, 6, 1), lambda x: x.until > date(2020, 6, 1)),
    "a size": (t.size > 2**35, lambda x: x.size > 2**35),
    "a big number": (t.big == 10**12, lambda x: x.big == 10**12),
    "money": (t.price.amount > Decimal("5.5"), lambda x: x.price.amount > Decimal("5.5")),
    "money and currency": (
        (t.price.amount == Decimal("9.990")) & (t.price.currency == "USD"),
        lambda x: x.price.amount == Decimal("9.99") and x.price.currency == "USD",
    ),
    "a constant or a field": (sa.or_(sa.literal(not WANTED), t.name == WANTED), lambda x: x.name == WANTED),
    "nested logic": (
        (sa.false() | (sa.true() & t.lines.any(lambda line: line.sku.contains("a")))) & sa.true(),
        lambda x: any("a" in line.sku for line in x.lines),
    ),
    "one of the ids": (t.ids.any(lambda item: item.in_([U[1], U[4]])), lambda x: bool({U[1], U[4]} & {*x.ids})),
    "none of the ids": (~t.ids.any(lambda item: item.in_([U[1], U[4]])), lambda x: not {U[1], U[4]} & {*x.ids}),
    "one of the numbers": (t.numbers.any(lambda item: item.in_([2, 6])), lambda x: bool({2, 6} & {*x.numbers})),
    "one of the texts": (
        t.tags.any(lambda item: item.in_(["tag-2", "other"])),
        lambda x: bool({"tag-2", "other"} & {*x.tags}),
    ),
    "the numbers have 3": (t.numbers.contains(3), lambda x: 3 in x.numbers),
    "all of a set": (t.numbers.contains_all({3, 5}), lambda x: {3, 5} <= {*x.numbers}),
    "within a set": (t.numbers.is_subset_of({2, 3, 1, 9}), lambda x: {*x.numbers} <= {2, 3, 1, 9}),
    "empty": (t.tags.length() == 0, lambda x: not x.tags),
    "not empty": (t.lines.any(), lambda x: bool(x.lines)),
    "neither empty": (t.lines.any() & t.numbers.any(), lambda x: bool(x.lines and x.numbers)),
    "how many": (t.numbers.length() > 2, lambda x: len(x.numbers) > 2),
    "how many deep inside": (
        t.lines.any(lambda line: line.subs.length() == 2),
        lambda x: any(len(line.subs) == 2 for line in x.lines),
    ),
    "all deep inside": (
        t.lines.any(lambda line: line.subs.all(lambda sub: sub.amount > 5)),
        lambda x: any(all(sub.amount > 5 for sub in line.subs) for line in x.lines),
    ),
    "any deep inside": (
        t.lines.any(lambda line: line.subs.any(lambda sub: sub.amount == 7)),
        lambda x: any(sub.amount == 7 for line in x.lines for sub in line.subs),
    ),
    "starts": (t.tags.any(lambda x: x.startswith("tag-1")), lambda x: any(text(y).startswith("tag-1") for y in x.tags)),
    "all start": (t.tags.all(lambda x: x.startswith("tag")), lambda x: all(text(y).startswith("tag") for y in x.tags)),
    "another number": (t.numbers.any(lambda n: n != 3), lambda x: any(n != 3 for n in x.numbers)),
    "a day of a line": (
        t.lines.any(lambda line: line.day == date(2024, 2, 2)),
        lambda x: any(line.day == date(2024, 2, 2) for line in x.lines),
    ),
    "a place in a grid": (t.grid[1][0] == 3, lambda x: len(x.grid) > 1 and x.grid[1][0] == 3),
    "an id under an id": (t.by_id[U[0]] == U[2], lambda x: x.by_id.get(U[0]) == U[2]),
    "an enum as key": (t.by_color.has_key(Color.BLUE), lambda x: Color.BLUE in x.by_color),
    "an enum under a key": (t.colored["k"] == Color.GREEN, lambda x: x.colored.get("k") == Color.GREEN),
    "one of the enums": (t.color.in_([Color.RED, Color.GREEN]), lambda x: x.color in {Color.RED, Color.GREEN}),
    "an enum in a list": (t.colors.contains(Color.GREEN), lambda x: Color.GREEN in x.colors),
    "nothing there": (t.deep == None, lambda x: x.deep is None),  # noqa: E711
    "something there": (t.deep != None, lambda x: x.deep is not None),  # noqa: E711
    "nothing deeper": (
        t.deep.deep.text == None,  # noqa: E711
        lambda x: x.deep is None or x.deep.deep is None or x.deep.deep.text is None,
    ),
    "something deeper": (
        t.deep.deep.text != None,  # noqa: E711
        lambda x: x.deep is not None and x.deep.deep is not None and x.deep.deep.text is not None,
    ),
    "not that rank": (~(t.rank > 6), lambda x: x.rank is not None and not x.rank > 6),
    "a percent sign": (t.name.contains("100%"), lambda x: "100%" in x.name),
    "an underscore": (t.name.endswith("to_file"), lambda x: x.name.endswith("to_file")),
    "a backslash": (t.name.contains("\\t"), lambda x: "\\t" in x.name),
    "another alphabetical order": (t.name > "Item A", lambda x: x.number in {2, 5}),
}


@pytest.fixture(params=[JsonOptions(), JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING)])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"values_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=request.param)
    async with DocumentStore(marten_databases.empty(), options) as store:
        async with store.lightweight_session() as session:
            session.store(*THINGS)
            await session.save_changes()
        yield store


@marks("against_date_time_offset", "query_against_date_time_offset_that_is_not_universal_time")
@marks("number_filtering", "can_query_by_BigInteger")
@marks("string_matching_regressions", "broken_linq_condition_4")
@marks("nested_boolean_logic", "TestModalOrQuery")
@marks(
    "query_against_child_collections",
    "bug_3392_can_with_deeper_boolean_nesting",
    "query_against_number_IList",
    "query_against_number_IEnumerable",
)
@marks("is_one_of_operator", "can_query_against_guids_list", "can_query_against_guids_with_not_operator_list")
@marks("is_super_set_of_operator", "Can_query_by_hashset")
@marks("is_subset_of_operator", "Can_query_by_hashset")
@marks("child_collection_is_empty_or_any", "is_empty_with_value_collection", "is_not_empty_with_value_collection")
@marks("child_collection_queries", "is_empty_with_object_collection")
@marks("is_empty_operator", "use_is_empty")
@marks("count_for_child_collections", "GivenTwoLevelsOfChildCollections_WhenCountCalled_ThenReturnsProperCount")
@marks(
    "jsonpath_string_all_contains_filters",
    "scalar_string_collection_starts_with",
    "scalar_string_collection_all_with_null_entry",
    "nested_all_inside_any_does_not_flatten",
)
@marks("jsonpath_any_filters", "value_collection_inequality_is_now_supported")
@marks("dictionary_usage", "dict_guid_can_query_using_containsKVP")
@marks(
    "dictionary_bugs",
    "query_by_contains_key_using_enum_as_key_with_enum_as_integer",
    "filter_on_enum_of_dictionary_with_string_storage",
)
@marks("multi_level_is_null_querying", "CanQueryNullNotNullAtArbitraryDepth")
@marks("sql_null_semantics_in_comparisons", "negated_comparison_on_a_nullable_number_does_not_match_a_null_member")
@marks(
    "Bug_money_value_object_misdetected_as_strong_typed_id",
    "linq_can_resolve_nested_member_access_on_multi_property_record_struct",
)
@marks("collection_indexing", "variable_index_reduces_to_constant")
@marks("using_containment_operator_in_linq_Tests", "query_by_date")
@marks("using_containment_operator_in_linq_with_camel_casing_Tests", "query_by_date")
@pytest.mark.parametrize("name", CASES)
async def test_conditions(store: DocumentStore, name: str) -> None:
    condition, check = CASES[name]
    async with store.query_session() as session:
        found = await session.query(Thing).where(condition).order_by(t.number).select(t.number).to_list()
    assert found == [thing.number for thing in THINGS if check(thing)]


@marks("select_clauses", "run_query")
@marks("select_regressions", "can_select", "the_computed_projection_runs_in_sql")
@marks("select_custom_store_regressions", "should_be_able_select_dictionary")
@marks("nullable_types", "project_a_list_of_nullable_scalars")
@marks("Bug_479_select_datetime_fields", "select_date_time_as_utc", "select_date_time_offset")
@marks("date_type_usage", "can_select_DateTimeOffset_and_will_return_localtime")
@marks("casing_support", "serializer_casing_should_work_with_selects_STJ")
@marks("select_clause_usage", "use_select_in_query_for_one_object_property")
async def test_selections(store: DocumentStore) -> None:
    cases: list[tuple[Any, Callable[[Thing], object]]] = [
        (t.name, lambda x: x.name),
        (t.rank, lambda x: x.rank),
        (t.at, lambda x: x.at),
        (t.day, lambda x: x.day),
        (t.until, lambda x: x.until),
        (t.size, lambda x: x.size),
        (t.color, lambda x: x.color),
        (t.colors, lambda x: x.colors),
        (t.price, lambda x: x.price),
        (t.price.amount, lambda x: x.price.amount),
        (t.by_id, lambda x: x.by_id),
        (t.by_color, lambda x: x.by_color),
        (t.lines, lambda x: x.lines),
        (t.deep, lambda x: x.deep),
        (t.number * 2 + 1, lambda x: x.number * 2 + 1),
        (t.numbers.length(), lambda x: len(x.numbers)),
    ]
    async with store.query_session() as session:
        for selection, value in cases:
            query = session.query(Thing).order_by(t.number)
            assert await query.select(selection).to_list() == [value(thing) for thing in THINGS]
        both = await query.select_as(Money, amount=t.price.amount, currency=t.name).to_list()
        assert both == [Money(amount=x.price.amount, currency=x.name) for x in THINGS]


@marks("ordering_regressions", "can_query_with_this_combination")
@marks("order_by_clauses", "run_query")
async def test_orders(store: DocumentStore) -> None:
    def rank(thing: Thing) -> tuple[bool, int]:
        return thing.rank is None, thing.rank or 0  # PostgreSQL has nulls at the end.

    orders: list[tuple[list[Any], list[Thing]]] = [
        ([t.rank, t.number.desc()], sorted(sorted(THINGS, key=lambda x: -x.number), key=rank)),
        ([t.at, t.number], sorted(THINGS, key=lambda x: (x.at, x.number))),
        ([t.price.amount.desc(), t.number], sorted(THINGS, key=lambda x: (-x.price.amount, x.number))),
        ([t.numbers.length(), t.number], sorted(THINGS, key=lambda x: (len(x.numbers), x.number))),
        ([t.number % 3, t.number], sorted(THINGS, key=lambda x: (x.number % 3, x.number))),
    ]
    async with store.query_session() as session:
        for order, expected in orders:
            found = await session.query(Thing).order_by(*order).select(t.number).to_list()
            assert found == [thing.number for thing in expected]


@marks("select_many", "select_many_with_select_transformation")
@marks(
    "select_many_regressions",
    "two_projections_with_operators_between",
    "child_documents_to_a_scalar",
    "int_values_to_a_scalar",
    "scalar_then_where_order_and_take",
    "child_documents_unordered",
)
@marks("jsonpath_string_all_contains_filters", "collection_filter_after_select_many_now_works")
@marks(
    "querying_through_n_deep_sub_collections",
    "query_inside_of_child_collections_collection",
    "query_inside_of_child_collections_collection_2",
)
async def test_items(store: DocumentStore) -> None:
    line, number = each(t.lines), each(t.numbers)
    lines = [x for thing in THINGS for x in thing.lines]
    numbers = [n for thing in THINGS for n in thing.numbers]
    async with store.query_session() as session:
        flat, values = session.query(Thing).join(line), session.query(Thing).join(number)
        assert sorted(await flat.select(line.sku).to_list()) == sorted(x.sku for x in lines)
        rich = await flat.where(line.subs.any(lambda sub: sub.amount > 90)).select(line).to_list()
        assert rich == [x for x in lines if any(sub.amount > 90 for sub in x.subs)]
        found = await values.where(number % 7 > 1).order_by(number % 7 * 10).select(number % 7 * 10).to_list()
        assert found == sorted(n % 7 * 10 for n in numbers if n % 7 > 1)
        limited = await values.where(number > 1).order_by(number.desc()).limit(3).select(number + 100).to_list()
        assert limited == sorted((n + 100 for n in numbers if n > 1), reverse=True)[:3]
        sub = each(line.subs)
        assert sorted(await flat.join(sub).select(sub.amount).to_list()) == sorted(
            s.amount for x in lines for s in x.subs
        )


class Owner(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str


@marks("include_regressions", "can_do_include_with_full_text_search", "can_do_include_with_full_text_search_async")
@marks("contains_regressions", "should_be_able_to_query_with_multiple_list_items_and_have_include")
async def test_included_documents(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(schema=f"values_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Thing, indexes=[FullTextIndex("name")])
        owners = [Owner(name=name) for name in ("one", "two", "three")]
        things = [
            Thing(number=n, name=f"some content {n}", owner_id=owner.id, ids=[owner.id, owners[0].id])
            for n, owner in enumerate(owners)
        ]
        async with store.lightweight_session() as session:
            session.store(*owners, *things, Thing(number=9, name="else"))
            await session.save_changes()
        async with store.query_session() as query:
            found: dict[UUID, Owner] = {}
            search = query.query(Thing).where(text_search(t, "content"), t.number > 0)
            assert await search.include(Owner, found, on=t.owner_id).count() == 2
            assert len(await search.include(Owner, found, on=t.owner_id).to_list()) == 2
            assert found == {owner.id: owner for owner in owners[1:]}
            several: list[Owner] = []
            holding = query.query(Thing).where(t.ids.contains_all([owners[0].id, owners[2].id]))
            assert await holding.include(Owner, several, on=t.ids).select(t.number).to_list() == [2]
            assert {owner.name for owner in several} == {"one", "three"}


@marks("to_list_operator", "use_to_list_async_in_query", "should_return_empty_list")
@marks("any_operator", "any_hit_with_more_than_one_match", "any_hit_with_more_than_one_match_async")
async def test_how_many_are_found(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Thing)
        nothing = query.where(t.number == 77)
        assert (await nothing.to_list(), await nothing.exists(), await nothing.count()) == ([], False, 0)
        assert await query.exists()
        assert await nothing.first() is None
        with pytest.raises(NoDocumentError):
            await nothing.one()
        with pytest.raises(MultipleDocumentsError):
            await query.one()


@marks("when_compiled_queries_are_used_in_multi_tenancy", "compile_query_honors_the_current_tenant")
@marks(
    "query_with_multiple_where_clauses_and_soft_deletes_configured",
    "TestMultipleWhereClausesWithSoftDeleteConfigured",
    "TestMultipleWhereClausesWithoutSoftDeleteConfigured",
)
@pytest.mark.parametrize("soft", [True, False])
async def test_several_conditions_and_tenants(marten_databases: MartenDatabases, *, soft: bool) -> None:
    options = StoreOptions(
        schema=f"values_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Owner, soft_deleted=soft)
        o = fields(Owner)
        for tenant in ("a", "b"):
            async with store.lightweight_session(tenant=tenant) as session:
                gone = Owner(name="x gone")
                session.store(Owner(name=f"x {tenant}"), Owner(name=f"y {tenant}"), gone)
                await session.save_changes()
                session.delete(gone)
                await session.save_changes()
        for tenant in ("a", "b", "c"):
            async with store.query_session(tenant=tenant) as reading:
                query = (
                    reading.query(Owner).where(o.name.startswith("x")).where(o.name.endswith(tenant) | (o.name == ""))
                )
                expected = [] if tenant == "c" else [f"x {tenant}"]
                assert await query.select(o.name).to_list() == expected


class Appointment(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    at: AwareDatetime | None = None
    ends: FutureDatetime | None = None
    since: PastDate
    size: ByteSize = ByteSize(0)


async def test_types_of_pydantic_in_columns(marten_databases: MartenDatabases) -> None:
    """These say how to check a value. In the database, they are what they hold."""
    assert unwrap(EmailStr | None) == (str, False)
    options = StoreOptions(schema=f"values_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Appointment, duplicated=["at", "since", "size"], indexes=[Index("ends")])
        first = Appointment(at=datetime(2024, 5, 1, 3, tzinfo=ABROAD), since=date(2020, 1, 1), size=ByteSize(2**40))
        second = Appointment(at=datetime(2024, 4, 30, 23, tzinfo=UTC), since=date(2021, 1, 1))
        async with store.lightweight_session() as session:
            session.store(second, first)
            await session.save_changes()
        await store.storage.assert_database_matches_configuration()
        a = fields(Appointment)
        async with store.query_session() as query:
            rows = await query.query_rows(
                (str, str),
                t"select attname::text, format_type(atttypid, null) from pg_attribute"
                t" where attrelid = {f'{options.schema}.mt_doc_appointment'}::regclass"
                t" and attname in ('at', 'since', 'size')",
            )
            assert dict(rows) == {"at": "timestamp with time zone", "since": "date", "size": "bigint"}
            every = query.query(Appointment)
            assert await every.order_by(a.at).to_list() == [first, second]
            assert await every.where(a.at > datetime(2024, 4, 30, 22, tzinfo=UTC)).to_list() == [second]
            assert await every.where(a.since < date(2020, 6, 1)).to_list() == [first]
            assert await every.where(a.size == 2**40).to_list() == [first]
