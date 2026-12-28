"""Ports the suites for LINQ. As there, the same query on plain lists tells what to expect."""

from collections.abc import AsyncIterator, Callable, Sequence
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import IntEnum
from itertools import pairwise, product
from typing import Any, NamedTuple
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field
from sqlalchemy import and_, func, not_, or_

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Int64,
    MultipleDocumentsError,
    NoDocumentError,
    Query,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import persist
from tests.database import MartenDatabases
from tests.loose import each, fields


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"Linq{suite}Compliance.{name}" for name in names))


class Color(IntEnum):
    RED = 0
    GREEN = 1
    BLUE = 2
    YELLOW = 3


class Inner(BaseModel):
    number: int = 0
    string: str = ""
    city: str = ""


class Grandchild(BaseModel):
    name: str


class Child(BaseModel):
    name: str
    number: int = 0
    double: float = 0
    active: bool = False
    tags: list[str] = []
    grandchildren: list[Grandchild] = []


class Target(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int = 0
    another: int = 0
    long: Int64 = 0
    double: float = 0
    decimal: Decimal = Decimal(0)
    flag: bool = False
    color: Color = Color.RED
    string: str = ""
    other_string: str = ""
    category: str = ""
    nullable_string: str | None = None
    nullable_number: int | None = None
    nullable_flag: bool | None = None
    nullable_decimal: Decimal | None = None
    nullable_moment: datetime | None = None
    other: UUID = UUID(int=0)
    inner: Inner | None = None
    children: list[Child] = []
    numbers: list[int] = []
    tags: list[str] = []
    grid: list[list[int]] = []
    moment: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    day: date = date(2026, 1, 1)
    at: time = time()
    span: timedelta = timedelta()


x: Any = fields(Target)
child: Any = each(x.children)
number: Any = each(x.numbers)
tag: Any = each(x.tags)

type Condition = Callable[[Any], Any]


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


async def run(store: DocumentStore, chain: Any) -> list[Any]:  # noqa: ANN401
    async with store.query_session() as session:
        results: list[Any] = await chain(session.query(Target)).to_list()
        return results


async def numbers_where(store: DocumentStore, *conditions: Any) -> list[int]:  # noqa: ANN401
    return await run(store, lambda q: q.where(*conditions).order_by(x.number).select(x.number))


# Conditions

NAMES = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"]
EIGHT = [
    Target(
        number=i,
        another=i * 3 % 5 + 2,
        long=i * 1_000_000,
        double=i * 1.5,
        decimal=i * Decimal("2.5"),
        flag=i % 3 != 0,
        color=Color(i % 4),
        string=NAMES[i - 1],
        other_string=NAMES[i - 1] if i % 2 == 0 else "zulu",
        nullable_number=None if i % 3 == 0 else i * 10,
        nullable_flag=None if i % 3 == 0 else i % 2 == 0,
        nullable_decimal=None if i % 4 == 0 else i * Decimal("1.25"),
        other=UUID(int=i),
        inner=Inner(number=i % 3, string=NAMES[8 - i], city="oslo" if i <= 4 else "rome"),
        numbers=[i, i * 2, 7 - i],
    )
    for i in range(1, 9)
]


@ports(
    "Where",
    "where_on_a_scalar_member_matches_linq_to_objects",
    "where_on_a_nullable_member_matches_linq_to_objects",
    "membership_in_a_captured_collection_matches_linq_to_objects",
    "membership_in_an_empty_collection_matches_nothing",
    "membership_in_a_large_collection_matches_what_a_small_one_does",
    "string_members_compare_to_each_other",
    "an_enum_compares_against_a_captured_variable",
)
@ports("ChildCollection", "where_on_an_index_matches_linq_to_objects")
@pytest.mark.parametrize("duplicated", [False, True], ids=["json", "columns"])
async def test_conditions(store: DocumentStore, *, duplicated: bool) -> None:
    if duplicated:
        store.documents.register(
            Target, duplicated=["number", "string", "color", "flag", "decimal", "nullable_number", "inner.number"]
        )
    await persist(store, *EIGHT)
    large = [*range(1000, 4000), 3, 7]
    # These mean the same for a field as for its value.
    both: list[Condition] = [
        lambda t: t.number == 3,
        lambda t: t.number != 3,
        lambda t: t.number > 3,
        lambda t: t.number <= 3,
        lambda t: 2 == t.number,  # noqa: SIM300
        lambda t: 3 < t.number,  # noqa: SIM300
        lambda t: t.long > 4_000_000,
        lambda t: t.long == 3_000_000,
        lambda t: t.double >= 9.0,
        lambda t: t.double == 6.0,
        lambda t: t.decimal > Decimal(10),
        lambda t: t.decimal != Decimal("12.50"),
        lambda t: t.flag == True,  # noqa: E712
        lambda t: t.flag == False,  # noqa: E712
        lambda t: t.color == Color.GREEN,
        lambda t: t.color != Color.GREEN,
        lambda t: t.inner.number == 2,
        lambda t: t.inner.city == "oslo",
        lambda t: t.number % 2 == 0,
        lambda t: 0 == t.number % 2,  # noqa: SIM300
        lambda t: t.number == t.another,
        lambda t: t.number < t.another,
        lambda t: t.number >= t.another,
        lambda t: t.string != "charlie",
        lambda t: t.string == t.other_string,
        lambda t: t.string != t.other_string,
        lambda t: t.nullable_number == 20,
        lambda t: t.nullable_number == None,  # noqa: E711
        lambda t: t.nullable_number != None,  # noqa: E711
        lambda t: t.nullable_flag == True,  # noqa: E712
        lambda t: t.nullable_decimal == None,  # noqa: E711
        lambda t: t.numbers[1] == 4,
        lambda t: t.numbers[0] == 3,
    ]
    pairs: list[tuple[Any, Condition]] = [
        *((condition(x), condition) for condition in both),
        *((not_(condition(x)), lambda t, condition=condition: not condition(t)) for condition in both[:26]),
        (x.flag, lambda t: t.flag),
        (~x.flag, lambda t: not t.flag),
        (and_(x.number > 2, x.flag), lambda t: t.number > 2 and t.flag),
        (or_(x.number == 1, x.string == "hotel"), lambda t: t.number == 1 or t.string == "hotel"),
        (and_(or_(x.number < 3, x.number > 6), x.flag), lambda t: (t.number < 3 or t.number > 6) and t.flag),
        (not_(and_(x.number > 2, x.flag)), lambda t: not (t.number > 2 and t.flag)),
        (not_(or_(x.number == 1, x.flag)), lambda t: not (t.number == 1 or t.flag)),
        (not_(or_(not_(x.number > 4), x.number == 7)), lambda t: t.number > 4 and t.number != 7),
        (x.nullable_number > 15, lambda t: (t.nullable_number or 0) > 15),
        (x.number.in_({2, 4, 7}), lambda t: t.number in {2, 4, 7}),
        (x.number.not_in((2, 4)), lambda t: t.number not in {2, 4}),
        (x.string.in_(["alpha", "echo"]), lambda t: t.string in {"alpha", "echo"}),
        (x.color.in_([Color.BLUE, Color.RED]), lambda t: t.color in {Color.BLUE, Color.RED}),
        (~x.color.in_([Color.BLUE, Color.RED]), lambda t: t.color not in {Color.BLUE, Color.RED}),
        (x.decimal.in_([5, Decimal("12.5")]), lambda t: t.number in {2, 5}),
        (x.double.in_([1.5, 3]), lambda t: t.number in {1, 2}),
        (x.other.in_([UUID(int=3), UUID(int=6)]), lambda t: t.number in {3, 6}),
        (x.inner.number.in_([0, 2]), lambda t: t.inner.number in {0, 2}),
        (x.number.in_(large), lambda t: t.number in large),
    ]
    async with store.query_session() as session:
        query = session.query(Target).order_by(x.number).select(x.number)
        for condition, expected in pairs:
            wanted = [t.number for t in EIGHT if expected(t)]
            assert 0 < len(wanted) < len(EIGHT)
            assert await query.where(condition).to_list() == wanted, str(await query.where(condition).to_command())
        assert await query.where(x.number.in_([])).to_list() == []
        assert await query.where(x.color.in_([])).to_list() == []
        assert len(await query.where(x.number.not_in([])).to_list()) == 8
        ids = [uuid4() for _ in range(3000)]
        assert await query.where(x.id.in_(ids)).to_list() == []
        assert await query.where(x.id.in_([*ids, EIGHT[1].id, EIGHT[4].id])).to_list() == [2, 5]


@ports(
    "Where",
    "chained_where_clauses_are_anded",
    "negating_a_compound_predicate",
    "an_or_nested_under_an_and_keeps_its_grouping",
    "a_nested_object_is_null_only_when_it_is_null",
)
async def test_combined_conditions(store: DocumentStore) -> None:
    await persist(
        store,
        Target(number=1, flag=True, string="frodo", inner=Inner(number=5, city="oslo")),
        Target(number=2, string="samwise", inner=Inner()),
        Target(number=3, string="merry"),
        Target(number=4, flag=True, string="pippin"),
    )
    frodo, samwise = x.string == "frodo", x.string == "samwise"
    assert await run(store, lambda q: q.where(x.flag).where(frodo).where(x.number < 9).select(x.number)) == [1]
    assert await numbers_where(store, ~and_(frodo, x.number == 1)) == [2, 3, 4]
    assert await numbers_where(store, ~or_(frodo, x.number == 2)) == [3, 4]
    assert await numbers_where(store, and_(x.flag, or_(frodo, samwise))) == [1]
    assert await numbers_where(store, or_(and_(x.flag, frodo), samwise)) == [1, 2]
    assert await numbers_where(store, x.flag, ~or_(frodo, x.string == "merry")) == [4]
    assert await numbers_where(store, x.inner == None) == [3, 4]  # noqa: E711
    assert await numbers_where(store, ~(x.inner == None)) == [1, 2]  # noqa: E711
    assert await numbers_where(store, x.inner != None, x.inner.number == 5) == [1]  # noqa: E711


# Text


@ports(
    "String",
    "string_equals_a_constant",
    "string_not_equals_a_constant",
    "contains_starts_with_and_ends_with",
    "negated_string_methods_are_the_complement",
    "plain_comparisons_and_string_methods_are_case_sensitive",
    "string_methods_with_ordinal_ignore_case",
    "equals_with_a_string_comparison",
    "to_lower_and_to_upper_in_a_predicate",
    "to_lower_folds_rows_that_differ_only_by_case",
    "trim_in_a_predicate",
    "chained_string_methods_compose",
    "length_in_a_predicate_counts_every_character",
    "length_can_be_ordered_and_projected",
    "is_null_or_empty",
    "is_null_or_white_space_counts_tabs_and_line_breaks",
    "compare_to_against_a_constant",
    "comparing_two_string_members",
)
async def test_text(store: DocumentStore) -> None:
    texts = ["Alice Smith", "alice", "  alice  ", "", "\t\r\n ", "BOB", "bob", "x%_y", "name-10", "name-2"]
    await persist(store, *(Target(number=i, string=text, nullable_string=text) for i, text in enumerate(texts)))
    await persist(store, Target(number=10, string="null", other_string="null"))
    s = x.string
    pairs: list[tuple[Any, Callable[[str], bool]]] = [
        (s == "alice", lambda t: t == "alice"),
        (s != "alice", lambda t: t != "alice"),
        (s.contains("lic"), lambda t: "lic" in t),
        (~s.contains("lic"), lambda t: "lic" not in t),
        (s.contains("%_"), lambda t: "%_" in t),
        (s.startswith("Al"), lambda t: t.startswith("Al")),
        (~s.startswith("a"), lambda t: not t.startswith("a")),
        (s.endswith("ob"), lambda t: t.endswith("ob")),
        (~s.endswith("b"), lambda t: not t.endswith("b")),
        (s.icontains("LIC"), lambda t: "lic" in t.lower()),
        (s.istartswith("B"), lambda t: t.lower().startswith("b")),
        (~s.istartswith("B"), lambda t: not t.lower().startswith("b")),
        (s.iendswith("SMITH"), lambda t: t.lower().endswith("smith")),
        (func.lower(s) == "bob", lambda t: t.lower() == "bob"),
        (func.upper(s) == "BOB", lambda t: t.upper() == "BOB"),
        (func.trim(s) == "alice", lambda t: t.strip() == "alice"),
        (func.lower(func.trim(s)).startswith("ali"), lambda t: t.strip().lower().startswith("ali")),
        (func.length(s) > 5, lambda t: len(t) > 5),
        (func.length(s) == 9, lambda t: len(t) == 9),
        (and_(s > "name-10", s < "name-3"), lambda t: "name-10" < t < "name-3"),
        (s >= "name-10", lambda t: t >= "name-10"),
        (s == x.other_string, lambda t: t in {"", "null"} and t != ""),
    ]
    for condition, expected in pairs[:-1]:
        wanted = [i for i, text in enumerate([*texts, "null"]) if expected(text)]
        assert wanted
        if condition is pairs[20][0]:
            continue  # How letters and digits sort depends on the database.
        assert await numbers_where(store, condition) == wanted
    assert await numbers_where(store, s == x.other_string) == [3, 10]
    empty = or_(x.nullable_string == None, x.nullable_string == "")  # noqa: E711
    assert await numbers_where(store, empty) == [3, 10]
    blank = or_(x.nullable_string == None, x.nullable_string.regexp_match(r"^\s*$"))  # noqa: E711
    assert await numbers_where(store, blank) == [3, 4, 10]
    assert await numbers_where(store, ~blank) == [0, 1, 2, 5, 6, 7, 8, 9]
    lengths = await run(store, lambda q: q.order_by(func.length(s).desc()).select(func.length(s)))
    assert lengths == sorted((len(text) for text in [*texts, "null"]), reverse=True)


# Dates


@ports(
    "Date",
    "date_time_comparison_operators",
    "date_time_offset_ranges_compare_instants_across_offsets",
    "a_nullable_date_has_value_or_a_comparison",
    "date_parts_are_read_at_the_values_own_offset",
    "a_date_part_of_a_nullable_date",
    "a_date_part_can_be_ordered_and_projected",
    "a_projected_date_time_offset_is_the_stored_instant",
    "date_only_and_time_only_members_project",
    "a_time_span_member_projects",
    "an_object_projection_keeps_the_kind_of_a_utc_date_time",
)
@pytest.mark.parametrize("duplicated", [False, True], ids=["json", "columns"])
async def test_moments(store: DocumentStore, *, duplicated: bool) -> None:
    if duplicated:
        store.documents.register(Target, duplicated=["moment", "nullable_moment", "day", "at", "span"])
    west, east = timezone(timedelta(hours=-5)), timezone(timedelta(hours=5, minutes=30))
    moments = [
        datetime(2025, 12, 31, 23, 30, 45, 999_000, tzinfo=west),
        datetime(2026, 1, 1, 2, 0, 7, tzinfo=UTC),
        datetime(2026, 1, 1, 9, 45, 0, tzinfo=east),
        datetime(2027, 11, 12, 13, 14, 15, tzinfo=UTC),
    ]
    targets = [
        Target(
            number=i,
            moment=moment,
            nullable_moment=moment if i % 2 else None,
            day=moment.date(),
            at=moment.time().replace(microsecond=0),
            span=timedelta(days=i, seconds=90),
        )
        for i, moment in enumerate(moments)
    ]
    await persist(store, *targets)
    pivot = datetime(2025, 12, 31, 23, 15, tzinfo=west)
    both: list[Condition] = [
        lambda t: t.moment == pivot.astimezone(UTC),
        lambda t: t.moment != pivot,
        lambda t: t.moment > pivot,
        lambda t: pivot >= t.moment,
        lambda t: t.day >= date(2026, 1, 1),
        lambda t: t.at < time(13, 14, 15),
        lambda t: t.span > timedelta(days=1),
        lambda t: t.moment.year == 2025,
        lambda t: t.moment.month == 12,
        lambda t: t.moment.day == 1,
        lambda t: t.moment.hour == 23,
        lambda t: t.moment.minute == 30,
        lambda t: t.moment.second == 45,
        lambda t: t.day.year == 2026,
        lambda t: t.day.month * 100 + t.day.day == 1112,
        lambda t: t.at.hour == 9,
        lambda t: t.at.minute + t.at.second == 7,
    ]
    for condition in both:
        wanted = [t.number for t in targets if condition(t)]
        assert await numbers_where(store, condition(x)) == wanted
    empty = x.nullable_moment == None  # noqa: E711
    assert await numbers_where(store, or_(empty, x.nullable_moment > moments[2])) == [0, 2, 3]
    assert await numbers_where(store, x.nullable_moment.year == 2027) == [3]
    values = [x.moment, x.nullable_moment, x.day, x.at, x.span, x.moment.year]
    rows = await run(store, lambda q: q.order_by(x.moment.year.desc(), x.number.desc()).select(*values))
    assert rows == [(t.moment, t.nullable_moment, t.day, t.at, t.span, t.moment.year) for t in reversed(targets)]
    assert all(row[0].tzinfo is not None for row in rows)
    for value, part in ((x.day, "hour"), (x.at, "year"), (x.number, "year")):
        with pytest.raises(AttributeError):
            getattr(value, part)


# Lists of a document


def one_to_six(i: int) -> Target:
    return Target(
        number=i,
        category="even" if i % 2 == 0 else "odd",
        numbers=[i, 10 - i, i * 3],
        tags=[f"t{i}", f"u{i % 3}"],
        grid=[[i, 7 - i], [i * 2, 10 - i]],
        children=[
            Child(name=f"c{7 - i}", number=i, double=-1 if i % 2 == 0 else 1, active=i % 2 == 0),
            Child(name=f"d{7 - i}", number=i + 3, double=-1, active=True, tags=["fuel"] if i == 4 else []),
            Child(name=f"e{i}", number=10 - i, double=i, grandchildren=[Grandchild(name="bill")] if i == 2 else []),
        ][: 3 if i < 6 else 0],
    )


@ports(
    "ChildCollection",
    "contains_on_a_scalar_collection_member",
    "contains_on_a_collection_member_combines_with_another_predicate",
    "the_count_property_of_a_list_member",
    "the_length_of_an_array_member",
    "bare_any_asks_whether_a_collection_holds_anything",
    "any_with_a_predicate_on_child_documents",
    "any_with_a_predicate_on_a_scalar_collection",
    "the_count_method_on_a_collection_member",
    "count_with_a_predicate_counts_only_the_matching_elements",
    "all_over_a_collection_member_is_vacuously_true_when_empty",
    "all_over_child_documents",
    "collection_predicates_two_levels_down",
    "where_on_an_index_matches_linq_to_objects",
    "order_by_an_index",
    "then_by_an_index",
    "select_an_index",
    "a_negative_index_is_refused",
)
async def test_lists(store: DocumentStore) -> None:
    targets = [one_to_six(i) for i in range(1, 7)]
    await persist(store, *targets)
    c, t = x.children, x.tags
    pairs: list[tuple[Any, Condition]] = [
        (t.contains("u1"), lambda d: "u1" in d.tags),
        (x.numbers.contains(6), lambda d: 6 in d.numbers),
        (and_(t.contains("u1"), x.number == 1), lambda d: d.number == 1),
        (or_(t.contains("u1"), x.number == 2), lambda d: d.number in {1, 2, 4}),
        (x.grid.any(lambda row: row.contains(6)), lambda d: any(6 in row for row in d.grid)),
        (c.length() == 3, lambda d: d.children),
        (c.any(), lambda d: d.children),
        (~c.any(), lambda d: not d.children),
        (c.any(lambda i: i.number == 6), lambda d: any(i.number == 6 for i in d.children)),
        (
            c.any(lambda i: and_(i.number == 6, i.double == -1)),
            lambda d: any(i.number == 6 and i.double == -1 for i in d.children),
        ),
        (~c.any(lambda i: i.number > 8), lambda d: not any(i.number > 8 for i in d.children)),
        (x.numbers.any(lambda n: n > 14), lambda d: any(n > 14 for n in d.numbers)),
        (t.any(lambda i: i.startswith("t2")), lambda d: d.number == 2),
        (c.count(lambda i: i.active) == 2, lambda d: sum(i.active for i in d.children) == 2),
        (c.count(lambda i: i.number > 4) == 0, lambda d: all(i.number <= 4 for i in d.children)),
        (x.numbers.count(lambda n: n > 5) > 1, lambda d: sum(n > 5 for n in d.numbers) > 1),
        (c.all(lambda i: i.number > 3), lambda d: all(i.number > 3 for i in d.children)),
        (c.all(lambda i: i.name != "d4"), lambda d: d.number != 3),
        (c.any(lambda i: i.tags.contains("fuel")), lambda d: d.number == 4),
        (c.any(lambda i: and_(i.tags.contains("fuel"), i.number < 7)), lambda _: False),
        (c.any(lambda i: i.grandchildren.any(lambda g: g.name == "bill")), lambda d: d.number == 2),
        (c.any(lambda i: i.grandchildren.count(lambda g: g.name == "bill") == 1), lambda d: d.number == 2),
        (x.numbers[1] > 6, lambda d: d.numbers[1] > 6),
        (t[1] == "u2", lambda d: d.tags[1] == "u2"),
        (x.grid[1][0] == 4, lambda d: d.grid[1][0] == 4),
        (~(x.grid[1][0] == 4), lambda d: d.grid[1][0] != 4),
        (c[1].number > 6, lambda d: d.children and d.children[1].number > 6),
        (c[0].name == "c3", lambda d: d.children and d.children[0].name == "c3"),
    ]
    for condition, expected in pairs:
        assert await numbers_where(store, condition) == [d.number for d in targets if expected(d)]
    orders: list[Condition] = [lambda d: d.numbers[1], lambda d: d.grid[1][0], lambda d: d.tags[0]]
    for key in orders:
        ordered = await run(store, lambda q, key=key: q.order_by(key(x).desc()).select(x.number))
        assert ordered == [d.number for d in sorted(targets, key=key, reverse=True)]
    then = await run(store, lambda q: q.order_by(x.category, x.grid[0][1]).select(x.number))
    assert then == [6, 4, 2, 5, 3, 1]
    rows = await run(store, lambda q: q.order_by(x.number).select(x.numbers[1], t[0], x.grid[1][0], c[1].name))
    assert rows == [
        (d.numbers[1], d.tags[0], d.grid[1][0], d.children[1].name if d.children else None) for d in targets
    ]
    with pytest.raises(ConfigurationError, match="start at 0"):
        x.numbers[-1]


# Aggregates and single results

TEN = [
    Target(
        number=i,
        long=i * 1000,
        double=i * 0.25,
        decimal=i * Decimal("1.1"),
        string="dbaceabcde"[i - 1],
        category=["red", "green", "blue"][i % 3],
    )
    for i in (3, 8, 1, 6, 4, 7, 2, 5, 10, 9)
]


@ports(
    "Aggregate",
    "count_and_long_count_with_and_without_a_predicate",
    "count_ignores_an_ordering",
    "sum_ignores_an_ordering",
    "any_reports_existence_and_ignores_an_ordering",
    "sum_of_integers",
    "sum_min_and_max_of_decimals_are_exact",
    "sum_of_doubles",
    "max_of_integers",
    "min_of_integers",
    "average_of_integers_is_a_double",
    "an_aggregate_respects_a_where",
    "a_sum_over_no_rows_is_zero",
    "an_aggregate_after_paging_aggregates_the_page",
    "an_aggregate_over_a_computed_selector",
)
async def test_aggregates(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Target)
        assert not await query.exists()
        assert [await query.sum(x.number), await query.sum(x.decimal)] == [0, 0]
    await persist(store, *TEN)
    async with store.query_session() as session:
        query = session.query(Target)
        ordered = query.order_by(x.number)
        assert [await query.count(), await ordered.count(), await query.where(x.number > 3).count()] == [10, 10, 7]
        assert [await ordered.where(x.number == n).exists() for n in (3, 11)] == [True, False]
        assert [await ordered.sum(x.number), await query.sum(x.long)] == [55, 55_000]
        decimals = [await query.sum(x.decimal), await query.min(x.decimal), await query.max(x.decimal)]
        assert decimals == [Decimal("60.5"), Decimal("1.1"), Decimal(11)]
        assert await query.sum(x.double) == 13.75
        assert [await query.min(x.number), await query.max(x.number), await query.average(x.number)] == [1, 10, 5.5]
        assert await query.where(x.number < 4).average(x.number) == 2
        for low, high in ((0, 3), (2, 3), (8, 5), (20, None)):
            page = ordered.offset(low).limit(high) if high else ordered.offset(low)
            wanted = list(range(1, 11))[low : low + high if high else None]
            assert await page.sum(x.number) == sum(wanted)
            assert await page.max(x.number) == max(wanted, default=None)
            assert await page.average(x.number) == (sum(wanted) / len(wanted) if wanted else None)
        assert await query.sum(x.number % 3) == sum(t.number % 3 for t in TEN)
        assert await query.max(x.number * 7 % 10) == max(t.number * 7 % 10 for t in TEN)
        assert await query.min(x.number - 20) == -19
        assert await query.average(x.number * 2) == 11


@ports(
    "Aggregate",
    "count_after_take_counts_the_page",
    "count_after_skip_counts_what_is_left",
    "count_after_skip_and_take_counts_the_page",
    "any_after_skip_and_take_asks_about_the_page",
)
async def test_counting_pages(store: DocumentStore) -> None:
    await persist(store, *TEN)
    async with store.query_session() as session:
        query = session.query(Target)
        ordered = query.order_by(x.number)
        queries: list[tuple[Query[Any], int]] = [
            (query, 10),
            (ordered, 10),
            (ordered.where(x.number > 3), 7),
            (ordered.select(x.number), 10),
            (query.select(x.category).distinct(), 3),
        ]
        for (chain, size), offset, limit in product(queries, (0, 1, 4, 10, 15), (None, 0, 1, 3, 10, 25)):
            left = max(size - offset, 0)
            expected = left if limit is None else min(left, limit)
            page = chain.offset(offset) if limit is None else chain.offset(offset).limit(limit)
            assert (await page.count(), await page.exists()) == (expected, expected > 0)


@ports(
    "Aggregate",
    "first_takes_the_first_row_of_the_ordering",
    "first_over_no_rows_throws_and_first_or_default_is_null",
    "single_answers_one_match_and_throws_on_two",
    "single_over_no_rows_throws",
    "first_and_single_after_take_read_the_page",
    "last_reverses_the_ordering",
)
@ports("OrderingAndPaging", "last_after_a_page_is_the_last_row_of_the_page")
async def test_single_results(store: DocumentStore) -> None:
    await persist(store, *TEN, Target(number=20, nullable_number=1))
    async with store.query_session() as session:
        query = session.query(Target).select(x.number)
        ordered = query.order_by(x.number)
        assert [await ordered.first(), await ordered.where(x.number > 2).first()] == [1, 3]
        assert await query.where(x.number > 50).first() is None
        assert await ordered.limit(0).first() is None
        assert await query.where(x.number == 3).one() == 3
        assert await query.where(x.number == 50).one_or_none() is None
        with pytest.raises(MultipleDocumentsError):
            await query.where(x.number < 3).one()
        with pytest.raises(NoDocumentError):
            await query.where(x.number > 50).one()
        assert await query.where(x.number < 3).limit(1).one() in {1, 2}
        assert await ordered.offset(3).limit(1).one() == 4
        # The last
        assert await ordered.last() == 20
        assert await query.order_by(x.number.desc()).last() == 1
        assert await ordered.where(x.number < 6).last() == 5
        assert await ordered.where(x.number > 50).last() is None
        assert await query.order_by(x.category, x.number.desc()).where(x.number < 9).last() == 3
        assert await ordered.limit(3).last() == 3
        assert await ordered.offset(2).limit(3).last() == 5
        assert await ordered.limit(4).from_self().order_by(x.number.desc()).last() == 1
        assert await ordered.limit(0).last() is None
        whole = await session.query(Target).order_by(x.number).limit(3).last()
        assert whole == TEN[0]
        # Where nulls go is reversed too.
        for order in (x.nullable_number, x.nullable_number.desc(), x.nullable_number.nulls_first()):
            sorted_ = query.order_by(order.nulls_last() if order is x.nullable_number else order, x.number)
            assert await sorted_.last() == (await sorted_.to_list())[-1]
        with pytest.raises(ConfigurationError, match="needs an order"):
            await query.last()


# Order and pages


@ports(
    "OrderingAndPaging",
    "order_by_and_order_by_descending",
    "then_by_and_then_by_descending_break_ties",
    "a_nested_member_orders_and_breaks_ties",
    "take_and_skip_page_an_ordered_result",
    "take_without_an_ordering_returns_that_many_rows",
    "a_computed_key_orders_as_linq_to_objects_does",
    "negation_is_not_ordered_by_the_member_underneath",
    "then_by_a_computed_key",
    "paging_after_a_computed_key_pages_the_ordered_rows",
    "first_after_a_computed_key",
    "a_where_and_a_computed_key",
    "an_ordering_after_a_select_orders_the_projected_values",
)
async def test_order(store: DocumentStore) -> None:
    fruit = ["pear", "fig", "banana", "kiwi", "apple", "plum", "cherry", "date", "lime"]
    targets = [
        Target(
            number=i,
            string=fruit[i - 1],
            category="ab"[i % 2],
            inner=Inner(number=i * 5 % 7, string=["x", "yy", "zzz"][i % 3]),
        )
        for i in range(1, 10)
    ]
    await persist(store, *targets)
    i, text = x.inner, sa.String()
    keys: list[tuple[Any, Callable[[Any], Any]]] = [
        (x.string, lambda t: t.string),
        (x.category, lambda t: t.category),
        (i.number, lambda t: t.inner.number),
        (-x.number, lambda t: -t.number),
        (-i.number, lambda t: -t.inner.number),
        (x.number % 3, lambda t: t.number % 3),
        (x.number + i.number, lambda t: t.number + t.inner.number),
        (i.number - x.number, lambda t: t.inner.number - t.number),
        (x.number * -2, lambda t: t.number * -2),
        (x.number // 3, lambda t: t.number // 3),
        (func.length(x.string), lambda t: len(t.string)),
        (func.length(i.string), lambda t: len(t.inner.string)),
        (x.category + x.string, lambda t: t.category + t.string),
        (func.upper(i.string + x.category), lambda t: (t.inner.string + t.category).upper()),
        (sa.cast(i.number, text), lambda t: str(t.inner.number)),
    ]
    for key, expected in keys:
        up = [t.number for t in sorted(targets, key=lambda t: (expected(t), t.number))]
        assert await run(store, lambda q, key=key: q.order_by(key, x.number).select(x.number)) == up
        page = await run(
            store, lambda q, key=key: q.where(x.number > 2).order_by(key, x.number).offset(2).limit(4).select(x.number)
        )
        assert page == [n for n in up if n > 2][2:6]
        down = [t.number for t in sorted(sorted(targets, key=lambda t: t.number), key=expected, reverse=True)]
        assert await run(store, lambda q, key=key: q.order_by(key.desc(), x.number).select(x.number)) == down
        # The selected value can be the key itself.
        values = await run(store, lambda q, key=key: q.select(key).order_by(key).distinct())
        assert values == sorted({expected(t) for t in targets})
    several = await run(
        store, lambda q: q.order_by(x.category, (x.number % 4).desc(), -i.number, x.number).select(x.number)
    )
    assert several == [
        t.number
        for t in sorted(targets, key=lambda t: (t.category, -(t.number % 4), -(t.inner.number if t.inner else 0)))
    ]
    assert len(await run(store, lambda q: q.limit(2))) == 2


@ports(
    "OrderingAndPaging",
    "an_ordering_after_a_page_reorders_that_page",
    "a_re_sort_of_a_page_keeps_the_page_order_among_its_ties",
    "paging_twice_composes_the_pages",
    "a_where_after_a_page_filters_that_page",
    "the_terminals_after_a_page_read_that_page",
    "a_distinct_after_a_page_is_over_that_page",
)
@ports("Aggregate", "a_counting_predicate_after_a_page_filters_the_page")
@pytest.mark.parametrize("duplicated", [False, True], ids=["json", "columns"])
async def test_queries_on_a_page(store: DocumentStore, *, duplicated: bool) -> None:
    if duplicated:
        store.documents.register(Target, duplicated=["number", "string"])
    await persist(store, *TEN)
    down = [t.number for t in sorted(TEN, key=lambda t: t.number, reverse=True)]
    by_number = {t.number: t for t in TEN}
    async with store.query_session() as session:
        query = session.query(Target).order_by(x.number)
        first = query.limit(4).from_self()
        assert await first.select(x.number).to_list() == [1, 2, 3, 4]
        assert await first.to_list() == [by_number[n] for n in (1, 2, 3, 4)]
        assert await first.order_by(x.number.desc()).select(x.number).to_list() == [4, 3, 2, 1]
        assert (await first.order_by(x.number.desc()).first()) == by_number[4]
        text = query.offset(3).limit(4).from_self().order_by(x.string.desc(), x.number).select(x.string)
        assert await text.to_list() == ["e", "c", "b", "a"]
        # Documents that are equal in the new order keep their old one.
        six = query.select(x.number).limit(6)
        resorted = session.query(Target).order_by(x.number.desc()).limit(6).from_self().order_by(x.string)
        expected = sorted(down[:6], key=lambda n: by_number[n].string)
        assert await resorted.select(x.number).to_list() == expected
        # Selected values stay selected.
        assert await six.from_self().order_by(x.number.desc()).to_list() == [6, 5, 4, 3, 2, 1]
        for low, size, low2, size2 in product((0, 2), (3, 5), (0, 1, 5), (2, 9)):
            twice = query.offset(low).limit(size).from_self().offset(low2).limit(size2).select(x.number)
            assert await twice.to_list() == list(range(1, 11))[low : low + size][low2 : low2 + size2]
        deep = query.limit(8).from_self().offset(1).from_self().offset(1).from_self().where(x.number % 2 == 0)
        assert await deep.select(x.number).to_list() == [4, 6, 8]
        five = query.limit(5).from_self()
        assert await five.where(x.number > 3).select(x.number).to_list() == [4, 5]
        assert [await five.where(x.number > n).count() for n in (3, 5)] == [2, 0]
        assert await five.where(x.number > 3).sum(x.number) == 9
        assert not await five.where(x.number > 5).exists()
        categories = query.offset(1).limit(3).from_self().select(x.category).distinct()
        assert (set(await categories.to_list()), await categories.count()) == ({"red", "green", "blue"}, 3)
        grouped = five.group_by(x.category).select(x.category, func.count()).order_by(x.category)
        assert await grouped.to_list() == [("blue", 2), ("green", 2), ("red", 1)]
        since = five.modified_since(datetime(2000, 1, 1, tzinfo=UTC)).with_id(by_number[2].id)
        assert await since.to_list() == [by_number[2]]
        other: Any = fields(Target, alias="other")
        pairs = five.join(other, other.number == x.number + 5).select(x.number, other.number)
        assert await pairs.to_list() == [(n, n + 5) for n in range(1, 6)]


async def test_calls_that_a_page_refuses(store: DocumentStore) -> None:
    async with store.query_session() as session:
        page = session.query(Target).limit(3)
        refused: Sequence[Callable[[], object]] = [
            lambda: page.where(x.number > 1),
            lambda: page.order_by(x.number),
            lambda: page.group_by(x.number),
            lambda: page.select(x.number).distinct(),
            lambda: page.distinct_on(x.number),
            lambda: page.join(child),
            lambda: page.with_id(uuid4()),
        ]
        for call in refused:
            with pytest.raises(ConfigurationError, match="from_self"):
                call()
        with pytest.raises(ConfigurationError, match=r"before join"):
            session.query(Target).join(child).from_self()


async def test_a_page_hides_what_its_query_hides(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.documents.register(Target, soft_deleted=True)
        await persist(store, *TEN[:5], tenant="a")
        await persist(store, *TEN[5:], tenant="b")
        async with store.lightweight_session(tenant="a") as session:
            session.delete(TEN[2])
            await session.save_changes()
            page = session.query(Target).order_by(x.number).limit(3).from_self()
            assert await page.select(x.number).to_list() == [3, 4, 6]
            other: Any = fields(Target, alias="other")
            joined = page.join(other, sa.true()).select(other.number).distinct().order_by(other.number)
            assert await joined.to_list() == [3, 4, 6, 8]
            for call in (page.for_all_tenants, page.include_deleted, lambda: page.for_tenants("b")):
                with pytest.raises(ConfigurationError, match="before from_self"):
                    call()


# Selected values


class Summary(BaseModel):
    name: str
    number: int
    amount: Decimal = Decimal(0)


class Pair(NamedTuple):
    number: int
    name: str | None


def five() -> list[Target]:
    rows = [(30, "charlie", "1.5", 2), (25, "alice", "2.25", 1), (35, "bob", "10", 0), (28, "diana", "0.75", 3)]
    targets = [
        Target(
            number=n,
            string=s,
            decimal=Decimal(d),
            color=Color(c),
            flag=n % 2 == 1,
            other=uuid4(),
            inner=Inner(number=n * 10, city=s + "ville"),
            tags=[s, "x"],
            children=[Child(name=s)],
        )
        for n, s, d, c in rows
    ]
    return sorted([*targets, Target(number=22, string="eve")], key=lambda t: t.number)


@ports(
    "Select",
    "select_a_scalar_member",
    "select_to_an_anonymous_type",
    "select_to_a_type_through_an_object_initializer",
    "select_to_a_record_through_its_constructor",
    "select_a_nested_member",
    "projected_values_read_as_a_loaded_document_reads_them",
    "a_projection_composes_with_where_ordering_and_paging",
    "select_a_whole_object_member",
    "select_a_collection_member",
    "the_shared_terminals_over_a_scalar_projection",
    "first_and_single_over_a_scalar_projection",
    "a_where_after_a_select_reads_the_projection",
    "a_where_after_an_anonymous_projection_filters_on_the_projected_members",
    "a_where_after_an_object_initializer_projection_filters_on_the_projected_members",
    "predicate_terminators_after_an_anonymous_projection_read_the_projection",
    "a_where_after_a_projection_is_applied_or_refused_never_dropped",
)
async def test_selected_values(store: DocumentStore) -> None:
    targets = five()
    await persist(store, *targets)
    async with store.query_session() as session:
        query = session.query(Target).order_by(x.number)
        assert await query.select(x.string).to_list() == [t.string for t in targets]
        values = query.select(x.color, x.decimal, x.other, x.flag, x.inner, x.tags, x.children, x.tags.length())
        assert await values.to_list() == [
            (t.color, t.decimal, t.other, t.flag, t.inner, t.tags, t.children, len(t.tags)) for t in targets
        ]
        cities = query.select(x.inner.city)
        assert await cities.to_list() == [t.inner.city if t.inner else None for t in targets]
        assert await cities.first() is None
        summaries = query.select_as(Summary, name=x.string, number=x.number, amount=x.decimal)
        assert await summaries.to_list() == [Summary(name=t.string, number=t.number, amount=t.decimal) for t in targets]
        assert await summaries.where(x.decimal >= 3).to_list() == [Summary(name="bob", number=35, amount=Decimal(10))]
        assert await summaries.where(x.number == 25).one() == Summary(name="alice", number=25, amount=Decimal("2.25"))
        assert await summaries.where(x.number > 100).first() is None
        pairs = query.select_as(Pair, number=x.inner.number, name=x.inner.city)
        assert await pairs.offset(1).limit(1).to_list() == [Pair(250, "aliceville")]
        assert await pairs.last() == Pair(350, "bobville")
        assert await pairs.where(x.number > 26).count() == 3
        assert await pairs.limit(2).from_self().order_by(x.number.desc()).first() == Pair(250, "aliceville")
        # A later select() replaces it.
        assert await pairs.select(x.number).first() == 22
        filtered = query.select(x.string, x.number).where(x.number > 28, x.string != "bob")
        assert await filtered.to_list() == [("charlie", 30)]


@ports(
    "Select",
    "a_computed_projection_matches_linq_to_objects",
    "single_of_a_computed_projection",
    "a_computed_projection_with_a_captured_value",
)
async def test_computed_values(store: DocumentStore) -> None:
    await persist(store, *TEN)
    n, text = x.number, sa.String()
    shapes: list[tuple[Any, Callable[[Target], Any], Any, Condition]] = [
        (n % 3, lambda t: t.number % 3, n % 3 == 1, lambda v: v == 1),
        (n * 2 + 1 - n // 4, lambda t: t.number * 2 + 1 - t.number // 4, n * 2 + 1 - n // 4 > 8, lambda v: v > 8),
        (-n, lambda t: -t.number, -n < -5, lambda v: v < -5),
        (sa.cast(n, text), lambda t: str(t.number), sa.cast(n, text).startswith("1"), lambda v: v.startswith("1")),
        (func.upper(x.string), lambda t: t.string.upper(), func.upper(x.string) == "D", lambda v: v == "D"),
        (
            x.string + "-" + sa.cast(n, text),
            lambda t: f"{t.string}-{t.number}",
            (x.string + "-" + sa.cast(n, text)).endswith("0"),
            lambda v: v.endswith("0"),
        ),
    ]
    ordered = sorted(TEN, key=lambda t: t.number)
    async with store.query_session() as session:
        for value, compute, condition, holds in shapes:
            query = session.query(Target).order_by(n).select(value)
            wanted = [compute(t) for t in ordered]
            assert await query.to_list() == wanted
            assert await query.where(n > 3).to_list() == wanted[3:]
            assert await query.where(n > 100).to_list() == []
            assert await query.offset(2).limit(5).to_list() == wanted[2:7]
            assert await query.offset(2).limit(5).from_self().offset(1).limit(2).to_list() == wanted[3:5]
            assert await query.where(condition).to_list() == [v for v in wanted if holds(v)]
            assert await query.where(condition).limit(2).to_list() == [v for v in wanted if holds(v)][:2]
            assert await query.where(condition).count() == sum(holds(v) for v in wanted)
            unordered = session.query(Target).select(value)
            assert sorted(await unordered.to_list()) == sorted(wanted)
            assert set(await unordered.distinct().to_list()) == set(wanted)
            assert await unordered.order_by(value.desc()).to_list() == sorted(wanted, reverse=True)
        for divisor in (2, 3, 4):
            rest = session.query(Target).order_by(n).select(n % divisor)
            assert await rest.to_list() == [t.number % divisor for t in ordered]
        assert await session.query(Target).where(n == 7).select(n * 3).one() == 21


@ports(
    "Select",
    "distinct_over_a_scalar_projection",
    "distinct_over_an_anonymous_projection_compares_every_member",
    "distinct_composes_with_where_ordering_and_paging",
    "counting_a_distinct_projection_counts_the_distinct_values",
    "distinct_by_over_documents_keeps_one_document_per_key",
    "distinct_by_after_a_projection_keeps_one_row_per_key",
)
async def test_distinct_values(store: DocumentStore) -> None:
    rows = [(1, "alpha", 1), (1, "bravo", 1), (2, "charlie", 2), (2, "delta", 3), (3, "echo", 3), (3, "alpha", 3)]
    targets = [Target(number=n, string=s, decimal=Decimal(d)) for n, s, d in rows]
    await persist(store, *targets)
    async with store.query_session() as session:
        query = session.query(Target)
        assert await query.select(x.number).distinct().order_by(x.number).to_list() == [1, 2, 3]
        both = query.select(x.number, x.decimal).distinct()
        assert set(await both.to_list()) == {(1, 1), (2, 2), (2, 3), (3, 3)}
        assert [await both.count(), await query.select(x.number % 2).distinct().count()] == [4, 2]
        strings = query.select(x.string).distinct().order_by(x.string.desc())
        assert await strings.where(x.number > 1).to_list() == ["echo", "delta", "charlie", "alpha"]
        assert await strings.offset(1).limit(2).to_list() == ["delta", "charlie"]
        assert await strings.last() == "alpha"
        # One for each key, chosen by the order
        latest = query.distinct_on(x.number).order_by(x.string.desc())
        assert await latest.to_list() == [targets[1], targets[3], targets[4]]
        assert await latest.select_as(Pair, number=x.number, name=x.string).to_list() == [
            Pair(1, "bravo"),
            Pair(2, "delta"),
            Pair(3, "echo"),
        ]
        assert await latest.count() == 3
        assert await latest.sum(x.decimal) == 7
        assert await latest.where(x.number < 3).select(x.string).to_list() == ["bravo", "delta"]
        assert await latest.last() == targets[4]
        resorted = latest.from_self().order_by(x.string.desc()).select(x.string)
        assert await resorted.to_list() == ["echo", "delta", "bravo"]
        assert await query.distinct_on(x.number, x.decimal).count() == 4
        with pytest.raises(ConfigurationError, match="at least one value"):
            query.distinct_on()


# Items of lists as results


def parents() -> list[Target]:
    def parent(n: int) -> Target:
        size = 0 if n == 4 else n % 3 + 1
        return Target(
            number=n,
            string=["ab", "abcdef", "xyz123", "hello", "six", "seven77"][n - 1],
            children=[Child(name=f"c{n}-{i}", number=i, double=n, tags=[f"{n}{i}"] * i) for i in range(size)],
            numbers=[n * 10 + i for i in range(size)],
            tags=[f"word{n}{i}" for i in range(size)],
        )

    return [parent(n) for n in range(1, 7)]


@ports(
    "Select",
    "paging_around_select_many",
    "child_documents_come_back_whole",
    "distinct_flattened_values",
    "counts_and_any_over_flattened_rows",
    "long_count_over_flattened_rows",
    "first_and_single_over_flattened_rows",
    "a_select_after_select_many_projects_the_flattened_rows",
    "string_members_of_flattened_strings",
)
@ports("String", "string_methods_over_flattened_string_elements")
@ports(
    "OrderingAndPaging",
    "an_ordering_of_flattened_values_orders_the_values",
    "a_computed_key_over_flattened_children",
)
async def test_items_of_lists(store: DocumentStore) -> None:
    targets = parents()
    await persist(store, *(targets[n - 1] for n in (5, 2, 4, 6, 3, 1)))

    def children(low: int = 0, high: int | None = None) -> list[Child]:
        return [c for t in targets[low:high] for c in t.children]

    async with store.query_session() as session:
        query = session.query(Target).order_by(x.number)
        items = query.join(child)
        assert await items.select(child).to_list() == children()
        names = items.select(child.name)
        assert await names.to_list() == [c.name for c in children()]
        assert await query.join(number).select(number).to_list() == [n for t in targets for n in t.numbers]
        for low, size in ((0, 3), (2, None), (1, 3), (1, 5)):
            page = query.offset(low) if size is None else query.offset(low).limit(size)
            selected = page.from_self().join(child).select(child.name)
            wanted = [c.name for c in children(low, None if size is None else low + size)]
            assert await selected.to_list() == wanted
            assert await selected.offset(1).limit(3).to_list() == wanted[1:4]
            assert (await selected.count(), await selected.first()) == (len(wanted), wanted[0])
            some = selected.where(child.number > 0)
            assert await some.to_list() == [name for name in wanted if not name.endswith("0")]
        few = query.where(x.number > 2).offset(1).limit(2).from_self().join(child).select(child.name)
        assert await few.to_list() == [c.name for c in children(3, 5)]
        assert await names.limit(4).to_list() == [c.name for c in children()][:4]
        assert await names.last() == "c6-0"
        by_item = session.query(Target).join(child).order_by(child.number.desc(), child.double).select(child.name)
        assert await by_item.to_list() == [c.name for c in sorted(children(), key=lambda c: (-c.number, c.double))]
        backwards = session.query(Target).order_by(x.number.desc()).join(number).select(number)
        assert await backwards.to_list() == [n for t in reversed(targets) for n in t.numbers]
        # The items of documents that are equal in the order stay together.
        tied = await session.query(Target).order_by(x.category).join(number).select(number).to_list()
        assert sorted(tied) == sorted(n for t in targets for n in t.numbers)
        assert all(n % 10 == 0 or n == before + 1 for before, n in pairwise(tied))
        # Values of the document and of the item together
        mixed = items.select(x.number, child.name, x.string).where(x.number == 5)
        assert await mixed.to_list() == [(5, "c5-0", "six"), (5, "c5-1", "six"), (5, "c5-2", "six")]
        assert await items.select(child, x).where(child.name == "c3-0").one() == (targets[2].children[0], targets[2])
        everyone = query.outer_join(child).select(x.number, child.name).where(x.number.in_([3, 4]))
        assert await everyone.to_list() == [(3, "c3-0"), (4, None)]
        matching = query.outer_join(child, child.number == 2).select(child.name)
        assert await matching.to_list() == [None, "c2-2", None, None, "c5-2", None]
        # Counting
        assert not await items.where(x.number == 4).exists()
        plain = session.query(Target).join(number)
        values = [n for t in targets for n in t.numbers]
        assert await plain.where(number > 30).count() == sum(n > 30 for n in values)
        assert await plain.sum(number) == sum(values)
        assert set(await plain.select(number % 3).distinct().to_list()) == {0, 1, 2}
        assert await plain.select(number).order_by(-number).to_list() == sorted(values, reverse=True)
        assert await plain.select(number).order_by(number % 3, number).to_list() == sorted(
            values, key=lambda n: (n % 3, n)
        )
        sizes = items.group_by(x.number).select(x.number, func.count(), func.max(child.number))
        assert await sizes.to_list() == [
            (t.number, len(t.children), len(t.children) - 1) for t in targets if t.children
        ]
        with pytest.raises(MultipleDocumentsError):
            await names.one()
        with pytest.raises(NoDocumentError):
            await names.where(x.number == 4).one()
        # Text
        words = query.join(tag).select(tag)
        assert await words.where(func.length(tag) == 6).to_list() == [w for t in targets for w in t.tags]
        assert await words.where(func.upper(tag) == "WORD10").to_list() == ["word10"]
        assert await words.where(tag.startswith("word1")).to_list() == ["word10", "word11"]
        assert await words.select(func.upper(tag), func.length(tag)).first() == ("WORD10", 6)
        computed = items.select(child.number * 10 + 1, func.upper(child.name), child.name + "!")
        assert await computed.offset(1).first() == (11, "C1-1", "c1-1!")


async def test_items_of_items(store: DocumentStore) -> None:
    targets = parents()
    await persist(store, *targets)
    mark: Any = each(child.tags)
    second: Any = each(x.tags, alias="second")
    other: Any = fields(Target, alias="other")
    others: Any = each(other.numbers)
    async with store.query_session() as session:
        query = session.query(Target).order_by(x.number)
        nested = query.join(child).join(mark).select(child.name, mark)
        assert await nested.to_list() == [(c.name, m) for t in targets for c in t.children for m in c.tags]
        some = query.join(child).where(child.tags.contains("22")).select(child.name)
        assert await some.to_list() == ["c2-2"]
        inside = query.join(child).where(child.tags.any(lambda m: m == "51")).select(child.name)
        assert await inside.to_list() == ["c5-1"]
        product_ = query.where(x.number == 1).join(tag).join(second, second > tag).select(tag, second)
        assert await product_.to_list() == [("word10", "word11")]
        far = query.where(x.number == 1).join(other, other.number == 2).join(others).select(others, x.number)
        assert await far.to_list() == [(20, 1), (21, 1), (22, 1)]
        for wrong in (query.where(tag == "x"), query.join(child).select(tag), query.select(mark)):
            with pytest.raises(ConfigurationError, match="what each"):
                await wrong.to_list()
        with pytest.raises(ConfigurationError, match="already"):
            query.join(tag).join(each(x.tags))
        for value in (x.number, Target, x.inner):
            with pytest.raises(ConfigurationError, match="needs a list"):
                each(value)
        with pytest.raises(ConfigurationError, match="cannot be an alias"):
            each(x.tags, alias="Not good")
