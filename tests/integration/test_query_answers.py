"""The same questions to PostgreSQL and to Python lists, for each way to write the documents. From ``LinqTests``."""

import asyncio
from collections.abc import Callable, Iterable
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from itertools import groupby
from operator import attrgetter
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import AutoCreate, Casing, DocumentStore, EnumStorage, JsonOptions, StoreOptions
from tests.database import MartenDatabases
from tests.loose import each, fields

GROUPED, SORT = "LinqTests.grouped_projection_ordering", "LinqTests.ordering_regressions"
NESTED, AGAINST = "LinqTests.Bug_5549_nested_any_containment_locator", "LinqTests.query_against_child_collections"
ENUM, TIME = "LinqTests.enum_regressions", "LinqTests.date_time_regressions"
CHILD, IN = "LinqTests.child_collection_regressions", "LinqTests.contains_regressions"


class Color(Enum):
    RED = 0
    BLUE = 1
    GREEN = 2
    ORANGE = 3


class Leaf(BaseModel):
    name: str
    number: int = 0
    tags: list[str] = []


class Branch(BaseModel):
    name: str
    tags: list[str] = []
    leaves: list[Leaf] = []
    color: Color = Color.RED
    remark: str | None = None


class Fruit(BaseModel):
    id: UUID
    row: int
    category: str
    color: Color
    flag: bool
    number: int
    size: int
    weight: float
    price: Decimal
    at: datetime
    day: date
    hour: time
    owner: UUID
    maybe: int | None = None
    maybe_day: date | None = None
    maybe_hour: time | None = None
    maybe_color: Color | None = None
    colors: list[Color] = []
    days: list[date] = []
    grid: list[list[str]] = []
    branches: list[Branch] = []
    limb: Branch = Branch(name="")


NOW = datetime(2026, 4, 29, 9, 30, 15, 123456, tzinfo=UTC)
OWNERS = [UUID(int=number << 100) for number in (1, 2, 3)]


def fruit(row: int, category: str, color: Color, number: int, **more: Any) -> Fruit:  # noqa: ANN401
    return Fruit(
        id=uuid4(),
        row=row,
        category=category,
        color=color,
        flag=color is not Color.BLUE,
        number=number,
        size=(row * 7) % 10,
        weight=(row % 4) * 1.25 - row / 8,
        price=Decimal("10.25") * row,
        at=NOW + timedelta(minutes=5 * (row - 3)),
        day=NOW.date() + timedelta(days=color.value),
        hour=time(9 + color.value, 30),
        owner=OWNERS[color.value],
        **more,
    )


def branch(name: str, tags: str = "", *leaves: Leaf, **more: Any) -> Branch:  # noqa: ANN401
    return Branch(name=name, tags=tags.split(), leaves=list(leaves), **more)


DOCS = [
    fruit(
        1,
        "apples",
        Color.RED,
        10,
        colors=[Color.BLUE, Color.GREEN],
        branches=[branch("A", "red green", Leaf(name="Bill", number=3, tags=["x"]))],
        maybe=1,
        maybe_day=NOW.date(),
        maybe_hour=time(9, 30),
        grid=[["b", "c"], ["z"]],
    ),
    fruit(
        2,
        "apples",
        Color.RED,
        20,
        colors=[Color.BLUE, Color.RED],
        branches=[branch("B", "blue", Leaf(name="Bill", number=9, tags=["y"]), color=Color.BLUE)],
        days=[NOW.date()],
    ),
    fruit(
        3,
        "apples",
        Color.RED,
        30,
        colors=[Color.ORANGE],
        branches=[branch("A", "red blue", Leaf(name="Jack", number=3, tags=["x", "y"]), remark="  ")],
        maybe_color=Color.RED,
        grid=[["a", "d"], ["y"]],
    ),
    fruit(4, "bananas", Color.BLUE, 10, branches=[branch("C")], maybe=50, limb=branch("L", "nested")),
    fruit(
        5,
        "bananas",
        Color.BLUE,
        20,
        branches=[branch("D", "red", remark="it's"), branch("E", "", Leaf(name="Bill", number=1))],
        maybe_color=Color.BLUE,
    ),
    fruit(
        6,
        "cherries",
        Color.GREEN,
        5,
        branches=[branch("F", "", Leaf(name="Bill", number=99), Leaf(name="Zed", number=3))],
        limb=branch("M", "nested other", color=Color.GREEN),
    ),
]

f = fields(Fruit)


@pytest.fixture(scope="module", params=["plain", "camel", "snake", "duplicated"])
def make_store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> Callable[[], DocumentStore]:
    json = {
        "plain": JsonOptions(),
        "camel": JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING),
        "snake": JsonOptions(casing=Casing.SNAKE),
        "duplicated": JsonOptions(enums=EnumStorage.STRING),
    }[request.param]
    options = StoreOptions(schema=f"answers_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=json)
    conninfo = marten_databases.empty()

    def make() -> DocumentStore:
        store = DocumentStore(conninfo, options)
        if request.param == "duplicated":
            names = "category color flag number size weight price at day hour owner maybe_color colors"
            store.documents.register(Fruit, duplicated=names.split(), gin_index=True)
        return store

    async def fill() -> None:
        async with make() as store:
            await store.bulk_insert(DOCS)

    asyncio.run(fill())
    return make


def marks(prefix: str, names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{prefix}.{name}" for name in names.split()))


type Test = Callable[[Fruit], bool]
Bill = "Bill"
CONDITIONS: list[Any] = [
    pytest.param(condition, test, id=name, marks=[marks(prefix, names)] if names else [])
    for name, condition, test, prefix, names in (
        (
            "nested",
            f.branches.any(lambda b: b.leaves.any(lambda x: x.name == Bill)),
            lambda d: any(x.name == Bill for b in d.branches for x in b.leaves),
            NESTED,
            "nested_any_targets_the_outer_collection negated_nested_any",
        ),
        (
            "nested, and its own name",
            f.branches.any(lambda b: (b.name == "A") & b.leaves.any(lambda x: x.name == Bill)),
            lambda d: any(b.name == "A" and any(x.name == Bill for x in b.leaves) for b in d.branches),
            NESTED,
            "nested_any_with_a_sibling_predicate",
        ),
        (
            "two of one leaf",
            f.branches.any(lambda b: b.leaves.any(lambda x: (x.name == Bill) & (x.number == 3))),
            lambda d: any(x.name == Bill and x.number == 3 for b in d.branches for x in b.leaves),
            NESTED,
            "nested_any_with_two_predicates_in_the_inner_lambda",
        ),
        (
            "nested or its own name",
            f.branches.any(lambda b: b.leaves.any(lambda x: x.name == "Jack") | (b.name == "B")),
            lambda d: any(b.name == "B" or any(x.name == "Jack" for x in b.leaves) for b in d.branches),
            NESTED,
            "nested_any_as_one_branch_of_an_or",
        ),
        (
            "nested or the document",
            f.branches.any(lambda b: b.leaves.any(lambda x: x.name == Bill)) | (f.number == 10),
            lambda d: d.number == 10 or any(x.name == Bill for b in d.branches for x in b.leaves),
            NESTED,
            "nested_any_combined_with_a_root_predicate",
        ),
        (
            "three levels",
            f.branches.any(lambda b: b.leaves.any(lambda x: x.tags.contains("y"))),
            lambda d: any("y" in x.tags for b in d.branches for x in b.leaves),
            NESTED,
            "three_levels_deep",
        ),
        (
            "three levels and a name",
            f.branches.any(lambda b: (b.name == "A") & b.leaves.any(lambda x: x.tags.any(lambda tag: tag == "y"))),
            lambda d: any(b.name == "A" and any("y" in x.tags for x in b.leaves) for b in d.branches),
            NESTED,
            "three_levels_deep_with_a_sibling_predicate",
        ),
        (
            "nested values",
            f.branches.any(lambda b: b.tags.any(lambda tag: tag == "red")),
            lambda d: any("red" in b.tags for b in d.branches),
            NESTED,
            "nested_value_collection_any",
        ),
        (
            "nested values and a name",
            f.branches.any(lambda b: b.tags.contains("red") & (b.name == "A")),
            lambda d: any("red" in b.tags and b.name == "A" for b in d.branches),
            NESTED,
            "nested_value_collection_contains_with_a_sibling_predicate",
        ),
        (
            "two leaves of one branch",
            f.branches.any(lambda b: b.leaves.any(lambda x: x.name == Bill) & b.leaves.any(lambda x: x.number == 3)),
            lambda d: any(
                any(x.name == Bill for x in b.leaves) and any(x.number == 3 for x in b.leaves) for b in d.branches
            ),
            NESTED,
            "two_sibling_any_calls_over_the_same_child_collection",
        ),
        (
            "two tags of one branch",
            f.branches.any(lambda b: b.tags.contains("red") & b.tags.contains("blue")),
            lambda d: any({"red", "blue"} <= set(b.tags) for b in d.branches),
            NESTED,
            "two_sibling_any_calls_over_the_same_value_collection",
        ),
        (
            "a tag and a leaf of one branch",
            f.branches.any(lambda b: b.tags.contains("red") & b.leaves.any(lambda x: x.name == Bill)),
            lambda d: any("red" in b.tags and any(x.name == Bill for x in b.leaves) for b in d.branches),
            NESTED,
            "sibling_any_calls_over_different_collections_must_hit_the_same_element",
        ),
        (
            "nobody",
            f.branches.any(lambda b: b.leaves.any(lambda x: x.name == "Nobody")),
            lambda _: False,
            NESTED,
            "nested_any_matching_nothing",
        ),
        (
            "a remark",
            f.branches.any(lambda b: func.coalesce(b.remark, "") != ""),
            lambda d: any(b.remark for b in d.branches),
            AGAINST,
            "can_query_with_an_any_operator_and_string_NotIsNullOrEmpty",
        ),
        (
            "no real remark",
            f.branches.any(lambda b: func.trim(func.coalesce(b.remark, "")) == ""),
            lambda d: any(not (b.remark or "").strip() for b in d.branches),
            AGAINST,
            "can_query_with_an_any_operator_and_string_IsNullOrWhitespace",
        ),
        (
            "a quote",
            f.branches.any(lambda b: b.remark == "it's"),
            lambda d: any(b.remark == "it's" for b in d.branches),
            AGAINST,
            "Bug_415_can_query_inside_of_non_primitive_collection",
        ),
        (
            "a quote in values",
            f.limb.tags.contains("some'thing"),
            lambda _: False,
            AGAINST,
            "Bug_415_can_query_when_matched_value_has_quotes",
        ),
        (
            "values of a part",
            f.limb.tags.any(lambda tag: tag.in_(["nested"])),
            lambda d: "nested" in d.limb.tags,
            AGAINST,
            "query_nested_string_array_intersects_array",
        ),
        (
            "values of a part, and a flag",
            f.limb.tags.any(lambda tag: tag.in_(["nested", "more"])) & f.flag,
            lambda d: "nested" in d.limb.tags and d.flag,
            AGAINST,
            "query_string_array_intersects_array_with_boolean_and",
        ),
        (
            "enum of a branch",
            f.branches.any(lambda b: b.color == Color.BLUE),
            lambda d: any(b.color is Color.BLUE for b in d.branches),
            AGAINST,
            "can_query_on_deep_enum_properties",
        ),
        (
            "number of values",
            f.colors.length() == 2,
            lambda d: len(d.colors) == 2,
            AGAINST,
            "query_against_number_list_with_count_method query_against_number_list_with_count_property",
        ),
        (
            "number of values, and more",
            (f.limb.tags.length() > 0) & (f.number > 5),
            lambda d: bool(d.limb.tags) and d.number > 5,
            AGAINST,
            "query_against_string_array_with_Length query_against_string_array_with_Count_method "
            "query_against_number_list_with_count_property_and_other_operators",
        ),
        ("a day in days", f.days.contains(NOW.date()), lambda d: NOW.date() in d.days, AGAINST, ""),
        (
            "one of these enums",
            f.color.in_([Color.BLUE, Color.RED]),
            lambda d: d.color in {Color.BLUE, Color.RED},
            ENUM,
            "can_query_with_is_one_of_on_an_enum_type_with_jil hashset_of_enums_contains_member_as_int "
            "hashset_of_enums_contains_member_as_string array_and_list_of_enums_still_work",
        ),
        (
            "none of these enums",
            f.color.in_({Color.ORANGE}),
            lambda _: False,
            ENUM,
            "hashset_of_enums_matching_nothing_returns_nothing",
        ),
        (
            "one of a set of texts",
            f.category.in_({"apples", "cherries"}),
            lambda d: d.category in {"apples", "cherries"},
            ENUM,
            "hashset_of_strings_contains_member",
        ),
        (
            "an enum in enums",
            f.colors.contains(Color.BLUE),
            lambda d: Color.BLUE in d.colors,
            ENUM,
            "try_to_query_on_contains_as_string try_to_query_on_contains_as_int contains_with_captured_variable_as_int "
            "contains_with_captured_variable_as_string",
        ),
        (
            "any of enums",
            f.colors.any(lambda color: color == Color.BLUE),
            lambda d: Color.BLUE in d.colors,
            ENUM,
            "any_with_equality_on_literal_as_int any_with_equality_on_captured_variable_as_int",
        ),
        (
            "one enum",
            f.color == Color.RED,
            lambda d: d.color is Color.RED,
            CHILD,
            "scalar_eq_on_AsString_enum_member_executes",
        ),
        (
            "only this enum",
            f.color.in_([Color.RED]),
            lambda d: d.color is Color.RED,
            CHILD,
            "contains_single_element_on_AsString_enum_member_executes",
        ),
        (
            "two enums",
            f.color.in_((Color.RED, Color.GREEN)),
            lambda d: d.color in {Color.RED, Color.GREEN},
            CHILD,
            "contains_array_on_AsString_enum_member_executes contains_list_on_AsString_enum_member_executes "
            "contains_array_on_AsInteger_enum_member_still_executes Can_query_by_hashset_contains",
        ),
        (
            "no enums",
            f.color.in_([]),
            lambda _: False,
            CHILD,
            "contains_empty_collection_on_AsString_enum_member_executes",
        ),
        (
            "maybe an enum",
            f.maybe_color.is_not(None) & (f.maybe_color == Color.RED),  # Without a value, it is neither equal nor not.
            lambda d: d.maybe_color is Color.RED,
            CHILD,
            "",
        ),
        (
            "one of these numbers",
            f.number.in_([10, 5]),
            lambda d: d.number in {5, 10},
            IN,
            "int_array_literal",
        ),
        (
            "one of these texts",
            f.category.in_(["apples", "cherries"]),
            lambda d: d.category in {"apples", "cherries"},
            IN,
            "string_array_literal string_array_literal_through_static_enumerable_contains negated_string_array_literal "
            "string_array_literal_against_a_duplicated_field",
        ),
        (
            "one of these keys",
            f.owner.in_(OWNERS[:2]),
            lambda d: d.owner in OWNERS[:2],
            IN,
            "guid_array_literal",
        ),
        (
            "one of these documents",
            f.id.in_([DOCS[0].id, DOCS[3].id]),
            lambda d: d.row in {1, 4},
            IN,
            "array_literal_of_captured_values",
        ),
        (
            "one of these colors",
            f.color.in_([Color.RED, Color.GREEN]),
            lambda d: d.color is not Color.BLUE,
            IN,
            "enum_array_literal",
        ),
        (
            "any of two tags",
            f.limb.tags.any(lambda tag: tag.in_(["other", "nested"])),
            lambda d: bool({"other", "nested"} & set(d.limb.tags)),
            IN,
            "can_do_any_with_contains_against_IList can_do_any_with_contains_against_IList_with_camel_casing",
        ),
        (
            "a tag",
            f.limb.tags.contains("nested"),
            lambda d: "nested" in d.limb.tags,
            IN,
            "can_do_contains_against_IList can_do_contains_against_IList_with_camel_casing",
        ),
        (
            "a tag of a branch",
            f.branches.any(lambda b: b.tags.contains("blue")),
            lambda d: any("blue" in b.tags for b in d.branches),
            IN,
            "broken_linq_condition_2",
        ),
        (
            "a flag",
            f.flag == False,  # noqa: E712
            lambda d: not d.flag,
            IN,
            "use_searchable_fields_in_generated_sql booleans_in_generated_sql_without_being_searchable",
        ),
        (
            "until now",
            f.at <= NOW,
            lambda d: d.at <= NOW,
            TIME,
            "can_issue_queries_against_DateTime can_issue_queries_against_DateTime_with_camel_casing "
            "can_issue_queries_against_DateTime_with_snake_casing "
            "can_issue_queries_against_DateTime_as_duplicated_column "
            "can_issue_queries_against_the_datetime_offset_as_duplicate_field",
        ),
        (
            "a while",
            (f.at >= NOW - timedelta(minutes=5)) & (f.at < NOW + timedelta(minutes=5)),
            lambda d: d.row in {2, 3},
            TIME,
            "filtering_and_ordering_on_the_member_still_work",
        ),
        (
            "days and hours",
            (f.day > NOW.date()) & (f.hour < time(11)),
            lambda d: d.day > NOW.date() and d.hour < time(11),
            TIME,
            "",
        ),
    )
]


@pytest.mark.parametrize(("condition", "test"), CONDITIONS)
async def test_condition(make_store: Callable[[], DocumentStore], condition: Any, test: Test) -> None:  # noqa: ANN401
    async with make_store() as store, store.query_session() as session:
        query = session.query(Fruit).order_by(f.row).select(f.row)
        assert await query.where(condition).to_list() == [doc.row for doc in DOCS if test(doc)]
        assert await query.where(~condition).to_list() == [doc.row for doc in DOCS if not test(doc)]


KEYS: list[Any] = [
    pytest.param(name, id=name, marks=[marks(GROUPED, tests)] if tests else [])
    for name, tests in (
        ("category", "scalar_max_ordered_ascending scalar_min_ordered_descending scalar_key_ordered_and_paged"),
        ("color", "scalar_enum_key_ordered"),
        ("flag", "scalar_bool_key_ordered"),
        ("owner", "scalar_guid_key_ordered"),
        ("at", "scalar_datetimeoffset_key_ordered_descending"),
        ("size", "scalar_long_key_ordered"),
        ("price", "scalar_decimal_key_ordered_descending"),
        ("weight", "scalar_double_key_ordered"),
        ("day", ""),
        ("hour", ""),
        ("maybe_color", ""),
    )
]


def grouped(name: str) -> dict[Any, list[Fruit]]:
    groups: dict[Any, list[Fruit]] = {}
    for doc in DOCS:
        groups.setdefault(getattr(doc, name), []).append(doc)
    return groups


@pytest.mark.baseline(
    f"{GROUPED}.anonymous_projection_ordered_by_key",
    f"{GROUPED}.anonymous_projection_ordered_by_aggregate",
    f"{GROUPED}.member_init_dto_ordered_by_renamed_aggregate",
    f"{GROUPED}.constructor_dto_ordered_by_projected_member",
    f"{GROUPED}.object_projection_ordered_and_paged",
    f"{GROUPED}.scalar_aggregate_ordered_and_paged_takes_the_right_page",
    f"{GROUPED}.ordering_survives_a_having_clause",
    f"{GROUPED}.ordering_survives_a_where_before_the_group_by",
    f"{GROUPED}.then_by_breaks_the_tie_on_the_second_member",
    f"{GROUPED}.the_generated_sql_carries_the_ordering",
    f"{GROUPED}.a_scalar_projection_orders_by_its_own_expression",
)
@pytest.mark.parametrize("name", KEYS)
async def test_groups(make_store: Callable[[], DocumentStore], name: str) -> None:
    key: Any = getattr(f, name)
    groups = grouped(name)
    # As text, enums are in the order of their names.
    texts = make_store().options.json.enums is EnumStorage.STRING

    def rank(value: Any) -> Any:  # noqa: ANN401
        if value is None:
            return (1, 0)
        return (0, (value.name if texts else value.value) if isinstance(value, Enum) else value)

    keys = sorted(groups, key=rank)
    async with make_store() as store, store.query_session() as session:
        query = session.query(Fruit).group_by(key)
        assert await query.order_by(key).select(key).to_list() == keys
        assert await query.order_by(key.desc()).select(key).to_list() == keys[::-1]
        assert await query.order_by(key).offset(1).limit(1).select(key).to_list() == keys[1:2]

        total = func.sum(f.number)
        totals = sorted(
            ((value, sum(d.number for d in docs), len(docs)) for value, docs in groups.items()),
            key=lambda row: (-row[1], rank(row[0])),
        )
        ordered = query.order_by(total.desc(), key).select(key, total, func.count())
        assert await ordered.to_list() == totals
        assert await ordered.offset(1).limit(2).to_list() == totals[1:3]
        assert await ordered.having(func.count() > 1).to_list() == [row for row in totals if row[2] > 1]

        larger = [[d.number for d in docs if d.number >= 10] for docs in groups.values()]
        some = query.where(f.number >= 10).order_by(func.max(f.number)).select(func.max(f.number))
        assert await some.to_list() == sorted(max(numbers) for numbers in larger if numbers)


@pytest.mark.baseline(
    f"{GROUPED}.composite_key_ordered_by_each_part",
    f"{GROUPED}.then_by_applies_both_orderings_in_sequence",
    f"{GROUPED}.scalar_composite_key_member_ordered",
    f"{GROUPED}.nullable_aggregate_ordered",
)
async def test_groups_by_several_fields(make_store: Callable[[], DocumentStore]) -> None:
    pairs = sorted({(d.number, d.category) for d in DOCS})
    async with make_store() as store, store.query_session() as session:
        query = session.query(Fruit).group_by(f.number, f.category)
        assert await query.order_by(f.number, f.category).select(f.number, f.category).to_list() == pairs
        by_category = query.order_by(f.category.desc(), f.number).select(f.category)
        assert await by_category.to_list() == sorted((category for _, category in pairs), reverse=True)

        total = func.sum(f.maybe)
        ordered = (
            session.query(Fruit).group_by(f.category).order_by(total.desc().nulls_last()).select(f.category, total)
        )
        assert await ordered.to_list() == [("bananas", 50), ("apples", 1), ("cherries", None)]


def nothing_last(value: Any) -> tuple[bool, Any]:  # noqa: ANN401
    return value is None, 0 if value is None else value


ORDERS: list[Any] = [
    pytest.param(key, value, id=name)
    for name, key, value in (
        ("negative", -f.number, lambda d: -d.number),
        ("negative in a part", -f.weight, lambda d: -d.weight),
        ("remainder", f.row % 3, lambda d: d.row % 3),
        ("sum", f.number + f.size, lambda d: d.number + d.size),
        ("difference", f.size - f.row, lambda d: d.size - d.row),
        ("product", f.number * -2, lambda d: d.number * -2),
        ("floor", f.number // 3, lambda d: d.number // 3),
        ("quotient", f.number / 4, lambda d: d.number / 4),
        ("price", f.price - f.row * 2, lambda d: d.price - d.row * 2),
        ("a third of the price", f.price / 3, lambda d: d.price / 3),
        ("remainder of a float", func.mod(f.price, 2), lambda d: d.price % 2),
        ("length", func.length(f.category), lambda d: len(d.category)),
        ("joined texts", f.limb.name + f.category, lambda d: d.limb.name + d.category),
        ("distance", func.abs(f.number - 11), lambda d: abs(d.number - 11)),
        ("part of a text", func.substr(f.category, 2), lambda d: d.category[1:]),
        ("not", ~f.flag, lambda d: not d.flag),
        ("a condition", f.number > 10, lambda d: d.number > 10),
        ("maybe", f.maybe, lambda d: nothing_last(d.maybe)),
        ("a cell", f.grid[0][1], lambda d: nothing_last(d.grid[0][1] if d.grid else None)),
        ("number of leaves", f.branches[0].leaves.length(), lambda d: len(d.branches[0].leaves)),
        ("smallest tag", f.branches[0].name, lambda d: d.branches[0].name),
    )
]


@pytest.mark.baseline(
    f"{SORT}.ordering_matches_linq_to_objects_5957",
    f"{SORT}.chain_matches_linq_to_objects",
    f"{CHILD}.order_by_jagged_string_array_index",
    f"{CHILD}.order_by_member_of_jagged_indexed_child",
)
@pytest.mark.parametrize(("key", "value"), ORDERS)
async def test_order(make_store: Callable[[], DocumentStore], key: Any, value: Callable[[Fruit], Any]) -> None:  # noqa: ANN401
    """Also of what .NET refuses, such as a condition or the distance."""

    def rows(docs: Iterable[Fruit]) -> list[int]:
        return [doc.row for doc in docs]

    up = sorted(DOCS, key=lambda d: (value(d), d.row))
    down = sorted(sorted(DOCS, key=attrgetter("row")), key=value, reverse=True)
    async with make_store() as store, store.query_session() as session:
        query = session.query(Fruit).select(f.row)
        assert await query.order_by(key, f.row).to_list() == rows(up)
        assert await query.order_by(key).order_by(f.row).offset(2).limit(3).to_list() == rows(up[2:5])
        if not isinstance(value(DOCS[0]), tuple):
            assert await query.order_by(key.desc(), f.row).to_list() == rows(down)


@pytest.mark.baseline(f"{SORT}.after_select", f"{SORT}.second_order_by_over_select_many_children")
async def test_order_of_what_is_selected(make_store: Callable[[], DocumentStore]) -> None:
    b = each(f.branches)
    of_all = [(len(branch.tags), branch.name, doc.row) for doc in DOCS for branch in doc.branches]
    names = sorted(of_all, key=lambda x: (-x[0], x[1]))
    async with make_store() as store, store.query_session() as session:
        query = session.query(Fruit)
        numbers = await query.select(f.number, f.row).order_by(-f.number).order_by(f.row).to_list()
        assert numbers == sorted(((d.number, d.row) for d in DOCS), key=lambda x: (-x[0], x[1]))
        assert await query.select(f.number).distinct().order_by(f.number.desc()).to_list() == [30, 20, 10, 5]
        of_branches = query.join(b).order_by(b.tags.length().desc()).order_by(b.name, f.row)
        assert await of_branches.select(b.tags.length(), b.name, f.row).to_list() == names


@pytest.mark.baseline(
    f"{TIME}.select_nullable_dateonly_scalar_directly",
    f"{TIME}.select_nullable_timeonly_scalar_directly",
    f"{TIME}.select_distinct_dateonly_scalar",
    f"{TIME}.an_anonymous_type_keeps_the_kind_the_loaded_document_has",
    f"{TIME}.a_dto_keeps_the_kind_the_loaded_document_has",
)
async def test_times(make_store: Callable[[], DocumentStore]) -> None:
    async with make_store() as store, store.query_session() as session:
        query = session.query(Fruit).order_by(f.row)
        names = "at", "day", "hour", "maybe_day", "maybe_hour"
        rows = await query.select(*(getattr(f, name) for name in names)).to_list()
        assert rows == [tuple(getattr(doc, name) for name in names) for doc in DOCS]
        assert all(row[0].utcoffset() == timedelta(0) for row in rows)
        assert await query.select(f.maybe_day).to_list() == [doc.maybe_day for doc in DOCS]
        days = await session.query(Fruit).select(f.day).distinct().order_by(f.day).to_list()
        assert days == [day for day, _ in groupby(sorted(doc.day for doc in DOCS))]
