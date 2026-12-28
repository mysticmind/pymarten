"""One small question for each way to put a query together, with the answer that Python gives. From ``LinqTests``."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import date
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.database import MartenDatabases
from tests.loose import each, fields


class Color(IntEnum):
    RED = 0
    BLUE = 1


class Child(BaseModel):
    number: int
    name: str = ""
    tags: list[str] = []
    color: Color = Color.RED
    children: list[Child] = []


class Parent(BaseModel):
    id: int
    number: int
    name: str
    numbers: list[int] = []
    keys: list[UUID] = []
    words: list[str] = []
    colors: list[Color] = []
    doubles: list[float] = []
    flags: list[bool] = []
    grid: list[list[int]] = []
    children: list[Child] = []
    by_name: dict[str, int] = {}
    maybe: int | None = None


class Order(BaseModel):
    id: int
    parent: int
    amount: int
    day: date = date(2025, 1, 1)
    color: Color = Color.RED
    price: Decimal = Decimal(0)
    note: str = ""


KEYS = [UUID(int=number) for number in range(5)]
ANN = Parent(
    id=1,
    number=5,
    name="ann",
    numbers=[3, 1, 3],
    keys=KEYS[:2],
    words=["b", "a"],
    colors=[Color.RED, Color.BLUE],
    doubles=[1.5, 2.5],
    flags=[False, True],
    grid=[[1, 2], [3]],
    children=[
        Child(number=1, name="x", tags=["p", "q"], children=[Child(number=70)]),
        Child(number=9, name="y", color=Color.BLUE),
    ],
    by_name={"a": 3, "b": 1},
    maybe=4,
)
BOB = Parent(
    id=2,
    number=8,
    name="Bob",
    numbers=[7],
    words=["c"],
    grid=[[9]],
    children=[Child(number=2, name="z", tags=["q"])],
    by_name={"a": 1},
)
CID = Parent(id=3, number=-7, name="cid")
ORDERS = [
    Order(id=1, parent=1, amount=5, price=Decimal("1.1"), note="n"),
    Order(id=2, parent=1, amount=7, day=date(2025, 2, 1), price=Decimal("2.2"), note="n"),
    Order(id=3, parent=2, amount=5, color=Color.BLUE, note="m"),
    Order(id=4, parent=99, amount=1),
]

p, o = fields(Parent), fields(Order)
c, n, w = each(p.children), each(p.numbers), each(p.words)

type Ask = Callable[[Any], Awaitable[Any]]
CASES: list[Any] = []


def ask(name: str, question: Ask, answer: object, tests: str = "") -> None:
    """Add a question to the query for all parents. `tests` are those of .NET that ask it too."""
    marks = [pytest.mark.baseline(*(f"LinqTests.{test}" for test in tests.split()))] if tests else []
    CASES.append(pytest.param(question, answer, id=name, marks=marks))


def ids(name: str, condition: Any, answer: list[int], tests: str = "") -> None:  # noqa: ANN401
    ask(name, lambda q: q.where(condition).order_by(p.id).select(p.id).to_list(), answer, tests)


def joined(q: Any) -> Any:  # noqa: ANN401
    return q.join(o, o.parent == p.id)


def left(q: Any) -> Any:  # noqa: ANN401
    return q.outer_join(o, o.parent == p.id)


def paged(q: Any, limit: int | None = 1, offset: int = 0) -> Any:  # noqa: ANN401
    q = q.order_by(p.id).offset(offset)
    return (q if limit is None else q.limit(limit)).from_self()


# Items of lists in rows of their own.
MANY, FIRST = "select_many_regressions", "first_and_single_after_select_many"
ask(
    "items of a page",
    lambda q: paged(q).join(c).order_by(c.number).select(c.number).to_list(),
    [1, 9],
    f"{MANY}.take_then_select_many_children {MANY}.paged_parents ",
)
ask(
    "items after a skip",
    lambda q: paged(q, None, 1).join(c).select(c.number).to_list(),
    [2],
    f"{MANY}.skip_then_select_many_children",
)
ask(
    "items of a page in the middle",
    lambda q: paged(q, 1, 1).join(c).select(c.number).to_list(),
    [2],
    f"{MANY}.skip_take_then_select_many_children",
)
ask(
    "values of a page",
    lambda q: paged(q).join(n).order_by(n).select(n).to_list(),
    [1, 3, 3],
    f"{MANY}.take_then_select_many_values",
)
ask(
    "values after a skip",
    lambda q: paged(q, None, 1).join(n).select(n).to_list(),
    [7],
    f"{MANY}.skip_then_select_many_values {MANY}.skip_take_then_select_many_values",
)
ask(
    "a page of the values of a page",
    lambda q: paged(q, 2).join(n).order_by(n).offset(1).limit(2).select(n).to_list(),
    [3, 3],
    f"{MANY}.take_select_many_take {MANY}.skip_take_select_many_skip {MANY}.skip_take_select_many_skip_take "
    f"{MANY}.take_select_many_values_take {MANY}.skip_take_select_many_values_skip",
)
ask(
    "a page of values",
    lambda q: q.join(n).order_by(n).offset(1).limit(2).select(n).to_list(),
    [3, 3],
    f"{MANY}.select_many_then_take {MANY}.select_many_then_skip_take {MANY}.skip_and_take_after",
)
ask("count of items of a page", lambda q: paged(q).join(c).count(), 2, f"{MANY}.can_use_select_many_with_integer_count")
ask(
    "condition before a page",
    lambda q: paged(q.where(p.number > 5)).join(n).select(n).to_list(),
    [7],
    f"{MANY}.where_before_the_paging {MANY}.where_on_the_parents",
)
ask(
    "condition on items of a page",
    lambda q: paged(q, 2).join(c).where(c.number > 1).order_by(c.number).select(c.name).to_list(),
    ["z", "y"],
    f"{MANY}.where_after_the_select_many {MANY}.order_by_after_the_select_many {MANY}.select_after_the_select_many",
)
ask(
    "condition on values of a page",
    lambda q: paged(q, 2).join(n).where(n > 3).select(n).to_list(),
    [7],
    f"{MANY}.where_after_the_select_many_values",
)
ask(
    "distinct values of a page",
    lambda q: paged(q).join(n).select(n).distinct().order_by(n).to_list(),
    [1, 3],
    f"{MANY}.distinct_after_the_select_many",
)
ask(
    "whether a page has items",
    lambda q: paged(q, None, 2).join(c).exists(),
    False,
    f"{MANY}.any_after_paged_select_many ",
)
ask(
    "whether anything has items",
    lambda q: q.join(n).where(n == 7).exists(),
    True,
    f"{MANY}.any_without_paging_asks_every_parent {MANY}.any_looks_past_the_first_document",
)
ask(
    "first item of a page",
    lambda q: paged(q).join(c).order_by(c.number.desc()).select(c.number).first(),
    9,
    f"{MANY}.first_or_default_after_paged_select_many ",
)
ask(
    "only item of a page",
    lambda q: paged(q, 1, 1).join(c).select(c.number).one_or_none(),
    2,
    f"{MANY}.single_or_default_after_paged_select_many {MANY}.single_or_default",
)
ask(
    "all values",
    lambda q: q.join(n).order_by(n).select(n).to_list(),
    [1, 3, 3, 7],
    f"{MANY}.int_values {MANY}.int_array {MANY}.flattens_and_counts_the_duplicated_column "
    "select_many.can_do_simple_select_many_against_simple_array",
)
ask(
    "all words",
    lambda q: q.join(w).order_by(w).select(w).to_list(),
    ["a", "b", "c"],
    f"{MANY}.string_values {MANY}.string_array select_many.can_do_simple_select_many_against_generic_list",
)
ask(
    "all keys",
    lambda q: (lambda k: q.join(k).order_by(k).select(k).to_list())(each(p.keys)),
    KEYS[:2],
    f"{MANY}.guid_values {MANY}.guid_array",
)
ask(
    "some values in order",
    lambda q: q.join(n).where(n > 1).order_by(n.desc()).select(n).to_list(),
    [7, 3, 3],
    "select_many.select_many_on_value_collection_with_where_and_order_by",
)
ask(
    "some words in order",
    lambda q: q.join(w).where(w != "a").order_by(w.desc()).select(w).to_list(),
    ["c", "b"],
    "select_many.select_many_on_value_collection_with_where_and_order_by_on_strings",
)
ask(
    "number of distinct values",
    lambda q: q.join(n).select(n).distinct().count(),
    3,
    "select_many.distinct_and_count select_many.select_many_on_value_collection_with_distinct_and_count "
    f"{MANY}.distinct_then_count_after_projecting {MANY}.distinct_before_projecting",
)
ask(
    "some items",
    lambda q: q.join(c).where(c.color == Color.BLUE).select(c).to_list(),
    [ANN.children[1]],
    f"{MANY}.the_element_itself select_many.select_many_with_chained_where",
)
ask(
    "a page of some items",
    lambda q: q.join(c).where(c.number < 9).order_by(c.number.desc()).offset(1).limit(1).select(c.name).to_list(),
    ["x"],
    "select_many.select_many_with_chained_where_and_order "
    "select_many.select_many_with_chained_where_and_order_and_skip_and_take",
)
ask(
    "number of some items",
    lambda q: q.join(c).where(c.number > 1).count(),
    2,
    "select_many.select_many_against_complex_type_with_count "
    "select_many.select_many_against_complex_type_with_count_async "
    "select_many.can_query_with_where_clause_and_count_after_the_select_many",
)
ask(
    "number of no items",
    lambda q: q.join(c).where(c.number > 100).count(),
    0,
    "select_many.select_many_with_count_when_none_match_does_not_throw "
    "select_many.select_many_with_count_when_none_match_does_not_throw_async",
)
ask(
    "items with their parent",
    lambda q: q.join(c).order_by(p.id, c.number).select(p.id, c.number).to_list(),
    [(1, 1), (1, 9), (2, 2)],
    f"{MANY}.child_documents_to_an_anonymous_type {MANY}.child_documents_to_a_dto {MANY}.query_syntax",
)
ask(
    "only of the parent",
    lambda q: q.join(n).order_by(p.id).select(p.name).to_list(),
    ["ann", "ann", "ann", "Bob"],
    f"{MANY}.a_member_of_the_parent_only",
)
ask(
    "items of items",
    lambda q: (lambda g: q.join(c).join(g).order_by(p.id, g).select(p.id, g).to_list())(each(c.tags)),
    [(1, "p"), (1, "q"), (2, "q")],
    "select_many.select_many_2_deep select_many.try_n_deep_smoke_test",
)
ask(
    "models of items",
    lambda q: (lambda g: q.join(c).join(g).select(g.number).to_list())(each(c.children)),
    [70],
    f"{FIRST}.first_over_child_documents_of_the_same_type",
)
ask(
    "computed from items",
    lambda q: q.join(c).order_by(c.number).select(c.number * 2 + 1).to_list(),
    [3, 5, 19],
    f"{MANY}.child_arithmetic {MANY}.order_by_a_member_before_projecting_children",
)
ask(
    "computed from values",
    lambda q: q.join(n).order_by(n).select(n % 2, n * 2 - 1, n / 2).to_list(),
    [(1, 1, 0.5), (1, 5, 1.5), (1, 5, 1.5), (1, 13, 3.5)],
    f"{MANY}.int_modulo {MANY}.int_arithmetic {MANY}.int_floating_division "
    f"{MANY}.order_by_the_element_before_projecting_values",
)
ask(
    "computed from words",
    lambda q: q.join(w).order_by(w).select(func.upper(w), func.lower(w), func.length(w), w + "!", p.name + w).to_list(),
    [("A", "a", 1, "a!", "anna"), ("B", "b", 1, "b!", "annb"), ("C", "c", 1, "c!", "Bobc")],
    f"{MANY}.string_to_upper {MANY}.string_to_lower {MANY}.string_length {MANY}.string_concatenation",
)
ask(
    "text of items",
    lambda q: q.join(c).order_by(c.name).select(func.upper(c.name), c.color).to_list(),
    [("X", Color.RED), ("Y", Color.BLUE), ("Z", Color.RED)],
    f"{MANY}.child_string_method {MANY}.child_string_member {MANY}.child_int_member {MANY}.child_anonymous_type",
)
ask("sum of values", lambda q: q.join(n).sum(n), 14, f"{MANY}.aggregates_of_a_projection")
ask("largest of items", lambda q: q.join(c).max(c.number), 9)
ask(
    "no items",
    lambda q: q.where(p.id == 3).join(n).select(n).to_list(),
    [],
    f"{MANY}.nothing_to_flatten",
)

# The first or only item.
ask(
    "first value",
    lambda q: q.join(n).order_by(n).select(n).first(),
    1,
    f"{FIRST}.first_over_a_value_collection {FIRST}.first_over_a_number_array "
    f"{FIRST}.first_or_default_over_a_value_collection {FIRST}.where_and_order_by_then_first_over_a_value_collection ",
)
ask(
    "last value first",
    lambda q: q.join(n).order_by(n.desc()).select(n).first(),
    7,
    f"{FIRST}.order_by_descending_then_first_or_default_over_a_value_collection",
)
ask(
    "first of no values",
    lambda q: q.where(p.id == 3).join(n).select(n).first(),
    None,
    f"{FIRST}.first_or_default_over_a_value_collection_when_nothing_flattens "
    f"{FIRST}.first_or_default_with_predicate_over_a_value_collection_miss",
)
ask(
    "only value",
    lambda q: q.join(n).where(n > 3).select(n).one(),
    7,
    f"{FIRST}.single_with_predicate_over_a_value_collection {FIRST}.where_then_single_over_a_value_collection "
    f"{FIRST}.single_or_default_with_predicate_over_a_value_collection {MANY}.single_after_a_projection",
)
ask(
    "first item",
    lambda q: q.join(c).order_by(c.number).select(c).first(),
    ANN.children[0],
    f"{FIRST}.first_over_child_documents {FIRST}.first_or_default_over_child_documents "
    f"{FIRST}.order_by_then_first_over_child_documents ",
)
ask(
    "first of some items",
    lambda q: q.join(c).where(c.number > 1).order_by(c.number).select(c.number).first(),
    2,
    f"{FIRST}.first_with_predicate_over_child_documents {FIRST}.where_then_first_over_child_documents "
    f"{FIRST}.where_and_order_by_then_first_with_predicate_over_child_documents",
)
ask(
    "last item first",
    lambda q: q.join(c).order_by(c.number.desc()).select(c.number).first(),
    9,
    f"{FIRST}.order_by_descending_then_first_or_default_over_child_documents",
)
ask(
    "first of no items",
    lambda q: q.join(c).where(c.number > 100).select(c).first(),
    None,
    f"{FIRST}.first_or_default_over_child_documents_when_nothing_flattens",
)
ask(
    "only item",
    lambda q: q.join(c).where(c.number == 9).select(c.name).one_or_none(),
    "y",
    f"{FIRST}.single_or_default_with_predicate_over_child_documents",
)

# Positions in lists.
INDEX, CHILD, SORT = "collection_indexing", "child_collection_regressions", "ordering_regressions"
ids("value at", p.numbers[0] == 3, [1], f"{INDEX}.list_indexer_on_scalar_collection")
ids("value after", p.numbers[0] > 3, [2], f"{INDEX}.list_indexer_with_numeric_comparison")
ids(
    "field of item at",
    p.children[0].name == "z",
    [2],
    f"{INDEX}.list_indexer_into_complex_element_member {INDEX}.element_at_into_complex_element",
)
ids("value of a row", p.grid[0][1] == 2, [1])
ids(
    "position past the end",
    p.numbers[10] == 2,
    [],
    f"{INDEX}.out_of_range_index_simply_does_not_match {CHILD}.an_index_past_the_end_matches_nothing",
)
ids("nothing at", p.numbers[0] == None, [3], f"{INDEX}.indexed_element_null_check")  # noqa: E711
ask(
    "select past the end",
    lambda q: q.order_by(p.id).select(p.numbers[10]).to_list(),
    [None, None, None],
    f"{CHILD}.selecting_an_index_past_the_end_reads_null_or_default",
)
ask(
    "select positions",
    lambda q: q.order_by(p.id).select(p.numbers[0], p.words[0], p.doubles[1], p.flags[1]).to_list(),
    [(3, "b", 2.5, True), (7, "c", None, None), (None, None, None, None)],
    f"{CHILD}.select_value_array_index_from_a_local {CHILD}.select_element_at {CHILD}.select_string_list_indexer "
    f"{CHILD}.select_double_array_index {CHILD}.select_bool_array_index "
    f"{CHILD}.select_indexes_into_an_anonymous_type {CHILD}.select_indexes_into_a_record",
)
ask(
    "select a field at",
    lambda q: q.order_by(p.id).select(p.children[0].name).to_list(),
    ["x", "z", None],
    f"{CHILD}.select_member_of_list_indexed_child",
)
ask(
    "select an item at",
    lambda q: q.order_by(p.id).select(p.children[0]).to_list(),
    [ANN.children[0], BOB.children[0], None],
    f"{CHILD}.select_indexed_child",
)
ask(
    "select rows",
    lambda q: q.order_by(p.id).select(p.grid[0], p.grid[0][1]).to_list(),
    [([1, 2], 2), ([9], None), (None, None)],
    f"{CHILD}.select_indexed_row_of_a_jagged_array {CHILD}.select_jagged_array_index_from_locals "
    f"{CHILD}.select_nested_list_indexer",
)
ask(
    "order by a position",
    lambda q: q.order_by(p.numbers[0].desc()).where(p.id < 3).select(p.id).to_list(),
    [2, 1],
    f"{CHILD}.order_by_value_array_index_from_a_local {CHILD}.order_by_element_at",
)
ask(
    "order by a word, nothing last",
    lambda q: q.order_by(p.words[0]).select(p.id).to_list(),
    [1, 2, 3],
    f"{CHILD}.order_by_string_array_index {CHILD}.order_by_string_list_indexer "
    f"{CHILD}.order_by_an_index_past_the_end_sorts_the_missing_values_last",
)
ask(
    "order by a row and a field",
    lambda q: q.order_by(p.grid[0][0], p.children[0].number).select(p.id).to_list(),
    [1, 2, 3],
    f"{CHILD}.order_by_jagged_array_index_from_locals {CHILD}.order_by_nested_list_indexer "
    f"{CHILD}.order_by_member_of_indexed_child {CHILD}.order_by_member_of_list_indexed_child {CHILD}.then_by_an_index",
)
ask(
    "order by a length",
    lambda q: q.order_by(p.children.length()).select(p.id).to_list(),
    [3, 2, 1],
    f"{SORT}.can_order_by_array_length",
)
ids(
    "length",
    p.numbers.length() == 1,
    [2],
    f"{SORT}.query_by_list_sub_collection_count query_against_child_collections.query_against_number_array_count",
)

# Conditions on lists.
AGAINST, ONE = "query_against_child_collections", "is_one_of_operator"
ids(
    "any item",
    p.children.any(lambda x: x.name == "z"),
    [2],
    f"{AGAINST}.can_query_with_an_any_operator {AGAINST}.can_query_with_containment_operator",
)
ids(
    "both of one item",
    p.children.any(lambda x: (x.number == 1) & (x.name == "y")),
    [],
    f"{AGAINST}.can_query_with_an_any_operator_that_does_a_multiple_search_within_the_collection",
)
ids(
    "either within an item, and more",
    p.children.any(lambda x: ((x.number == 1) | (x.number == 2)) & (x.color == Color.RED)) & (p.number > 5),
    [2],
)
ids("any with a name", p.children.any(lambda x: x.name != ""), [1, 2])
ids(
    "enum of an item",
    p.children.any(lambda x: x.color == Color.BLUE),
    [1],
    f"{AGAINST}.can_query_on_enum_properties ",
)
ids("enum of an item in", p.children.any(lambda x: x.color.in_([Color.BLUE])), [1])
ids(
    "item of an item",
    p.children.any(lambda x: x.children.any(lambda y: y.number == 70)),
    [1],
    f"{AGAINST}.can_query_on_deep_properties deep_searches.query_three_deep",
)
ids("item compared with its document", p.children.any(lambda x: x.number > p.number), [1])
ids("nothing in it", ~p.numbers.any(), [3])
ids("anything in it", p.numbers.any(), [1, 2], f"{AGAINST}.naked_any_hit_without_predicate")
ids(
    "any value",
    p.numbers.any(lambda x: x == 7),
    [2],
    f"{AGAINST}.query_against_number_list_with_any",
)
ids("any value over", p.numbers.any(lambda x: x > 2), [1, 2])
ids(
    "contains a value",
    p.numbers.contains(3),
    [1],
    f"{AGAINST}.query_against_number_array {AGAINST}.query_against_number_list",
)
ids(
    "contains a word",
    p.words.contains("c"),
    [2],
    f"{AGAINST}.query_against_string_array {AGAINST}.query_against_string_array_with_Any",
)
ids(
    "does not contain",
    ~p.numbers.contains(3),
    [2, 3],
    f"{CHILD}.negated_contains {CHILD}.ExpressionWithNotContainsReturnsCorrectResults",
)
ids(
    "contains one of",
    p.words.any(lambda x: x.in_(["a", "c"])),
    [1, 2],
    f"{AGAINST}.query_string_array_intersects_array {AGAINST}.query_string_list_intersects_array",
)
ids(
    "contains one of these keys",
    p.keys.any(lambda key: key.in_(KEYS[1:3])),
    [1],
    f"{AGAINST}.query_guid_array_intersects_array {AGAINST}.query_guid_list_intersects_array "
    "contains_regressions.query_on_duplicated_guid_array_field_test",
)
ids("contains a key", p.keys.contains(KEYS[1]), [1])
ids("contains an enum", p.colors.contains(Color.BLUE), [1])
ids("only these", p.numbers.is_subset_of([7, 8]), [2, 3])
ids("all of these", p.numbers.contains_all([1, 3]), [1])
ids("smallest", p.numbers.min() == 1, [1])
ids("average of items", p.children.average(lambda x: x.number) == 5, [1])
ids("sum of nothing", p.numbers.sum() == 0, [3])
ids("every item", p.children.all(lambda x: x.number > 1), [2, 3])

ids(
    "any item or its document, and any item",
    (p.children.any(lambda x: x.name.contains("z")) | (p.name == "ann"))
    & p.children.any(lambda x: x.name.contains("z")),
    [2],
    f"{AGAINST}.bug_3710_can_query_childcollection_inside_nested_or",
)
ids(
    "list in an item",
    p.children.any(lambda x: x.tags.contains("p")),
    [1],
    f"{CHILD}.Bug_nested_array_querying",
)
ask(
    "without case, upwards",
    lambda q: q.order_by(func.lower(p.name)).select(p.name).to_list(),
    ["ann", "Bob", "cid"],
    f"{SORT}.query_with_order_by_for_string_property_with_comparer",
)

# Joins.
JOIN, GROUP, FIRST_JOIN = "join_operators", "grouping_regressions", "group_join_operator"
ask(
    "both sides",
    lambda q: joined(q).order_by(o.id).select(p.id, o.id).to_list(),
    [(1, 1), (1, 2), (2, 3)],
    f"{FIRST_JOIN}.GroupJoin_simple_inner_join {FIRST_JOIN}.GroupJoin_project_to_anonymous_type "
    f"{JOIN}.tuple_of_members_returns_both_values {FIRST_JOIN}.GroupJoin_inner_join_with_duplicated_inner_key",
)
ask(
    "one whole side",
    lambda q: joined(q).order_by(o.id).select(o).to_list(),
    ORDERS[:3],
    f"{JOIN}.join_returning_one_whole_side",
)
ask(
    "both whole sides",
    lambda q: joined(q).where(p.id == 2).select(p, o).to_list(),
    [(BOB, ORDERS[2])],
    f"{JOIN}.join_projecting_both_documents {JOIN}.tuple_result_selector_returns_both_documents "
    f"{JOIN}.join_where_on_the_outer_side_after_the_join {JOIN}.tuple_join_then_filtered_and_projected",
)
ask(
    "the first side again",
    lambda q: joined(q).where(o.amount == 5).order_by(p.id.desc()).select(p.name).to_list(),
    ["Bob", "ann"],
    f"{GROUP}.outer_projection_returns_the_joined_outer_rows "
    f"{GROUP}.outer_projection_can_be_ordered_after_the_selectmany "
    f"{GROUP}.outer_projection_can_be_filtered_after_the_selectmany "
    f"{FIRST_JOIN}.GroupJoin_select_outer_entity_properties",
)
ask(
    "conditions on both sides",
    lambda q: joined(q).where(o.amount > p.number, o.color == Color.RED).select(o.id).to_list(),
    [2],
    f"{GROUP}.post_select_many_where_filters_on_inner_member {GROUP}.post_select_many_where_filters_on_outer_member "
    f"{FIRST_JOIN}.GroupJoin_inner_join_with_multiple_wheres_on_inner_source",
)
ask("sum of a join", lambda q: joined(q).sum(o.amount), 17, f"{GROUP}.scalar_sum_over_inner_join")
ask(
    "sum of some of a join",
    lambda q: joined(q).where(o.amount == 5).sum(o.amount),
    10,
    f"{GROUP}.post_select_many_where_then_sum_chains",
)
ask("sum of the first side", lambda q: joined(q).sum(p.number), 18, f"{GROUP}.object_projection_sum_of_outer_member")
ask(
    "decimal sum of a join",
    lambda q: joined(q).sum(o.price),
    Decimal("3.3"),
    f"{GROUP}.scalar_decimal_sum_over_inner_join",
)
ask("smallest of a join", lambda q: joined(q).min(o.amount), 5, f"{GROUP}.scalar_min_and_max_over_inner_join")
ask("largest of a join", lambda q: joined(q).max(o.amount), 7, f"{GROUP}.object_projection_min_and_max")
ask(
    "average of a join",
    lambda q: joined(q).where(p.id == 1).average(o.amount),
    6.0,
    f"{GROUP}.scalar_average_over_inner_join_returns_double {GROUP}.object_projection_average_returns_double",
)
ask(
    "number of rows of a join",
    lambda q: joined(q).count(),
    3,
    f"{FIRST_JOIN}.GroupJoin_with_Count {FIRST_JOIN}.GroupJoin_with_Count_and_duplicated_key "
    f"{GROUP}.object_projection_count_without_distinct_is_unaffected",
)
ask(
    "first of a join",
    lambda q: joined(q).order_by(o.id).select(o.id).first(),
    1,
    f"{FIRST_JOIN}.GroupJoin_with_First",
)


def distinct(name: str, field: Any, values: list[Any], test: str) -> None:  # noqa: ANN401
    ask(
        f"distinct {name} of a join",
        lambda q: joined(q).select(field).distinct().order_by(field).to_list(),
        values,
        f"{GROUP}.scalar_projection_{test}_values",
    )


distinct("numbers", o.amount, [5, 7], "distinct_tolist")
distinct("texts", o.note, ["m", "n"], "string_distinct")
distinct("decimals", o.price, [Decimal(0), Decimal("1.1"), Decimal("2.2")], "decimal_distinct")
distinct("enums", o.color, [Color.RED, Color.BLUE], "enum_distinct")
distinct("days", o.day, [date(2025, 1, 1), date(2025, 2, 1)], "dateonly_distinct")
ask(
    "number of distinct values of a join",
    lambda q: joined(q).select(o.amount).distinct().count(),
    2,
    f"{GROUP}.scalar_projection_distinct_count {GROUP}.scalar_projection_distinct_long_count",
)
ask(
    "number of distinct pairs",
    lambda q: joined(q).select(o.amount, p.id).distinct().count(),
    3,
    f"{GROUP}.object_projection_distinct_count {GROUP}.object_projection_distinct_keeps_rows_differing_in_one_field",
)
ask(
    "groups of a join",
    lambda q: joined(q).group_by(p.id).order_by(p.id).select(p.id, func.count(), func.sum(o.amount)).to_list(),
    [(1, 2, 12), (2, 1, 5)],
    f"{GROUP}.group_by_over_the_join_counts_and_sums_the_joined_rows",
)
ask(
    "groups of some of a join",
    lambda q: joined(q).where(o.color == Color.RED).group_by(p.id).select(p.id, func.count()).to_list(),
    [(1, 2)],
    f"{GROUP}.group_by_over_the_join_respects_a_filter_on_the_inner_side",
)
ask(
    "some groups of a join",
    lambda q: joined(q).group_by(p.id).having(func.sum(o.amount) > 5).select(p.id).to_list(),
    [1],
)
ask(
    "those without a partner too",
    lambda q: left(q).order_by(p.id, o.amount).select(p.id, o.amount).to_list(),
    [(1, 5), (1, 7), (2, 5), (3, None)],
    f"{FIRST_JOIN}.GroupJoin_DefaultIfEmpty_left_join {JOIN}.left_join_with_where_before_and_ordering_after "
    f"{FIRST_JOIN}.GroupJoin_left_join_with_duplicated_inner_key "
    f"{GROUP}.left_join_nullable_inner_scalar_yields_null_for_childless_outer",
)
ask(
    "whole without a partner",
    lambda q: left(q).where(p.id == 3).select(p, o).to_list(),
    [(CID, None)],
    f"{JOIN}.left_join_keeps_an_unmatched_outer_with_a_null_inner "
    f"{JOIN}.tuple_left_join_has_a_null_inner_for_an_unmatched_outer {JOIN}.left_join_then_a_where_on_the_outer_side",
)
ask(
    "number of rows with those",
    lambda q: left(q).count(),
    4,
    f"{JOIN}.count_over_a_left_join",
)
ask(
    "sum with those",
    lambda q: left(q).sum(o.amount),
    17,
    f"{GROUP}.scalar_sum_over_left_join_ignores_null_inner "
    f"{GROUP}.object_projection_sum_over_left_join_ignores_unmatched",
)
ask("only those", lambda q: left(q).where(o.id == None).select(p.id).to_list(), [3])  # noqa: E711
ask(
    "a page of those",
    lambda q: left(q).order_by(p.id.desc(), o.id).limit(1).select(p.id, o.id).to_list(),
    [(3, None)],
    f"{SORT}.then_by_outer_id_descending_with_paging_after_left_join",
)
ask(
    "order of those",
    lambda q: left(q).order_by(p.id).select(p.id).to_list(),
    [1, 1, 2, 3],
    f"{SORT}.order_by_outer_id_after_left_join {SORT}.over_joined_rows",
)

# Order, selection and plain conditions.
ask(
    "a key of a dictionary",
    lambda q: q.order_by(p.by_name["a"]).select(p.id).to_list(),
    [2, 1, 3],
    f"{SORT}.orders_by_the_requested_key_not_the_whole_dictionary {SORT}.orders_by_a_non_string_dictionary_value "
    f"{SORT}.smoke_test_can_order_by_not_string_values_in_dictionary",
)
ask(
    "the other way round",
    lambda q: q.where(p.id < 3).order_by(p.by_name["a"].desc()).select(p.id).to_list(),
    [1, 2],
    f"{SORT}.orders_descending_by_the_requested_key",
)
ask(
    "without case",
    lambda q: q.order_by(func.lower(p.name).desc()).select(p.id).to_list(),
    [3, 2, 1],
    f"{SORT}.query_with_order_by_descending_for_string_property_with_comparer",
)
ask(
    "order after items",
    lambda q: q.join(c).order_by(c.name.desc()).select(c.name).to_list(),
    ["z", "y", "x"],
    f"{SORT}.after_select_many {SORT}.after_select_many_over_child_documents",
)
ask(
    "whole dictionaries and lists",
    lambda q: q.order_by(p.id).select(p.by_name, p.numbers, p.by_name["b"]).to_list(),
    [({"a": 3, "b": 1}, [3, 1, 3], 1), ({"a": 1}, [7], None), ({}, [], None)],
)
COUNT, SELECT = "select_regressions", "select_clause_usage"
ask(
    "number of some items of each",
    lambda q: q.order_by(p.id).select(p.children.count(lambda x: x.number > 5)).to_list(),
    [1, 0, 0],
    f"{COUNT}.count_with_a_predicate_is_computed_in_the_database {COUNT}.an_empty_collection_counts_zero",
)
ask(
    "number of items by several conditions",
    lambda q: q.order_by(p.id).select(p.children.count(lambda x: (x.number > 5) | x.name.startswith("x"))).to_list(),
    [2, 0, 0],
    f"{COUNT}.compound_predicates_are_translated {COUNT}.string_predicates_reach_the_jsonpath_tier_too",
)
ask(
    "number of items of each",
    lambda q: q.order_by(p.id).select(p.numbers.length()).to_list(),
    [3, 1, 0],
    f"{COUNT}.count_without_a_predicate_is_the_array_length",
)
ask(
    "computed",
    lambda q: q.order_by(p.id).select(p.number * 2 + 1, -p.number, p.number / 2, p.maybe + 1).to_list(),
    [(11, -5, 2.5, 5), (17, -8, 4.0, None), (-13, 7, -3.5, None)],
    f"{COUNT}.arithmetic {COUNT}.negation {COUNT}.floating_division",
)
ask(
    "computed text",
    lambda q: q.order_by(p.id).select(func.upper(p.name), p.name + "/" + p.name).to_list(),
    [("ANN", "ann/ann"), ("BOB", "Bob/Bob"), ("CID", "cid/cid")],
    f"{COUNT}.to_upper {COUNT}.concatenation",
)
ask(
    "a constant with a quote",
    lambda q: q.order_by(p.id).select(p.id, sa.literal("it's")).to_list(),
    [(1, "it's"), (2, "it's"), (3, "it's")],
    f"{COUNT}.projected_constant_string_with_quote_is_escaped_not_injected",
)
ask(
    "select before where",
    lambda q: q.select(p.name).where(p.number > 5).to_list(),
    ["Bob"],
    f"{COUNT}.select_before_where_matches_where_before_select_different_type "
    f"{COUNT}.select_before_where_with_same_type {COUNT}.select_before_where_with_first_or_default",
)
ask(
    "count after select",
    lambda q: q.select(p.name).where(p.number > 0).count(),
    2,
    f"{COUNT}.select_before_where_with_count",
)
ask(
    "one field",
    lambda q: q.order_by(p.name.collate("C")).select(p.name).to_list(),
    ["Bob", "ann", "cid"],
    f"{SELECT}.use_select_in_query_for_one_field",
)
ask(
    "one field of the first",
    lambda q: q.order_by(p.id).select(p.name).first(),
    "ann",
    f"{SELECT}.use_select_in_query_for_first_in_collection",
)
ids("negative remainder", func.abs(p.number) % 5 == 2, [3])
ids("division", p.number / 2 == 2.5, [1])
ids("without case and equal", func.lower(p.name) == "bob", [2])
ids("ends without case", p.name.iendswith("OB"), [2], "string_filtering.can_search_case_insensitive")
ids("one of none", p.number.in_([]), [])
ids("not one of none", p.number.not_in([]), [1, 2, 3])
ids("one of", p.number.in_([5, 8]), [1, 2], f"{ONE}.can_query_against_integers {ONE}.can_query_against_integers_list")
ids(
    "not one of",
    p.number.not_in([5, 8]),
    [3],
    f"{ONE}.can_query_against_integers_with_not_operator {ONE}.can_query_against_integers_with_not_operator_list",
)
ids("name is one of", p.name.in_(["ann"]), [1], f"{ONE}.can_query_against_strings {ONE}.can_query_against_strings_list")
ids(
    "name is not one of",
    p.name.not_in(["ann"]),
    [2, 3],
    f"{ONE}.can_query_against_strings_with_not_operator {ONE}.can_query_against_strings_with_not_operator_list",
)
ids("nothing is one of", p.maybe.in_([None]), [2, 3])

# What .NET computes in memory, or refuses.
WHERE, KEYED = "where_clause_regressions", "dictionary_regressions"
ask(
    "large numbers",
    lambda q: q.order_by(p.id).select(sa.cast(p.number, sa.BigInteger) * 10_000_000_000 - p.id).to_list(),
    [49_999_999_999, 79_999_999_998, -70_000_000_003],
    f"{COUNT}.long_arithmetic {COUNT}.widening",
)
ask(
    "ids and enums as text and numbers",
    lambda q: (
        joined(q)
        .where(o.id == 3)
        .select(sa.cast(p.id, sa.Text), sa.cast(o.id, sa.String) + "!", sa.cast(o.color, sa.Integer))
        .to_list()
    ),
    [("2", "3!", 1)],
    f"{COUNT}.id_to_string {COUNT}.int_to_string {COUNT}.enum_cast {COUNT}.enum_as_int",
)
ask(
    "UUIDs as text",
    lambda q: (lambda k: q.join(k).order_by(k.desc()).select(sa.cast(k, sa.Text)).to_list())(each(p.keys)),
    [str(KEYS[1]), str(KEYS[0])],
    f"{COUNT}.guid_member_to_string {MANY}.guid_to_string",
)
ask(
    "values as other types",
    lambda q: q.join(n).order_by(n).limit(2).select(-sa.cast(n, sa.BigInteger), sa.cast(n, sa.Text)).to_list(),
    [(-1, "1"), (-3, "3")],
    f"{MANY}.int_widened_and_negated {MANY}.int_to_string",
)
ask(
    "text and number of an item",
    lambda q: q.join(c).order_by(c.number).select(c.name + sa.cast(c.number, sa.Text), c.color).to_list(),
    [("x1", Color.RED), ("z2", Color.RED), ("y9", Color.BLUE)],
    f"{MANY}.child_concatenation_with_int {MANY}.child_enum_as_int {MANY}.child_anonymous_type_with_arithmetic",
)
ask(
    "values as objects",
    lambda q: q.join(n).order_by(n).limit(1).select_as(dict, value=n, twice=n * 2, five=sa.literal(5)).to_list(),
    [{"value": 1, "twice": 2, "five": 5}],
    f"{MANY}.value_anonymous_type {MANY}.value_dto {MANY}.value_object_initializer "
    f"{MANY}.a_projection_that_reads_a_captured_value",
)
ask(
    "items as objects",
    lambda q: q.join(c).where(c.number > 1).order_by(c.number).select_as(dict, name=c.name, number=c.number).to_list(),
    [{"name": "z", "number": 2}, {"name": "y", "number": 9}],
    f"{MANY}.child_dto",
)
ask(
    "constants on a page",
    lambda q: q.order_by(p.id).select(p.name, sa.literal(False), sa.literal(42)).offset(1).limit(1).to_list(),
    [("Bob", False, 42)],
    f"{COUNT}.literal_constants_in_a_record_constructor {COUNT}.literal_constants_in_a_paged_projection "
    f"{COUNT}.captured_constants_in_a_paged_projection {COUNT}.projected_numeric_constant_is_bound_as_parameter "
    f"{COUNT}.projected_constant_quote_is_escaped_in_generated_sql",
)
ask(
    "conditions before and after select",
    lambda q: q.where(p.number > 0).select(p.name).where(p.number < 8).where(p.name != "Bob").to_list(),
    ["ann"],
    f"{COUNT}.select_before_multiple_where_clauses {COUNT}.where_before_and_after_select "
    f"{COUNT}.select_before_where_with_string_comparison",
)
ask(
    "deep field, and a condition on it",
    lambda q: q.select(p.children[0].name).where(p.children[0].name == "z").to_list(),
    ["z"],
    f"{COUNT}.select_deep_member_before_where {COUNT}.get_the_deeply_nested_value_in_select "
    f"{COUNT}.nested_member_access_projects_through_the_json_path",
)
ask(
    "distinct objects",
    lambda q: q.join(c).select_as(dict, color=c.color).distinct().order_by(c.color).to_list(),
    [{"color": Color.RED}, {"color": Color.BLUE}],
    f"{COUNT}.distinct_composes_with_the_jsonb_build_object_projection",
)
ask(
    "a list as JSON",
    lambda q: q.order_by(p.id).select(p.name, p.maybe).json().to_text(),
    '[["ann",4],["Bob",null],["cid",null]]',
    f"{COUNT}.simple_select_uses_jsonb_build_object_and_can_stream_raw_json",
)
ask("latest day of a join", lambda q: joined(q).max(o.day), date(2025, 2, 1), f"{COUNT}.select_max_date_time")
ask(
    "number of items by either of two conditions",
    lambda q: q.order_by(p.id).select(p.children.count(lambda x: (x.name == "z") | (x.number > 4))).to_list(),
    [1, 1, 0],
    f"{COUNT}.a_predicate_the_jsonpath_tier_cannot_express_still_returns_the_right_answer",
)
ids(
    "the same number of items",
    p.children.count(lambda x: x.number > 5) == 1,
    [1],
    f"{COUNT}.the_count_agrees_with_the_same_predicate_in_a_where_clause",
)
ids("nothing", sa.false(), [], f"{WHERE}.Bug_2980 {WHERE}.query_soft_deleted_and_false")
ids("nothing else", (p.number > 0) & sa.false(), [], f"{WHERE}.return_correct_results")
ids("a condition or everything", sa.true() | (p.number > 5), [1, 2, 3], f"{WHERE}.pass_bool_into_query")
ids(
    "nothing to compare with",
    (p.number > 5) & (sa.literal(None, sa.Text).is_(None) | p.words.contains("a")),
    [2],
    f"{WHERE}.do_not_blow_up_in_linq_parsing {WHERE}.broken_linq_condition_3 "
    f"{WHERE}.behave_correctly_if_comparing_to_null_string",
)
ids(
    "either of two lists",
    p.keys.any(lambda key: key.in_(KEYS[:1])) | p.numbers.any(lambda x: x.in_([7])),
    [1, 2],
    f"{WHERE}.broken_linq_condition_1 {WHERE}.Bug_3025_broken_linq_condition_2",
)
ids(
    "text and a range",
    (p.name == "ann") & (p.number >= 0) & (p.number < 0 + 100),
    [1],
    f"{WHERE}.query_works",
)
ids("the value first", sa.literal("ann") == p.name, [1], f"{WHERE}.string_equality_equals_should_be_symmetric")
ids(
    "the value first, without case",
    sa.literal("bob") == func.lower(p.name),
    [2],
    f"{WHERE}.string_equality_equals_ignoring_case_should_be_symmetric",
)
ids("the number first", sa.literal(8) == p.number, [2], f"{WHERE}.object_equality_equals_should_be_symmetric")
ids(
    "JSON path",
    sa.text("d.data @? '$ ? (@.Numbers[*] > 5)'"),
    [2],
    f"{WHERE}.can_use_json_path_operations",
)
ids(
    "any words, and enums of items",
    p.words.any() & p.children.any() & p.children.any(lambda x: x.color == Color.BLUE),
    [1],
    f"{WHERE}.do_not_blow_up",
)
WITH_QUOTE = "with_quote_cannot_break_out_of_literal"
for name, key in (("quote", "nonexistent' = '' or 1=1 --"), ("brace", "nonexistent'}' is not null or '1'='1")):
    ids(f"a {name} in a key", p.by_name[key] == 1, [], f"{KEYED}.indexer_key_{WITH_QUOTE}")
    ids(
        f"has a key with a {name}",
        p.by_name.has_key(key),
        [],
        f"{KEYED}.containskey_{WITH_QUOTE}",
    )
ids("a key", p.by_name["b"] == 1, [1], f"{KEYED}.read_only_dictionary_indexer")
ids(
    "has a key",
    p.by_name.has_key("b"),
    [1],
    f"{KEYED}.read_only_dictionary_contains_key {KEYED}.read_only_dictionary_any_by_key",
)
ids("a key of all", p.by_name.keys().contains("a"), [1, 2], f"{KEYED}.read_only_dictionary_keys_contains")
ids("a value of all", p.by_name.values().contains(3), [1], f"{KEYED}.read_only_dictionary_values_contains")
ids("number of keys", p.by_name.length() == 1, [2], f"{KEYED}.read_only_dictionary_count")
ask(
    "order by a key that some have",
    lambda q: q.where(p.by_name.has_key("a")).order_by(p.by_name["a"].desc()).select(p.name).to_list(),
    ["ann", "Bob"],
    f"{KEYED}.read_only_dictionary_order_by_indexer",
)
ids(
    "contains one of these texts",
    p.words.any(lambda x: x.in_(["c", "zz"])),
    [2],
    f"{CHILD}.can_query_string_list_with_is_one_of_against_runtime_list",
)
ids(
    "contains one, but not another",
    p.words.contains("b") & ~p.words.contains("c"),
    [1],
    f"{CHILD}.NotContainsInExpressionThrowsNotSupportedException",
)
ids(
    "two conditions on one item",
    p.children.any(lambda x: (x.number == 2) & x.tags.contains("q")),
    [2],
    f"{CHILD}.can_query_with_condition_within_any",
)
ask(
    "cells of rows",
    lambda q: q.order_by(p.grid[1][0], p.id).select(p.grid[1][0], p.children[0].children[0].number).to_list(),
    [(3, 70), (None, None), (None, None)],
    f"{CHILD}.order_by_three_deep_index {CHILD}.select_three_deep_index {CHILD}.select_member_of_jagged_indexed_child",
)
ask(
    "order by a double at",
    lambda q: q.order_by(p.doubles[1].desc().nulls_last(), p.id).select(p.id).to_list(),
    [1, 2, 3],
    f"{CHILD}.order_by_double_array_index",
)


def reordered(name: str, order: Any, answer: list[int], test: str) -> None:  # noqa: ANN401
    """An order after another one that says nothing."""
    ask(
        f"order {name}", lambda q: q.order_by(p.id * 0).order_by(order).select(p.id).to_list(), answer, f"{SORT}.{test}"
    )


reordered("up", p.name.collate("C"), [2, 1, 3], "query_by_property_name_and_string_comparer")
reordered("without case", func.lower(p.name), [1, 2, 3], "query_with_then_by_for_string_property_with_comparer")
reordered(
    "down without case",
    func.lower(p.name).desc(),
    [3, 2, 1],
    "query_with_then_by_descending_for_string_property_with_comparer",
)
reordered("by SQL", sa.text("(d.data ->> 'Number')::int desc"), [2, 1, 3], "order_by_sql_starts_an_ordering_too")


type MakeStore = Callable[[], DocumentStore]


@pytest.fixture(scope="module", params=[False, True], ids=["plain", "duplicated"])
def make_store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> MakeStore:
    options = StoreOptions(schema=f"shapes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo = marten_databases.empty()

    def make() -> DocumentStore:
        store = DocumentStore(conninfo, options)
        if request.param:
            names = ["numbers", "words", "keys", "colors", "number", "name"]
            store.documents.register(Parent, duplicated=names, gin_index=True)
            store.documents.register(Order, duplicated=["parent", "amount"])
        return store

    async def fill() -> None:
        async with make() as store, store.lightweight_session() as session:
            session.store(ANN, BOB, CID, *ORDERS)
            await session.save_changes()

    asyncio.run(fill())
    return make


@pytest.mark.parametrize(("question", "answer"), CASES)
async def test_answer(make_store: MakeStore, question: Ask, answer: object) -> None:
    async with make_store() as store, store.query_session() as session:
        assert await question(session.query(Parent)) == answer
