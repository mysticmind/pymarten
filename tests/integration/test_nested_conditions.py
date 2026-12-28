"""Conditions on what is deep inside of documents, compared with what Python finds. From ``LinqTests``."""

import re
from collections.abc import AsyncIterator, Callable
from datetime import UTC, date, datetime, timedelta
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.database import MartenDatabases
from tests.loose import each, fields


class Color(IntEnum):
    BLUE = 0
    GREEN = 1


class Sub(BaseModel):
    amount: int
    name: str = ""


class Line(BaseModel):
    number: int
    color: Color = Color.BLUE
    subs: list[Sub] = []


class Part(BaseModel):
    keys: list[UUID] = []


class Doc(BaseModel):
    id: int
    public: bool = False
    lines: list[Line] = []
    days: list[date] = []
    stamps: list[datetime] = []
    scores: list[int] = []
    tags: list[str | None] = []
    parts: dict[UUID, Part] = {}
    attributes: dict[str, str] = {}
    words: list[list[str]] = []


KEY, DAY, NOON = uuid4(), date(2026, 3, 1), datetime(2026, 3, 1, 12, tzinfo=UTC)
ATTACK = "a' or 1=1 --"
DOCS = [
    Doc(id=1, lines=[Line(number=1, subs=[Sub(amount=92), Sub(amount=95, name="Bill")])], scores=[1, 5, 99]),
    Doc(id=2, lines=[Line(number=0, color=Color.GREEN, subs=[Sub(amount=95, name="Bill")])], public=True, scores=[10]),
    Doc(id=3, lines=[Line(number=5), Line(number=0, subs=[Sub(amount=1)])], scores=[5], tags=["tag-1", "TAG-2"]),
    Doc(id=4, days=[DAY, DAY + timedelta(1)], stamps=[NOON, NOON + timedelta(40)], tags=["tag-1", None]),
    Doc(id=5, days=[DAY + timedelta(1)], stamps=[NOON - timedelta(1)], attributes={"color": "red", ATTACK: "v"}),
    Doc(id=6, parts={uuid4(): Part(keys=[KEY]), uuid4(): Part(keys=[uuid4()])}, attributes={"color": "blue"}),
    Doc(id=7, parts={uuid4(): Part(keys=[uuid4()])}, words=[["a"], ["b", "c"]], attributes={"color": "green"}),
]
d = fields(Doc)


def _case(name: str, condition: Any, matches: Callable[[Doc], bool], *tests: str) -> Any:  # noqa: ANN401
    marks = [pytest.mark.baseline(*(f"LinqTests.{test}" for test in tests))] if tests else []
    return pytest.param(condition, matches, id=name, marks=marks)


DEEP, ANY, EMPTY = (
    "querying_through_n_deep_sub_collections",
    "jsonpath_any_filters",
    "collection_filter_improvements",
)
CASES = [
    _case(
        "two levels",
        d.lines.any(lambda x: x.subs.any(lambda s: (s.amount > 90) & (s.amount != 95))),
        lambda v: any(s.amount > 90 and s.amount != 95 for x in v.lines for s in x.subs),
        f"{ANY}.doubly_nested_mixed_and_still_flattens",
    ),
    _case(
        "empty inner list",
        d.lines.any(lambda x: ~x.subs.any()),
        lambda v: any(not x.subs for x in v.lines),
        f"{EMPTY}.nested_is_empty_reduces_to_jsonpath",
    ),
    _case(
        "no empty inner list",
        ~d.lines.any(lambda x: ~x.subs.any()),
        lambda v: all(x.subs for x in v.lines),
        f"{EMPTY}.negated_nested_is_empty",
    ),
    _case(
        "with a sibling",
        d.lines.any(lambda x: (x.color == Color.BLUE) & x.subs.any(lambda s: s.name == "Bill")),
        lambda v: any(x.color is Color.BLUE and any(s.name == "Bill" for s in x.subs) for x in v.lines),
        f"{DEEP}.nested_any_with_equality_and_a_sibling_predicate",
    ),
    _case(
        "not two levels",
        ~d.lines.any(lambda x: x.subs.any(lambda s: s.name == "Bill")),
        lambda v: not any(s.name == "Bill" for x in v.lines for s in x.subs),
        f"{DEEP}.negated_nested_any_with_equality_and_no_sibling_predicate",
    ),
    _case(
        "with another field",
        d.lines.any(lambda x: x.number > x.subs.length()),
        lambda v: any(x.number > len(x.subs) for x in v.lines),
        f"{ANY}.member_to_member_uses_correlated_exists",
    ),
    _case(
        "never with another field",
        ~d.lines.any(lambda x: x.number < x.subs.length()),
        lambda v: not any(x.number < len(x.subs) for x in v.lines),
        f"{ANY}.negated_member_to_member_uses_not_exists",
    ),
    _case(
        "holds a date",
        d.days.contains(DAY),
        lambda v: DAY in v.days,
        "query_against_child_collections.query_against_date_array",
    ),
    _case(
        "times",
        d.stamps.any(lambda s: s > NOON + timedelta(30)),
        lambda v: any(s > NOON + timedelta(30) for s in v.stamps),
        "all_exists_migration.value_collection_datetime_inequality_now_works",
    ),
    _case(
        "all times",
        d.stamps.all(lambda s: s < NOON),
        lambda v: all(s < NOON for s in v.stamps),
        "all_exists_migration.all_with_datetime_comparison_uses_not_exists",
    ),
    _case(
        "numbers",
        d.scores.any(lambda s: s > 90),
        lambda v: any(s > 90 for s in v.scores),
        "all_exists_migration.duplicated_array_field_inequality_uses_exists",
    ),
    _case(
        "number or flag",
        d.public | d.scores.contains(5),
        lambda v: v.public or 5 in v.scores,
        "child_collection_regressions.get_distinct_number",
    ),
    _case(
        "other number",
        d.scores.any(lambda s: s != 5),
        lambda v: any(s != 5 for s in v.scores),
        "contains_regressions.query_on_duplicated_number_array_field_test",
    ),
    _case(
        "patterns",
        d.tags.all(lambda t: t.regexp_match(r"^(tag|TAG)-\d$")),
        lambda v: all(t is not None and re.match(r"^(tag|TAG)-\d$", t) for t in v.tags),
        "regex_is_match.all_with_regex_treats_null_as_failing",
    ),
    _case(
        "all none",
        d.tags.all(lambda t: t.is_(None)),
        lambda v: all(t is None for t in v.tags),
        "all_exists_migration.all_with_null_check_uses_not_exists",
    ),
    _case(
        "none is none",
        d.tags.all(lambda t: t.is_not(None)),
        lambda v: None not in v.tags,
        "all_exists_migration.all_with_not_null_check_uses_not_exists",
        "jsonpath_string_all_contains_filters.all_with_null_check_still_uses_legacy_path",
    ),
    _case(
        "lists in a dictionary",  # which Marten refuses
        d.parts.values().any(lambda x: x.keys.contains(KEY)),
        lambda v: any(KEY in x.keys for x in v.parts.values()),
        "dictionary_regressions.filter_with_dict_list_nested",
    ),
    _case(
        "key with a quote",
        d.attributes[ATTACK] == "v",
        lambda v: v.attributes.get(ATTACK) == "v",
        "dictionary_regressions.indexer_key_quote_is_escaped_in_generated_sql",
    ),
    _case("word", d.words[1][0] == "b", lambda v: len(v.words) > 1 and v.words[1][0] == "b"),
]


@pytest.fixture(params=[False, True], ids=["json", "columns"])
async def store(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.new(None), StoreOptions(auto_create=AutoCreate.ALL)) as store:
        names = ["lines", "days", "stamps", "scores", "tags", "parts", "attributes", "words", "public"]
        store.documents.register(Doc, duplicated=names if request.param else [])
        async with store.lightweight_session() as session:
            session.store(*DOCS)
            await session.save_changes()
        yield store


@pytest.mark.parametrize(("condition", "matches"), CASES)
async def test_conditions(store: DocumentStore, condition: Any, matches: Callable[[Doc], bool]) -> None:  # noqa: ANN401
    expected = [doc.id for doc in DOCS if matches(doc)]
    assert 0 < len(expected) < len(DOCS)
    async with store.query_session() as session:
        assert await session.query(Doc).where(condition).order_by(d.id).select(d.id).to_list() == expected


@pytest.mark.baseline(
    "LinqTests.ordering_regressions.can_order_by_string_string_dictionaries",
    "LinqTests.child_collection_regressions.select_jagged_string_array_index",
)
async def test_order_and_selection(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Doc).where(d.attributes.has_key("color")).order_by(d.attributes["color"])
        assert await query.select(d.id).to_list() == [6, 7, 5]
        assert await session.query(Doc).where(d.id >= 6).order_by(d.id).select(d.words[1][0]).to_list() == [None, "b"]


@pytest.mark.baseline("LinqTests.dictionary_regressions.selectmany_with_dict_list")
async def test_values_of_a_dictionary_in_rows_of_their_own(store: DocumentStore) -> None:
    part = each(d.parts.values())
    async with store.query_session() as session:
        found = session.query(Doc).join(part).where(part.keys.contains(KEY))
        assert await found.select(part).to_list() == [Part(keys=[KEY])]
