"""Ports ``DocumentQueryCompliance``, and parts of the LINQ suites for conditions, strings and collections."""

from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum, IntEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    DocumentStore,
    EnumStorage,
    Index,
    Int64,
    JsonOptions,
    MultipleDocumentsError,
    NoDocumentError,
    Query,
    StoreOptions,
)
from pymarten.documents.query import table_clause
from tests.compliance.widgets import Gadget, Widget, persist, persist_five
from tests.database import MartenDatabases
from tests.loose import fields

SUITE = "DocumentQueryCompliance"
w = fields(Widget)


@pytest.mark.compliance(
    f"{SUITE}.query_returns_every_committed_document",
    f"{SUITE}.query_over_an_empty_document_type_returns_an_empty_list",
    f"{SUITE}.query_does_not_see_uncommitted_writes_from_another_session",
)
async def test_a_query_returns_every_committed_document(documents: DocumentStore) -> None:
    async with documents.query_session() as session, documents.lightweight_session() as writer:
        assert await session.query(Widget).to_list() == []
        await persist_five(documents)
        writer.store(Widget(name="foxtrot"))
        names = {widget.name for widget in await session.query(Widget).to_list()}
    assert names == {"alpha", "bravo", "charlie", "delta", "echo"}


@pytest.mark.compliance(
    f"{SUITE}.where_filters",
    f"{SUITE}.where_over_a_captured_collection",
    f"{SUITE}.select_projects_to_a_scalar",
    f"{SUITE}.order_by_and_order_by_descending",
    f"{SUITE}.then_by_breaks_ties",
    f"{SUITE}.take_and_skip_page_a_result_set",
    f"{SUITE}.distinct_over_a_projected_scalar",
    f"{SUITE}.a_queryable_composes_across_statements",
    f"{SUITE}.a_queryable_can_be_narrowed_by_a_shared_helper",
)
async def test_queries(documents: DocumentStore) -> None:
    await persist_five(documents)
    async with documents.query_session() as session:
        names = session.query(Widget).select(w.name)
        weights = session.query(Widget).select(w.weight)
        expected: list[tuple[Query[Any], list[object]]] = [
            (names.where(w.color == "red").order_by(w.name), ["alpha", "bravo"]),
            (names.where(w.name.in_(["alpha", "echo"])).order_by(w.name), ["alpha", "echo"]),
            (weights.order_by(w.weight), [1, 2, 3, 4, 5]),
            (weights.order_by(w.weight.desc()), [5, 4, 3, 2, 1]),
            (names.order_by(w.color, w.weight.desc()), ["delta", "charlie", "echo", "bravo", "alpha"]),
            (names.order_by(w.color).order_by(w.weight), ["charlie", "delta", "echo", "alpha", "bravo"]),
            (weights.order_by(w.weight).limit(2), [1, 2]),
            (weights.order_by(w.weight).offset(2).limit(2), [3, 4]),
            (session.query(Widget).select(w.color).distinct().order_by(w.color), ["blue", "green", "red"]),
            (names.where(w.color == "red").where(w.weight >= 2).order_by(w.weight.desc()).limit(10), ["bravo"]),
        ]
        for query, results in expected:
            assert await query.to_list() == results, await query.to_command()


@pytest.mark.compliance(
    f"{SUITE}.first_or_default_hits_and_misses",
    f"{SUITE}.first_or_default_with_a_predicate",
    f"{SUITE}.first_or_default_respects_the_ordering",
    f"{SUITE}.count_with_and_without_a_predicate",
    f"{SUITE}.any_with_and_without_a_predicate",
)
async def test_single_results(documents: DocumentStore) -> None:
    await persist_five(documents)
    async with documents.query_session() as session:
        query = session.query(Widget)
        assert await query.where(w.name == "zulu").first() is None
        lightest, heaviest = await query.order_by(w.weight).first(), await query.order_by(w.weight.desc()).first()
        assert lightest is not None
        assert heaviest is not None
        assert (lightest.name, heaviest.name) == ("alpha", "echo")

        assert (await query.where(w.name == "delta").one()).weight == 4
        assert await query.where(w.name == "zulu").one_or_none() is None
        with pytest.raises(NoDocumentError):
            await query.where(w.name == "zulu").one()
        for only in (query.one, query.one_or_none):
            with pytest.raises(MultipleDocumentsError):
                await only()

        assert await query.count() == 5
        assert await query.where(w.color == "chartreuse").count() == 0
        assert await query.order_by(w.weight).limit(3).count() == 3
        assert await query.select(w.color).distinct().count() == 3
        assert await query.exists()
        assert not await query.where(w.color == "chartreuse").exists()
        assert not await session.query(Gadget).exists()


async def test_aggregates(documents: DocumentStore) -> None:
    await persist_five(documents)
    async with documents.query_session() as session:
        query = session.query(Widget)
        assert await query.sum(w.weight) == 15
        assert await query.where(w.color == "red").max(w.weight) == 2
        assert await query.min(w.name) == "alpha"
        assert await query.average(w.weight) == 3
        assert await query.order_by(w.weight.desc()).limit(2).sum(w.weight) == 9
        nothing = query.where(w.color == "chartreuse")
        assert (await nothing.sum(w.weight), await nothing.max(w.weight)) == (0, None)


async def test_pages(documents: DocumentStore) -> None:
    await persist_five(documents)
    async with documents.query_session() as session:
        query = session.query(Widget).select(w.name).order_by(w.name)
        page = await query.to_page(2, size=2)
        assert (page.items, page.total, page.page_count) == (["charlie", "delta"], 5, 3)
        page = await query.to_page(1, size=10)
        assert (len(page.items), page.total, page.page_count) == (5, 5, 1)


class Color(IntEnum):
    RED = 1
    DARK_BLUE = 2


class Address(BaseModel):
    city: str = ""
    number: int = 0


class Child(BaseModel):
    name: str
    age: int | None = None
    tags: list[str] = []


class Target(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str | None = None
    number: int = 0
    long: Int64 = 0
    ratio: float = 0
    total: Decimal = Decimal(0)
    active: bool = False
    other: UUID | None = None
    moment: datetime | None = None
    day: date | None = None
    at: time | None = None
    span: timedelta | None = None
    color: Color | None = None
    address: Address | None = None
    tags: list[str] = []
    numbers: list[int] | None = None
    children: list[Child] = []
    labels: dict[str, str] = {}


NOON = datetime(2026, 12, 27, 12, tzinfo=UTC)
OTHER = uuid4()
ONE = Target(
    name="Tony 100%",
    number=1,
    long=5_000_000_000,
    ratio=1.5,
    total=Decimal("10.10"),
    active=True,
    other=OTHER,
    moment=NOON,
    day=date(2026, 12, 27),
    at=time(9, 30),
    span=timedelta(days=1, hours=2),
    color=Color.DARK_BLUE,
    address=Address(city="Chennai", number=7),
    tags=["a", "it's"],
    numbers=[1, 5],
    children=[Child(name="x", age=3, tags=["p"]), Child(name="y", age=9)],
    labels={"k'1": "v%"},
)
TWO = Target(
    name="steve",
    number=2,
    ratio=2.5,
    total=Decimal("20.20"),
    moment=NOON + timedelta(days=1),
    color=Color.RED,
    address=Address(),
    tags=["b"],
    children=[Child(name="z")],
)
THREE = Target(number=3)
t = fields(Target)

type Predicate = Callable[[], sa.ColumnElement[bool] | sa.TextClause]

PREDICATES: list[tuple[Predicate, set[int]]] = [
    (lambda: t.name == "steve", {2}),
    (lambda: t.name != "steve", {1}),  # As in SQL, a missing name is not "different".
    (lambda: t.name.is_distinct_from("steve"), {1, 3}),
    (lambda: t.name == None, {3}),  # noqa: E711
    (lambda: t.name.is_not(None), {1, 2}),
    (lambda: t.name.contains("0%"), {1}),
    (lambda: t.name.contains("%"), {1}),
    (lambda: t.name.startswith("tony"), set()),
    (lambda: t.name.istartswith("tony"), {1}),
    (lambda: t.name.endswith("eve"), {2}),
    (lambda: ~t.name.contains("%"), {2}),
    (lambda: sa.func.lower(t.name) == "tony 100%", {1}),
    (lambda: sa.func.length(t.name) > 5, {1}),
    (lambda: t.name + "!" == "steve!", {2}),
    (lambda: t.number > 1, {2, 3}),
    (lambda: t.number.between(2, 3), {2, 3}),
    (lambda: t.number % 2 == 1, {1, 3}),
    (lambda: t.number * 10 + 1 == 21, {2}),
    (lambda: t.number.in_([]), set()),
    (lambda: t.number.not_in([]), {1, 2, 3}),
    (lambda: t.number.in_([1, 3, *range(1000, 4000)]), {1, 3}),
    (lambda: ~t.number.in_([1, 3]), {2}),
    (lambda: t.long == 5_000_000_000, {1}),
    (lambda: t.long.in_([5_000_000_000]), {1}),
    (lambda: t.ratio < 2, {1, 3}),
    (lambda: t.total == Decimal("10.1"), {1}),
    (lambda: t.active, {1}),
    (lambda: ~t.active, {2, 3}),
    (lambda: sa.not_(t.active), {2, 3}),
    (lambda: t.active == False, {2, 3}),  # noqa: E712
    (lambda: t.other == OTHER, {1}),
    (lambda: t.other.in_([OTHER, uuid4()]), {1}),
    (lambda: t.id.in_([TWO.id, THREE.id]), {2, 3}),
    (lambda: t.moment > NOON, {2}),
    (lambda: t.moment == NOON.astimezone(), {1}),
    (lambda: t.day <= date(2027, 1, 1), {1}),
    (lambda: t.at < time(10), {1}),
    (lambda: t.span > timedelta(hours=25), {1}),
    (lambda: t.moment + timedelta(hours=1) > NOON + timedelta(days=1), {2}),
    (lambda: t.moment - timedelta(days=1) == NOON, {2}),
    (lambda: t.moment - NOON < timedelta(hours=1), {1}),
    (lambda: t.moment + t.span > NOON + timedelta(hours=25), {1}),
    (lambda: t.color == Color.DARK_BLUE, {1}),
    (lambda: t.color.in_([Color.RED, Color.DARK_BLUE]), {1, 2}),
    (lambda: t.address == None, {3}),  # noqa: E711
    (lambda: t.address != None, {1, 2}),  # noqa: E711
    (lambda: t.address.city == "Chennai", {1}),
    (lambda: t.address.number > 0, {1}),
    (lambda: t.tags.contains("it's"), {1}),
    (lambda: ~t.tags.contains("a"), {2, 3}),
    (lambda: t.tags.any(), {1, 2}),
    (lambda: ~t.tags.any(), {3}),
    (lambda: t.tags.length() == 2, {1}),
    (lambda: t.tags[0] == "b", {2}),
    (lambda: t.tags.any(lambda tag: tag.startswith("it")), {1}),
    (lambda: t.numbers.contains(5), {1}),
    (lambda: t.numbers.sum() == 6, {1}),
    (lambda: t.numbers.length().in_([1, 2]), {1}),
    (lambda: t.numbers.length().in_([]), set()),
    (lambda: t.numbers.length().not_in([0, 1]), {1}),
    (lambda: sa.func.lower(t.name).in_(["steve", "100%"]), {2}),
    (lambda: t.moment.year.in_([2026]) & sa.func.upper(t.address.city).in_(["CHENNAI"]), {1}),
    (lambda: t.numbers.sum() == 0, {2, 3}),
    (lambda: t.numbers.min() < 2, {1}),
    (lambda: t.numbers.average() == 3, {1}),
    (lambda: t.children.sum(lambda child: child.age) > 11, {1}),
    (lambda: t.children.max(lambda child: child.age) == 9, {1}),
    (lambda: t.children.sum(lambda child: child.tags.length()) == 1, {1}),
    (lambda: t.children.sum(lambda child: child.age * 2 + t.number) == 26, {1}),
    (lambda: t.numbers.any(), {1}),
    (lambda: t.numbers.any(lambda number: number > 4), {1}),
    (lambda: t.children.any(lambda child: child.name == "x"), {1}),
    (lambda: t.children.any(lambda child: sa.and_(child.name == "y", child.age > 5)), {1}),
    (lambda: t.children.any(lambda child: sa.and_(child.name == "x", child.age > 5)), set()),
    (lambda: t.children.all(lambda child: child.age > 2), {1, 3}),
    (lambda: t.children.any(lambda child: child.tags.any(lambda tag: tag == "p")), {1}),
    (lambda: t.children.any(lambda child: child.age == t.number * 3), {1}),
    (lambda: t.children.any(lambda child: child.tags.contains("p")), {1}),
    (lambda: t.labels["k'1"] == "v%", {1}),
    (lambda: t.labels.has_key("k'1"), {1}),
    (lambda: t.labels.any(), {1}),
    (lambda: t.labels.length() == 0, {2, 3}),
    (lambda: t.labels.values().contains("v%"), {1}),
    (lambda: t.labels.values().any(lambda label: label.startswith("v")), {1}),
    (lambda: t.labels.keys().contains("k'1"), {1}),
    (lambda: t.labels.keys().contains("k"), set()),
    (lambda: t.labels.keys().any(lambda key: key.endswith("1")), {1}),
    (lambda: t.labels.keys().is_subset_of(["k'1", "x"]), {1, 2, 3}),
    (lambda: sa.and_(t.number > 1, sa.or_(t.name == "steve", ~(t.number == 2))), {2, 3}),
    (lambda: ~sa.and_(t.number == 1, t.active), {2, 3}),
    (lambda: sa.text("d.data is not null and d.id::text <> ''"), {1, 2, 3}),
]


JSON_OPTIONS = [
    JsonOptions(),
    JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING),
    JsonOptions(casing=Casing.SNAKE),
]


@pytest.mark.parametrize("json", JSON_OPTIONS, ids=lambda json: json.casing.name.lower())
@pytest.mark.parametrize("duplicated", [False, True], ids=["json", "columns"])
@pytest.mark.baseline(
    "LinqTests.collection_aggregate_predicates.sum_with_selector",
    "LinqTests.collection_aggregate_predicates.sum_over_empty_collection_is_zero",
    "LinqTests.collection_aggregate_predicates.min_with_selector",
    "LinqTests.collection_aggregate_predicates.max_with_selector",
    "LinqTests.collection_aggregate_predicates.average_with_selector",
    "LinqTests.collection_aggregate_predicates.sum_over_scalar_value_collection",
    "LinqTests.collection_aggregate_predicates.max_over_scalar_value_collection",
    "LinqTests.collection_aggregate_predicates.aggregate_selector_through_nested_member",
)
async def test_conditions(marten_databases: MartenDatabases, json: JsonOptions, *, duplicated: bool) -> None:
    options = StoreOptions(schema=f"query_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, json=json)
    async with DocumentStore(marten_databases.empty(), options) as store:
        if duplicated:
            columns = ("name", "number", "long", "ratio", "total", "active", "other", "moment", "day", "at", "span")
            store.documents.register(Target, duplicated=[*columns, "color", "address.city", "address.number"])
        await persist(store, ONE, TWO, THREE)
        async with store.query_session() as session:
            assert await session.query(Target).order_by(t.number).to_list() == [ONE, TWO, THREE]
            for i, (predicate, numbers) in enumerate(PREDICATES):
                query = session.query(Target).select(t.number).where(predicate())
                assert set(await query.to_list()) == numbers, f"{i}: {await query.to_command()}"


async def test_selected_values_have_their_python_types(documents: DocumentStore) -> None:
    await persist(documents, ONE, THREE)
    selection = (
        t.id, t.name, t.long, t.total, t.active, t.moment, t.day, t.at, t.span,
        t.color, t.address, t.address.city, t.tags, t.children, t.labels, t.children[1],
    )  # fmt: skip
    async with documents.query_session() as session:
        one, three = await session.query(Target).order_by(t.number).select(*selection).to_list()
        assert await session.query(Target).max(t.color) is Color.DARK_BLUE
    assert one == (
        ONE.id, ONE.name, ONE.long, ONE.total, ONE.active, ONE.moment, ONE.day, ONE.at, ONE.span,
        ONE.color, ONE.address, "Chennai", ONE.tags, ONE.children, ONE.labels, ONE.children[1],
    )  # fmt: skip
    assert isinstance(one[9], Enum)
    assert three[9:13] == (None, None, None, [])


async def test_raw_sql(documents: DocumentStore) -> None:
    await persist_five(documents)
    color = "red' or true --"
    async with documents.query_session() as session:
        assert await session.query_sql(Widget, t"where d.data ->> 'Color' = {color}") == []
        color = "red"
        order = t"order by d.data ->> 'Name' desc"
        widgets = await session.query_sql(Widget, t"where d.data ->> 'Color' = {color} {order:q}")
        assert [widget.name for widget in widgets] == ["bravo", "alpha"]
        assert len(await session.query_sql(Widget)) == 5


async def test_mistakes_are_explained(documents: DocumentStore) -> None:
    async with documents.query_session() as session:
        with pytest.raises(AttributeError, match="Widget has no field 'colour'"):
            _ = w.colour
        with pytest.raises(ConfigurationError, match="a query for Gadget cannot use a field of Widget"):
            await session.query(Gadget).where(w.weight > 1).to_list()
        with pytest.raises(ConfigurationError, match="before limit"):
            session.query(Widget).limit(1).where(w.weight > 1)
        with pytest.raises(ConfigurationError, match="does not use soft deletes"):
            session.query(Widget).include_deleted()
        with pytest.raises(TypeError, match="only be compared to None"):
            _ = w == 5
        with pytest.raises(TypeError, match=r"use join\(\)"):
            w.name.in_(session.query(Gadget))


async def test_conditions_can_use_indexes(documents: DocumentStore, marten_databases: MartenDatabases) -> None:
    names = ("name", "number", "moment", "color", "address.city")
    documents.documents.register(Target, gin_index=True, indexes=[Index(name) for name in names])
    await persist(documents, ONE, TWO, THREE)
    conditions = {
        "name": t.name == "steve",
        "number": t.number.in_([1, 2]),
        "moment": t.moment > NOON,
        "color": t.color == Color.RED,
        "address_city": t.address.city == "Chennai",
        "data": t.tags.contains("a"),
    }
    async with (
        documents.query_session() as session,
        await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection,
    ):
        await connection.execute("set enable_seqscan = off")
        for index, condition in conditions.items():
            query, values = session._reader.compile(
                sa.select(sa.literal(1))
                .select_from(table_clause(documents.documents.mapping_for(Target), documents.options.schema))
                .where(condition),
                documents.documents.mapping_for(Target),
            )
            plan = await (await connection.execute(psycopg.sql.SQL("explain {}").format(query), values)).fetchall()
            assert f"mt_doc_target_idx_{index}" in str(plan), plan
