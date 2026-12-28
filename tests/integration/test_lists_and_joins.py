"""``LinqTests`` about what is done with the texts of a list, outer joins, groups, and unusual documents."""

from collections.abc import AsyncIterator, Callable
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.database import MartenDatabases
from tests.loose import each, fields

type Build = Callable[[Any, Any], Any]


class Page(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int
    words: list[str] = []
    maybe: list[str | None] = []


class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str


class Order(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    customer_id: UUID
    status: str = "New"
    amount: int = 0


class Paired(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    pair: tuple[str, int]


class Counted(BaseModel):
    id: int = 0


class Animal(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    owner: UUID = Field(default_factory=uuid4)


class Dog(Animal):
    parent: Animal | None = None


p, c, o = fields(Page), fields(Customer), fields(Order)
NAMES = ["alpha", "Bravo7", "charlie", "delta", "echo10", "foxtrot", "golf1", "hotel"]
PAGES = [
    Page(number=n, words=[NAMES[n], NAMES[(n * 3 + 1) % 8]], maybe=[None, NAMES[n].title()] if n % 2 else [NAMES[n]])
    for n in range(8)
]
WORDS = [word for page in PAGES for word in page.words]
MAYBE = [word for page in PAGES for word in page.maybe]
GIVEN = [word for word in MAYBE if word is not None]


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"lists_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


async def save(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


length, upper, lower = sa.func.length, sa.func.upper, sa.func.lower


@pytest.mark.baseline("LinqTests.select_many_custom_store_regressions.matches_linq_to_objects")
@pytest.mark.parametrize(
    ("maybe", "build", "expected"),
    [
        (False, lambda q, w: q.where(length(w) == 6), [w for w in WORDS if len(w) == 6]),
        (False, lambda q, w: q.where(length(w) > 6), [w for w in WORDS if len(w) > 6]),
        (False, lambda q, w: q.where(upper(w) == "ECHO10"), [w for w in WORDS if w.upper() == "ECHO10"]),
        (False, lambda q, w: q.where(w.startswith("g")), [w for w in WORDS if w.startswith("g")]),
        (False, lambda q, w: q.where(w.endswith("1")), [w for w in WORDS if w.endswith("1")]),
        (False, lambda q, w: q.where(w.contains("o")), [w for w in WORDS if "o" in w]),
        (False, lambda q, w: q.where(length(w) < 7, w.contains("a")), [w for w in WORDS if len(w) < 7 and "a" in w]),
        (False, lambda q, w: q.where(length(w) > 5).limit(3), [w for w in WORDS if len(w) > 5][:3]),
        (True, lambda q, w: q.where(lower(w) == "charlie"), [w for w in GIVEN if w.lower() == "charlie"]),
        (True, lambda q, w: q.where(lower(w).startswith("d")), [w for w in GIVEN if w.lower().startswith("d")]),
        (True, lambda q, w: q.where(length(w) == 5), [w for w in GIVEN if len(w) == 5]),
        (True, lambda q, w: q.where(w.is_(None)), [w for w in MAYBE if w is None]),
    ],
)
async def test_texts_of_a_list(store: DocumentStore, build: Build, expected: list[str | None], *, maybe: bool) -> None:
    assert expected
    await save(store, *PAGES)
    word = each(p.maybe if maybe else p.words)
    async with store.query_session() as session:
        query = build(session.query(Page).join(word).order_by(p.number), word)
        found = await query.select(word).to_list()
    # Within one document, a query does not promise an order.
    assert sorted(found, key=str) == sorted(expected, key=str)


@pytest.mark.baseline("LinqTests.select_many_custom_store_regressions.matches_linq_to_objects")
async def test_values_of_texts(store: DocumentStore) -> None:
    await save(store, *PAGES)
    word, maybe = each(p.words), each(p.maybe)
    async with store.query_session() as session:
        texts, some = session.query(Page).join(word), session.query(Page).join(maybe).where(maybe.is_not(None))
        by_length = sorted(WORDS, key=lambda w: (len(w), w.lower()))
        assert await texts.order_by(length(word), lower(word)).select(word).to_list() == by_length
        assert await texts.order_by(length(word).desc()).select(length(word)).to_list() == sorted(
            map(len, WORDS), reverse=True
        )
        assert await texts.order_by(upper(word)).select(upper(word)).to_list() == sorted(w.upper() for w in WORDS)
        assert sorted(await texts.where(length(word) > 5).select(upper(word)).to_list()) == sorted(
            w.upper() for w in WORDS if len(w) > 5
        )
        assert sorted(await some.select(length(maybe)).to_list()) == sorted(map(len, GIVEN))
        few = session.query(Page).order_by(p.number).offset(2).limit(4).from_self().join(word)
        assert sorted(await few.where(length(word) <= 6).select(word).to_list()) == sorted(
            w for page in PAGES[2:6] for w in page.words if len(w) <= 6
        )


@pytest.mark.baseline("LinqTests.group_join_operator.GroupJoin_left_join_on_id_with_query_session")
async def test_customers_without_orders(store: DocumentStore) -> None:
    alice, bob, charlie = (Customer(name=name) for name in ("Alice", "Bob", "Charlie"))
    orders = [Order(customer_id=who.id, status=how) for who, how in ((alice, "New"), (alice, "Sent"), (bob, "New"))]
    await save(store, alice, bob, charlie, *orders)
    async with store.query_session() as session:
        joined = session.query(Customer).outer_join(Order, o.customer_id == c.id).order_by(c.name, o.status)
        found = await joined.select(c.name, o.status).to_list()
    assert found == [("Alice", "New"), ("Alice", "Sent"), ("Bob", "New"), ("Charlie", None)]


async def test_a_join_with_a_column(store: DocumentStore) -> None:
    store.documents.register(Order, duplicated=["customer_id"])
    alice = Customer(name="Alice")
    await save(store, alice, Order(customer_id=alice.id, amount=7), Order(customer_id=uuid4(), amount=8))
    async with store.query_session() as session:
        query = session.query(Customer).join(Order, o.customer_id == c.id).select(c.name, o.amount)
        assert "customer_id" in (await query.to_command()).sql
        assert await query.to_list() == [("Alice", 7)]


@pytest.mark.baseline("LinqTests.grouping_regressions.closure_captured_payload_is_also_parameterized")
async def test_a_condition_on_groups_is_a_parameter(store: DocumentStore) -> None:
    owner = uuid4()
    await save(store, *(Order(customer_id=owner, status=status) for status in ("a", "b")))
    async with store.query_session() as session:
        groups = session.query(Order).group_by(o.customer_id).select(o.customer_id, sa.func.count())
        assert await groups.having(sa.func.max(o.status) == "b").to_list() == [(owner, 2)]
        for payload in ("'' OR 1=1 --", "b' or '1'='1"):
            assert await groups.having(sa.func.max(o.status) == payload).to_list() == []


@pytest.mark.baseline("LinqTests.hierarchy_regressions.do_not_throw_SOE")
async def test_a_class_that_contains_its_base(store: DocumentStore) -> None:
    store.documents.register(Animal, subclasses=[Dog])
    dog = Dog(parent=Animal())
    await save(store, dog)
    a = fields(Animal)
    async with store.query_session() as session:
        assert await session.query(Animal).where(a.owner == uuid4()).to_list() == []
        assert await session.query(Animal).where(a.owner == dog.owner).to_list() == [dog]


async def test_a_tuple(store: DocumentStore) -> None:
    document = Paired(pair=("Alice", 3))
    await save(store, document)
    async with store.query_session() as session:
        assert await session.load(Paired, document.id) == document


@pytest.mark.baseline("DocumentDbTests.hilo_regressions.only_generated_once_default_connection_string_schema")
async def test_the_table_of_numbers_is_made_once(marten_databases: MartenDatabases) -> None:
    conninfo, schema = marten_databases.empty(), f"once_{uuid4().hex}"
    found = []
    for _ in range(2):
        async with DocumentStore(
            conninfo, StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE)
        ) as store:
            await save(store, Counted())
        with psycopg.connect(conninfo) as connection:
            query = "select %s::regclass::oid"
            found.append(connection.execute(query, (f"{schema}.mt_hilo",)).fetchone())
    assert found[0] is not None
    assert found[0] == found[1]


class Holder(BaseModel):
    """A list in a document is not taken for several documents."""

    id: UUID = Field(default_factory=uuid4)
    pages: list[Page] = []


@pytest.mark.baseline(
    "DocumentDbTests.CombGuidIdGenerationTests.guid_id_generation_assigns_random_version_4_guids",
    "DocumentDbTests.document_storage_shared_store_regressions.not_too_tight_in_the_validation",
)
async def test_ids_of_the_model(store: DocumentStore) -> None:
    holders = [Holder(pages=PAGES[:2]) for _ in range(20)]
    await save(store, *holders)
    assert len({holder.id for holder in holders}) == 20
    assert {holder.id.version for holder in holders} == {4}
    async with store.query_session() as session:
        assert await session.load(Holder, holders[0].id) == holders[0]


@pytest.mark.baseline("LinqTests.select_many_regressions.the_arrays_really_are_duplicated")
async def test_lists_in_columns(store: DocumentStore) -> None:
    store.documents.register(Page, duplicated=["words", "maybe"], alias="Pages")
    await save(store, *PAGES)
    [usage] = [each for each in store.describe_documents() if each.model is Page]
    assert usage.table == "mt_doc_pages"
    word = each(p.words)
    async with store.query_session() as session:
        found = await session.query(Page).join(word).select(word).to_list()
        columns = await session.query_rows(
            str,
            t"select column_name::text from information_schema.columns where table_schema = {store.options.schema}"
            t" and table_name = 'mt_doc_pages' and data_type = 'ARRAY' order by 1",
        )
    assert sorted(found) == sorted(WORDS)
    assert columns == ["maybe", "words"]
