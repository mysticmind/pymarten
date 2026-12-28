"""Queries as applications write them, from ``DocumentDbTests`` and ``LinqTests``."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import date
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import (
    AutoCreate,
    DocumentStore,
    EnumStorage,
    JsonOptions,
    StoreOptions,
    TenancyStyle,
    TenantIdStyle,
)
from tests.database import MartenDatabases
from tests.loose import each, fields

type OpenStore = Callable[..., Any]


class Period(BaseModel):
    id: UUID
    name: str
    start: date
    end: date | None = None


class Range(BaseModel):
    name: str
    start: date
    end: date | None


class Inner(BaseModel):
    number: int


class Target(BaseModel):
    id: UUID
    number: int
    text: str
    inner: Inner | None = None


class Selected(BaseModel):
    id: UUID
    number: int
    text: str


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    conninfo = marten_databases.empty()
    async with AsyncExitStack[Any]() as stack:

        async def create(
            *, register: Callable[[DocumentStore], None] | None = None, **settings: object
        ) -> DocumentStore:
            given = {"schema": f"everyday_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            store = DocumentStore(conninfo, StoreOptions(**given))  # type: ignore[arg-type]
            if register is not None:
                register(store)
            return await stack.enter_async_context(store)

        yield create


async def save(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


@pytest.mark.baseline("LinqTests.select_custom_store_regressions.a_duplicated_nullable_member_keeps_its_null_too")
@pytest.mark.parametrize("duplicated", [False, True])
async def test_selecting_a_member_that_is_null(open_store: OpenStore, *, duplicated: bool) -> None:
    p = fields(Period)

    def register(store: DocumentStore) -> None:
        store.documents.register(Period, duplicated=["end"] if duplicated else [])

    store: DocumentStore = await open_store(register=register)
    await save(store, Period(id=uuid4(), name="open", start=date(2026, 1, 1)))
    async with store.query_session() as session:
        query = session.query(Period).where(p.name == "open").select_as(Range, name=p.name, start=p.start, end=p.end)
        assert await query.first() == Range(name="open", start=date(2026, 1, 1), end=None)


@pytest.mark.baseline("LinqTests.paging_regressions.try_it_out")
async def test_a_page_of_selected_members(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    documents = [
        Target(id=uuid4(), number=number, text=f"text {number}", inner=Inner(number=number) if number % 2 else None)
        for number in range(1, 101)
    ]
    await save(store, *documents)
    t = fields(Target)
    async with store.query_session() as session:
        page = await (
            session.query(Target)
            .where(t.inner.is_not(None))
            .order_by(t.number)
            .select_as(Selected, id=t.id, number=t.inner.number, text=t.text)
            .to_page(1, 5)
        )
    assert page.total == 50
    assert page.items == [Selected(id=each.id, number=each.number, text=each.text) for each in documents[:10:2]]


@pytest.mark.baseline(
    "DocumentDbTests.tenant_id_style_is_applied_at_every_boundary"
    ".for_tenant_caches_one_nested_session_per_corrected_tenant_id"
)
async def test_one_nested_session_for_each_tenant(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        tenancy=TenancyStyle.CONJOINED, tenant_id_style=TenantIdStyle.FORCE_LOWER_CASE
    )
    async with store.lightweight_session(tenant="main") as session:
        assert session.for_tenant("CASED") is session.for_tenant("cased")
        assert session.for_tenant("CASED") is not session.for_tenant("other")
    async with store.query_session(tenant="main") as query:
        assert query.for_tenant("CASED") is query.for_tenant("cased")


class Colour(IntEnum):
    RED = 1
    GREEN = 2
    BLUE = 3


class Wordy(BaseModel):
    id: int
    title: str
    words: list[str] = []
    maybe: list[str | None] = []
    colours: list[Colour] = []


w = fields(Wordy)
TEXTS = [
    Wordy(id=1, title="orange", words=["alpha", "golf1"], maybe=["alpha", None], colours=[Colour.RED]),
    Wordy(id=2, title="pear", words=["echo10", "foxtrot9"], maybe=["DELTA"], colours=[Colour.BLUE, Colour.RED]),
    Wordy(id=3, title="cherry", words=[], maybe=[None, "charlie"], colours=[]),
    Wordy(id=4, title="fig", words=["Golf", "november"], maybe=[], colours=[Colour.GREEN]),
]
WORDS = [word for text in TEXTS for word in text.words]
MAYBE = [word for text in TEXTS for word in text.maybe if word is not None]


@pytest.mark.baseline(
    "LinqTests.select_many_regressions.matches_linq_to_objects",
    "LinqTests.select_many_regressions.length_of_a_document_member",
)
async def test_texts_in_lists(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    await save(store, *TEXTS)
    word, maybe = each(w.words), each(w.maybe)
    async with store.query_session() as session:
        words = session.query(Wordy).join(word).select(word)
        for condition, expected in (
            (func.length(word) == 6, [x for x in WORDS if len(x) == 6]),
            (func.length(word) > 7, [x for x in WORDS if len(x) > 7]),
            (func.upper(word) == "ECHO10", ["echo10"]),
            (word.startswith("g"), ["golf1"]),
            (word.endswith("1"), ["golf1"]),
            (word.contains("o"), [x for x in WORDS if "o" in x]),
        ):
            assert expected
            assert sorted(await words.where(condition).to_list()) == sorted(expected)
        assert await words.where(func.length(word) < 7, word.contains("a")).to_list() == ["alpha"]
        by_length = sorted(WORDS, key=lambda x: (len(x), x.lower()))
        assert await words.order_by(func.length(word), func.lower(word)).to_list() == by_length
        falling = words.order_by(func.length(word).desc(), func.lower(word).desc())
        assert await falling.to_list() == by_length[::-1]
        assert await words.order_by(func.upper(word)).to_list() == sorted(WORDS, key=str.upper)
        lengths = session.query(Wordy).join(word).select(func.length(word)).order_by(func.length(word))
        assert await lengths.to_list() == sorted(map(len, WORDS))
        assert await lengths.where(func.length(word) > 5).limit(2).to_list() == [6, 8]
        loud = session.query(Wordy).join(word).where(func.length(word) > 5).select(func.upper(word))
        assert sorted(await loud.to_list()) == ["ECHO10", "FOXTROT9", "NOVEMBER"]
        page = session.query(Wordy).order_by(w.id).offset(1).limit(2).from_self().join(word)
        assert await page.where(func.length(word) <= 6).select(word).to_list() == ["echo10"]

        others = session.query(Wordy).join(maybe).select(maybe)
        assert await others.where(maybe.is_(None)).to_list() == [None, None]
        assert await others.where(func.lower(maybe) == "delta").to_list() == ["DELTA"]
        assert await others.where(func.lower(maybe).startswith("d")).to_list() == ["DELTA"]
        assert sorted(await others.where(func.length(maybe) == 5).to_list()) == ["DELTA", "alpha"]
        assert await others.where(maybe.icontains("ALPHA")).to_list() == ["alpha"]
        by_size = others.where(maybe.is_not(None)).order_by(func.length(maybe), func.lower(maybe))
        assert await by_size.to_list() == ["alpha", "DELTA", "charlie"]
        sizes = session.query(Wordy).join(maybe).where(maybe.is_not(None)).select(func.length(maybe))
        assert sorted(await sizes.to_list()) == sorted(map(len, MAYBE))

        assert await session.query(Wordy).where(func.length(w.title) == 6).order_by(w.id).select(w.id).to_list() == [
            1,
            3,
        ]


@pytest.mark.baseline(
    "LinqTests.enum_regressions.contains_with_literal_as_int_when_system_namespace_is_in_scope",
)
@pytest.mark.parametrize("enums", EnumStorage)
async def test_enums_in_lists(open_store: OpenStore, enums: EnumStorage) -> None:
    store: DocumentStore = await open_store(json=JsonOptions(enums=enums))
    await save(store, *TEXTS)
    async with store.query_session() as session:
        red = session.query(Wordy).where(w.colours.contains(Colour.RED)).order_by(w.id).select(w.id)
        assert await red.to_list() == [1, 2]
        either = session.query(Wordy).where(w.colours.any(lambda c: c.in_([Colour.GREEN, Colour.BLUE])))
        assert await either.order_by(w.id).select(w.id).to_list() == [2, 4]


@pytest.mark.baseline("LinqTests.query_plan_index_details.a_bitmap_scan_names_the_index_and_the_recheck_condition")
async def test_the_plan_of_a_gin_index(marten_databases: MartenDatabases) -> None:
    conninfo = make_conninfo(marten_databases.empty(), options="-c enable_seqscan=off -c enable_indexscan=off")
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)) as store:
        store.documents.register(Wordy, gin_index=True)
        await save(store, *TEXTS)
        async with store.query_session() as session:
            plan = await session.query(Wordy).where(w.words.contains("alpha")).explain()
    assert "Bitmap Heap Scan on mt_doc_wordy" in plan
    assert "Recheck Cond: (data @>" in plan
    assert "Bitmap Index Scan on mt_doc_wordy_idx_data" in plan
    assert "Index Cond: (data @>" in plan
