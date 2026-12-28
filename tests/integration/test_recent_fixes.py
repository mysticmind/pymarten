"""What was wrong in .NET until after version 10.7, so that it is not wrong here."""

from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    CascadeAction,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    EnumStorage,
    ForeignKey,
    FullTextIndex,
    GinIndex,
    Index,
    Int64,
    JsonOptions,
    NgramIndex,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
)
from tests.database import MartenDatabases
from tests.loose import fields


class Party(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Company(Party):
    pass


class Deal(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    party: UUID | None = None
    title: str | None = None
    copy_of_title: str | None = None
    at: datetime | None = None
    photo: bytes = b""
    counts: dict[str, int] = {}
    tags: list[str] = []


class Happened(BaseModel):
    note: str = ""


d = fields(Deal)
KEYS = "DocumentDbTests.foreign_key_regressions"
FIELDS = "DocumentDbTests.duplicated_field_regressions"
INDEXES = "DocumentDbTests.index_regressions"


@pytest.fixture
def options() -> StoreOptions:
    return StoreOptions(schema=f"fixes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)


async def test_a_foreign_key_to_a_subclass(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    """The table is that of the whole hierarchy."""
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Party, subclasses=[Company])
    store.documents.register(Deal, foreign_keys=[ForeignKey("party", Company)])
    async with store, store.lightweight_session() as session:
        company = Company()
        session.store(Deal(party=company.id), company)
        await session.save_changes()
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()


async def test_the_same_foreign_key_twice(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Party)
    store.documents.register(Deal, foreign_keys=[ForeignKey("party", Party), ForeignKey("party", Party)])
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()


@pytest.mark.parametrize(
    "other", [ForeignKey("party", Party, on_delete=CascadeAction.CASCADE), ForeignKey("party", Deal)]
)
async def test_different_foreign_keys_of_the_same_name(
    marten_databases: MartenDatabases, options: StoreOptions, other: ForeignKey
) -> None:
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Deal, foreign_keys=[ForeignKey("party", Party), other])
    async with store:
        with pytest.raises(ConfigurationError, match="same name"):
            await store.storage.apply_all_configured_changes_to_database()


@pytest.mark.parametrize(
    "indexes",
    [
        [Index("title", name="mine"), FullTextIndex("title", name="mine")],
        [Index("title", name="mine"), NgramIndex("title", name="mine")],
        [Index("title", name="mine"), Index("copy_of_title", name="mine")],
    ],
)
async def test_two_indexes_of_the_same_name(
    marten_databases: MartenDatabases, options: StoreOptions, indexes: list[Index]
) -> None:
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Deal, indexes=indexes)
    async with store:
        with pytest.raises(ConfigurationError, match="mine"):
            await store.storage.apply_all_configured_changes_to_database()


@pytest.mark.baseline(f"{FIELDS}.duplicating_the_id_is_refused", f"{FIELDS}.duplicating_a_byte_array_is_refused")
@pytest.mark.parametrize("field", ["id", "photo"])
def test_fields_that_cannot_have_a_column(options: StoreOptions, field: str) -> None:
    store = DocumentStore("", options)
    with pytest.raises(ConfigurationError, match=field):
        store.documents.register(Deal, duplicated=[field])


@pytest.mark.baseline(
    f"{FIELDS}.gin_member_index_over_a_duplicated_member_uses_the_json_path",
    f"{FIELDS}.store_insert_and_update_with_a_non_zero_offset",
    f"{FIELDS}.bulk_insert_with_a_non_zero_offset",
)
async def test_a_time_with_an_offset_in_a_column(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Deal, duplicated=["at", "tags"], indexes=[GinIndex("tags"), Index("at")])
    india = timezone(timedelta(hours=5, minutes=30))
    noon = datetime(2026, 7, 1, 12, tzinfo=india)
    async with store, store.lightweight_session() as session:
        deal = Deal(at=noon, tags=["a"])
        session.store(deal)
        await session.save_changes()
        await store.bulk_insert([Deal(at=noon)])
        for moment in (noon, noon.astimezone(UTC)):
            assert await session.query(Deal).where(d.at == moment).count() == 2
        rows = await session.query_rows(datetime, t"select at from {Deal}")
        assert rows == [noon, noon]
        deal.at = noon + timedelta(hours=1)
        session.update(deal)
        await session.save_changes()
        assert await session.query(Deal).where(d.at > noon).count() == 1
        await store.storage.assert_database_matches_configuration()


async def test_patches_of_what_is_not_there(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        deal = Deal(title="a")
        session.store(deal)
        await session.save_changes()
        # Without the property, as in a document that an older version of the program wrote.
        session.queue_sql(t"update {options.schema:i}.mt_doc_deal set data = data - 'CopyOfTitle'")
        session.patch(Deal, deal.id).rename("Nothing", d.title)
        session.patch(Deal, deal.id).duplicate(d.copy_of_title, d.title)
        await session.save_changes()
        found = await session.load(Deal, deal.id)
        assert found is not None
        assert found.title in ("a", None)


@pytest.mark.parametrize("identity", StreamIdentity)
async def test_streams_by_the_wrong_kind_of_id(
    marten_databases: MartenDatabases, options: StoreOptions, identity: StreamIdentity
) -> None:
    given = StoreOptions(schema=options.schema, auto_create=options.auto_create, stream_identity=identity)
    async with DocumentStore(marten_databases.new(given), given) as store, store.lightweight_session() as session:
        other = str(uuid4()) if identity is StreamIdentity.GUID else uuid4()
        for read in (session.events.fetch_stream, session.events.fetch_stream_state):
            with pytest.raises(ConfigurationError):
                await read(other)


async def test_an_event_of_another_tenant_is_not_loaded(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"fixes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.new(options), options) as store:
        async with store.lightweight_session(tenant="red") as session:
            session.events.start_stream(None, Happened())
            await session.save_changes()
            [event] = await session.events.query_all_raw_events().to_list()
            assert await session.events.load(event.id) == event
        async with store.lightweight_session(tenant="blue") as session:
            assert await session.events.load(event.id) is None


@pytest.mark.parametrize("concurrency", Concurrency)
async def test_the_version_a_session_knows(
    marten_databases: MartenDatabases, options: StoreOptions, concurrency: Concurrency
) -> None:
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Deal, concurrency=concurrency)
    async with store, store.lightweight_session() as session:
        deal = Deal()
        assert session.version_for(deal) is None
        session.store(deal)
        await session.save_changes()
        loaded = await session.load(Deal, deal.id)
        assert loaded is not None
        metadata = await session.metadata_for(deal)
        assert metadata is not None
        expected = None if concurrency is Concurrency.NONE else metadata.version
        assert session.version_for(deal) == session.version_for(loaded) == expected


async def test_sql_with_words_of_clauses_in_it(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        deal = Deal(title="with where select")
        session.store(deal)
        await session.save_changes()
        for clauses in (
            t"where d.data ->> 'Title' = 'with where select'",
            t" WHERE d.data ->> 'Title' like {'with%'} order by d.id",
            t"join (values (1)) as x(n) on x.n = 1 where d.id = {deal.id}",
            t"limit 1",
        ):
            assert await session.query_sql(Deal, clauses) == [deal]


class Shade(IntEnum):
    LIGHT = 0
    DARK = 1


class Code(RootModel[str], frozen=True):
    pass


class Inner(BaseModel):
    at: datetime | None = None
    shade: Shade = Shade.DARK


class Everything(BaseModel):
    id: int
    text: str = "a"
    nothing: str | None = None
    number: int = 1
    long: Int64 = 1 << 40
    real: float = 1.25
    exact: Decimal = Decimal("1.50")
    flag: bool = True
    shade: Shade = Shade.DARK
    key: UUID = UUID(int=5)
    at: datetime = datetime(2026, 7, 1, 12, tzinfo=timezone(timedelta(hours=-3)))
    day: date = date(2026, 7, 1)
    clock: time = time(12, 30, 1)
    span: timedelta = timedelta(days=1, seconds=1.5)
    code: Code = Code("c")
    inner: Inner = Inner(at=datetime(2026, 7, 1, 12, 0, 0, 120000, tzinfo=UTC))
    texts: list[str] = ["a", 'b"', ""]
    numbers: list[int] = [1, 2]
    keys: list[UUID] = [UUID(int=1)]
    inners: list[Inner] = [Inner()]
    by_name: dict[str, int] = {"a": 1}


@pytest.mark.baseline(
    f"{FIELDS}.enum_serialized_as_integer_duplicated_as_string",
    f"{FIELDS}.date_time_as_timestamp_with_time_zone",
    f"{FIELDS}.list_with_the_default_column_type",
)
@pytest.mark.parametrize("enums", EnumStorage)
async def test_new_columns_hold_what_would_be_stored(marten_databases: MartenDatabases, enums: EnumStorage) -> None:
    """Whether a document is saved before or after a column is added, or patched, the column is the same."""
    options = StoreOptions(
        schema=f"fixes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(enums=enums)
    )
    database = make_conninfo(marten_databases.empty(), options="-c TimeZone=Europe/Berlin")
    async with DocumentStore(database, options) as store:
        await store.bulk_insert([Everything(id=1)])
    names = [name for name in Everything.model_fields if name not in ("id", "inner")]
    store = DocumentStore(database, options)
    store.documents.register(Everything, duplicated=[*names, "inner.at", "inner.shade"])
    async with store, store.lightweight_session() as session:
        await store.storage.apply_all_configured_changes_to_database()
        session.store(Everything(id=2), Everything(id=3))
        await session.save_changes()
        await store.bulk_insert([Everything(id=4)])
        session.patch(Everything, 3).set(fields(Everything).text, "a")
        await session.save_changes()
        rows = await session.query_rows(
            dict[str, Any],
            t"select to_jsonb(e) - 'data' - 'id' - 'mt_version' - 'mt_last_modified' from {Everything} e order by id",
        )
        assert len(rows) == 4
        assert rows[0].keys() >= {"text", "inner_at", "by_name"}
        assert rows[1] == rows[0]
        assert rows[2] == rows[0]
        assert rows[3] == rows[0]
