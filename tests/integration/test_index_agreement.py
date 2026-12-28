"""PostgreSQL writes indexes and keys in words of its own, which must not look like a difference to the store."""

from collections.abc import Callable
from datetime import UTC, datetime
from enum import Enum
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Duplicate,
    EnumStorage,
    ForeignKey,
    FullTextIndex,
    Index,
    IndexCasing,
    JsonOptions,
    StoreOptions,
)
from tests.database import MartenDatabases
from tests.loose import fields

REGRESSIONS = "DocumentDbTests.index_regressions"
EXTERNAL = "DocumentDbTests.Bug_1338_Validate_Null_ForeignKeyDefinition_ReferenceDocumenType"


class Kind(Enum):
    SMALL = 1
    LARGE = 2


class Company(BaseModel):
    id: int
    name: str = ""
    country: int | None = None
    founded: datetime | None = None
    kind: Kind = Kind.SMALL


c = fields(Company)
type Register = Callable[[DocumentStore], None]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def store_for(conninfo: str, schema: str, register: Register, json: JsonOptions | None = None) -> DocumentStore:
    options = StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE, json=json or JsonOptions())
    store = DocumentStore(conninfo, options)
    register(store)
    return store


@pytest.mark.parametrize(
    "register",
    [
        pytest.param(
            lambda store: store.documents.register(Company, duplicated=["name"]),
            marks=pytest.mark.baseline(f"{REGRESSIONS}.index_with_no_expression_should_match_DDL"),
            id="plain",
        ),
        pytest.param(
            lambda store: store.documents.register(
                Company,
                duplicated=[Duplicate("name", indexed=False)],
                indexes=[Index("name", casing=IndexCasing.LOWER, name="company_name_lower")],
            ),
            marks=pytest.mark.baseline(
                f"{REGRESSIONS}.index_with_expression_wrapping_column_should_match_DDL_if_DDL_not_reformatted"
            ),
            id="lower",
        ),
    ],
)
async def test_indexes_of_a_column(conninfo: str, register: Register) -> None:
    schema = f"agree_{uuid4().hex}"
    for _ in range(2):
        async with store_for(conninfo, schema, register) as store:
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()


@pytest.mark.baseline("DocumentDbTests.full_text_index.migration_from_v3_to_v4_should_not_result_in_schema_difference")
async def test_a_full_text_index_of_an_old_version(conninfo: str) -> None:
    schema = f"agree_{uuid4().hex}"

    def register(store: DocumentStore) -> None:
        store.documents.register(Company, indexes=[FullTextIndex()])

    async with store_for(conninfo, schema, register) as store:
        await store.storage.apply_all_configured_changes_to_database()
    with psycopg.connect(conninfo, autocommit=True) as connection:
        [(name,)] = connection.execute(
            "select indexname from pg_indexes where schemaname = %s and indexdef like '%%to_tsvector%%'", (schema,)
        ).fetchall()
        connection.execute(t"drop index {schema:i}.{name:i}")
        connection.execute(
            t"create index {name:i} on {schema:i}.mt_doc_company using gin ((to_tsvector('english', data)))"
        )
    async with store_for(conninfo, schema, register) as store:
        await store.storage.assert_database_matches_configuration()


@pytest.mark.baseline(
    f"{EXTERNAL}.StorageFeatures_AllActiveFeatures_Should_Not_Throw_With_ExternalForeignKeyDefinitions",
    f"{EXTERNAL}.UnitOfWork_GetTypeDependencies_Should_Not_Throw_With_ExternalForeignKeyDefinitions",
)
async def test_a_key_to_a_table_of_somebody_else(conninfo: str) -> None:
    schema = f"agree_{uuid4().hex}"
    with psycopg.connect(conninfo, autocommit=True) as connection:
        connection.execute("create schema atlas; create table atlas.countries (id int primary key)")
        connection.execute("insert into atlas.countries values (1)")

    def register(store: DocumentStore) -> None:
        store.documents.register(Company, foreign_keys=[ForeignKey("country", "atlas.countries.id")])

    async with store_for(conninfo, schema, register) as store:
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        async with store.lightweight_session() as session:
            session.insert(Company(id=1, country=1))
            await session.save_changes()
            assert await session.load(Company, 1) == Company(id=1, country=1)
            session.insert(Company(id=2, country=2))
            with pytest.raises(psycopg.errors.ForeignKeyViolation):
                await session.save_changes()


@pytest.mark.baseline(
    f"{REGRESSIONS}.should_throw_a_defensive_check_telling_you_that_you_cannot_index_a_date_time_field"
)
async def test_an_index_on_a_moment(conninfo: str) -> None:
    """The test of .NET is still named after the time when this was refused."""
    async with store_for(
        conninfo,
        f"agree_{uuid4().hex}",
        lambda store: store.documents.register(Company, indexes=[Index("founded")]),
    ) as store:
        async with store.lightweight_session() as session:
            session.store(Company(id=1, founded=datetime(2020, 5, 1, tzinfo=UTC)), Company(id=2))
            await session.save_changes()
            late = session.query(Company).where(c.founded > datetime(2020, 1, 1, tzinfo=UTC))
            assert await late.select(c.id).to_list() == [1]
        await store.storage.assert_database_matches_configuration()


@pytest.mark.baseline(
    "DocumentDbTests.querying_regressions.string_enum_serialization_does_not_work_with_ginindexjsondata"
)
async def test_enums_beside_a_gin_index(conninfo: str) -> None:
    """A second store writes enums as text to a table that another one has made."""
    schema = f"agree_{uuid4().hex}"

    def register(store: DocumentStore) -> None:
        store.documents.register(Company, gin_index=True)

    async with store_for(conninfo, schema, register) as store:
        await store.storage.apply_all_configured_changes_to_database()
    json = JsonOptions(enums=EnumStorage.STRING)
    async with store_for(conninfo, schema, register, json=json) as store:
        async with store.lightweight_session() as session:
            session.store(Company(id=1, kind=Kind.LARGE), Company(id=2))
            await session.save_changes()
        async with store.query_session() as reader:
            assert await reader.query(Company).where(c.kind == Kind.LARGE).select(c.id).to_list() == [1]
