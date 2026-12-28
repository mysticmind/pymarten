"""Transactions of the caller, tenant names that try to be SQL, and schemas that are applied again. From
``CoreTests``."""

from collections.abc import Callable
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, sql
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    ForeignKey,
    FullTextIndex,
    Index,
    ManagedTenantPartitions,
    SessionOptions,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

CORE = "CoreTests"
TRANSACTIONS = f"{CORE}.session_and_transaction_regressions"
MIGRATIONS = f"{CORE}.schema_migration_regressions"
RETRIES = f"{CORE}.Bug_6360_no_write_retry_inside_a_caller_owned_transaction"
INJECTION = f"{CORE}.sql_injection_via_tenant_id_partition_suffix"
INDEXES = f"{CORE}.index_regressions"
PARTITIONS = f"{CORE}.tenancy_and_partitioning_regressions"

type MakeStore = Callable[..., DocumentStore]


class Author(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Foo(BaseModel):
    bar_baz: str


class FooBar(BaseModel):
    baz: str


class Story(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    author_id: UUID | None = None
    trim: str = ""
    at: datetime | None = None
    foo: Foo = Foo(bar_baz="")
    foo_bar: FooBar = FooBar(baz="")


class Revised(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    version: int = 0


class Happened(BaseModel):
    pass


class EntityId(RootModel[UUID], frozen=True):
    pass


s = fields(Story)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
def make(conninfo: str) -> MakeStore:
    schema = f"basics_{uuid4().hex}"

    def make_store(**options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE}
        return DocumentStore(conninfo, StoreOptions(**settings | options))

    return make_store


@pytest.mark.baseline(
    f"{TRANSACTIONS}.pass_in_current_connection",
    f"{TRANSACTIONS}.should_use_provided_connection_string",
    f"{CORE}.SessionOptionsTests.session_with_custom_connection_reusable_after_saveChanges",
    f"{CORE}.SessionOptionsTests.build_from_open_connection",
)
async def test_a_connection_of_the_caller(make: MakeStore, conninfo: str) -> None:
    async with make() as store, await AsyncConnection.connect(conninfo) as connection:
        options = SessionOptions(connection=connection)
        async with store.lightweight_session(options=options) as session:
            for name in ("a", "b"):
                author = Author(name=name)
                session.store(author)
                await session.save_changes()
                assert await session.load(Author, author.id) == author
        assert not connection.closed
        async with store.query_session() as query:
            assert await query.query(Author).count() == 2


@pytest.mark.baseline(
    f"{RETRIES}.an_external_transaction_is_attempted_once",
    f"{RETRIES}.an_external_transaction_marten_commits_is_attempted_once",
    f"{RETRIES}.the_counting_pipeline_does_retry_a_deadlock_in_a_transaction_marten_owns",
)
@pytest.mark.parametrize("kind", ["own", "connection", "transaction"])
async def test_deadlocks(make: MakeStore, conninfo: str, kind: str) -> None:
    """What the caller did in a transaction is lost with it, so only the caller can repeat it."""
    async with make() as store, await AsyncConnection.connect(conninfo) as connection:
        schema = sql.Identifier(store.options.schema)
        await connection.execute(sql.SQL("create schema {}").format(schema))
        await connection.execute(sql.SQL("create sequence {}.attempts").format(schema))
        await connection.commit()
        if kind == "transaction":
            await connection.execute("select 1")
        options = None if kind == "own" else SessionOptions(connection=connection)
        async with store.lightweight_session(options=options) as session:
            session.store(Author(name="a"))
            attempts = f"{store.options.schema}.attempts"
            session.queue_sql(
                t"do $$ begin if nextval({attempts:l}) = 1 then raise exception using errcode = '40P01'; end if; end $$"
            )
            if kind == "own":
                await session.save_changes()
            else:
                with pytest.raises(psycopg.errors.DeadlockDetected):
                    await session.save_changes()
        await connection.rollback()
        rows = await connection.execute(sql.SQL("select last_value from {}.attempts").format(schema))
        assert await rows.fetchone() == ((2 if kind == "own" else 1),)
        async with store.query_session() as query:
            assert await query.query(Author).count() == (1 if kind == "own" else 0)


NAMES = [
    "s1'); create table injected(x int); --",
    "s1; create table injected(x int)",
    's1"; create table injected(x int); --',
    "o'neil",
    'a "b" c',
    "x" * 40,
]
REFUSED = {name for name in NAMES if "'" in name or '"' in name}


@pytest.mark.baseline(
    f"{INJECTION}.ensure_sequences_does_not_execute_injected_sql",
    f"{INJECTION}.dropping_a_poisoned_sequence_does_not_execute_injected_sql",
    f"{INJECTION}.schema_apply_of_a_planted_suffix_does_not_execute_injected_sql",
)
@pytest.mark.parametrize("name", NAMES)
async def test_suffixes_that_try_to_be_sql(make: MakeStore, conninfo: str, name: str) -> None:
    """As if something else had written them into the table of the tenants."""

    def store() -> DocumentStore:
        found = make(
            tenancy=TenancyStyle.CONJOINED,
            partition_events_by_tenant=True,
            partition_tenants=ManagedTenantPartitions(),
        )
        found.documents.register(Author)
        return found

    async def injected() -> bool:
        async with await AsyncConnection.connect(conninfo) as connection:
            query = "select exists (select from pg_tables where tablename = 'injected')"
            return bool(await (await connection.execute(query)).fetchone() != (False,))

    async with store() as first:
        await first.storage.apply_all_configured_changes_to_database()
        schema = first.options.schema
    async with await AsyncConnection.connect(conninfo) as connection:
        table = sql.Identifier(schema, "mt_tenant_partitions")
        insert = sql.SQL("insert into {} (partition_suffix, partition_value) values (%s, 'planted')").format(table)
        await connection.execute(insert, (name,))
    async with store() as second:

        async def use() -> None:
            await second.storage.apply_all_configured_changes_to_database()
            async with second.lightweight_session(tenant="planted") as session:
                session.store(Author(name="a"))
                session.events.append(uuid4(), Happened())
                await session.save_changes()
            await second.storage.remove_tenants(["planted"])

        if name in REFUSED:
            with pytest.raises(ConfigurationError, match="Find out where they come from"):
                await use()
        else:
            await use()
    assert not await injected()


@pytest.mark.baseline(
    f"{MIGRATIONS}.can_retrofit_to_multitenanted_later",
    f"{MIGRATIONS}.check_assert_db_matches_config_for_doc_with_pg_keyword_prop",
    f"{MIGRATIONS}.index_keeps_getting_recreated",
    f"{INDEXES}.can_create_index_and_not_have_to_recreate_every_time",
    f"{INDEXES}.do_not_rebuild_index",
    f"{INDEXES}.do_not_rebuild_index_for_dates",
    f"{INDEXES}.recognize_when_it_is_correct",
    f"{INDEXES}.should_not_fail_on_second_migration_with_unique_index",
    f"{CORE}.over_long_schema_names_match_what_postgres_stores.applying_an_event_store_schema_twice_is_a_no_op_the_second_time",
)
async def test_applying_a_schema_again(make: MakeStore) -> None:
    for tenancy in (TenancyStyle.SINGLE, TenancyStyle.CONJOINED):
        for step in range(2):
            store = make(tenancy=tenancy)
            store.events.register(Happened)
            store.documents.register(Author)
            store.documents.register(
                Story,
                duplicated=["trim", "at", "foo.bar_baz"],
                indexes=[
                    Index("trim", "at", unique=True, name="story_unique"),
                    Index("at"),
                    Index("foo_bar.baz"),
                    FullTextIndex(),
                ],
                foreign_keys=[ForeignKey("author_id", Author)],
            )
            async with store:
                if step == 1:
                    assert (await store.storage.create_migration()).update_sql == ""
                await store.storage.apply_all_configured_changes_to_database()
                await store.storage.assert_database_matches_configuration()


@pytest.mark.baseline(
    f"{MIGRATIONS}.existing_9x_bigint_column_for_IRevisioned_is_tolerated_not_narrowed",
    f"{MIGRATIONS}.existing_9x_bigint_column_for_IRevisioned_is_tolerated_not_narrowed_assert_check",
    f"{MIGRATIONS}.V8_integer_column_for_IRevisioned_is_not_migrated_to_bigint",
    f"{MIGRATIONS}.fresh_table_for_IRevisioned_uses_integer_column",
    f"{MIGRATIONS}.IRevisioned_round_trip_insert_update_read",
)
@pytest.mark.parametrize("kind", ["integer", "bigint"])
async def test_columns_of_revisions(make: MakeStore, conninfo: str, kind: str) -> None:
    async def column(change: bool) -> str:
        table = sql.Identifier(schema, "mt_doc_revised")
        async with await AsyncConnection.connect(conninfo) as connection:
            if change:
                await connection.execute(sql.SQL("alter table {} alter column mt_version type bigint").format(table))
            query = (
                "select data_type from information_schema.columns"
                " where table_schema = %s and table_name = 'mt_doc_revised' and column_name = 'mt_version'"
            )
            [found] = await (await connection.execute(query, (schema,))).fetchone() or [""]
            return str(found)

    for _ in range(2):
        store = make()
        schema = store.options.schema
        store.documents.register(Revised, concurrency=Concurrency.REVISIONS)
        async with store, store.lightweight_session() as session:
            await store.storage.apply_all_configured_changes_to_database()
            assert await column(change=kind == "bigint") == kind
            await store.storage.assert_database_matches_configuration()
            document = Revised()
            session.store(document)
            await session.save_changes()
            session.update_revision(document, 2)
            await session.save_changes()
            found = await session.load(Revised, document.id)
            assert found is not None
            assert found.version == 2


@pytest.mark.baseline(
    f"{PARTITIONS}.schema_is_idempotent_with_archived_partitioning_and_tag_type",
    f"{PARTITIONS}.can_create_schema_with_archived_partitioning_and_tag_type",
    f"{PARTITIONS}.can_create_schema_with_archived_partitioning_conjoined_tenancy_and_tag_type",
    f"{PARTITIONS}.event_tag_table_fk_correction_should_not_throw_with_archived_partitioning",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_archive_partitions_and_tags(make: MakeStore, tenancy: TenancyStyle) -> None:
    for _ in range(2):
        store = make(tenancy=tenancy, partition_archived_streams=True)
        store.events.register_tag(EntityId, "entity")
        async with store:
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
            assert (await store.storage.create_migration()).update_sql == ""


@pytest.mark.baseline(
    f"{PARTITIONS}.multi_tenant_query_with_include_should_work",
    f"{CORE}.serialization_regressions.where_clause_with_similar_names_should_still_be_different",
)
async def test_queries_of_a_tenant(make: MakeStore) -> None:
    async with make(tenancy=TenancyStyle.CONJOINED) as store, store.lightweight_session(tenant="one") as session:
        author = Author(name="Alex")
        first = Story(author_id=author.id, foo=Foo(bar_baz="aaa"), foo_bar=FooBar(baz="bbb"))
        second = Story(foo=Foo(bar_baz="ccc"), foo_bar=FooBar(baz="ddd"))
        session.store(author, first, second)
        session.for_tenant("two").store(Author(id=author.id, name="Other"))
        await session.save_changes()
        found = session.query(Story).where((s.foo.bar_baz == "aaa") | (s.foo_bar.baz == "ddd"))
        assert await found.count() == 2
        authors: list[Author] = []
        assert (
            await session.query(Story).where(s.id == first.id).include(Author, authors, on=s.author_id).one() == first
        )
        assert authors == [author]
