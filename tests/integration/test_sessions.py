"""What sessions remember, how they are opened, and which defaults apply to documents."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import IsolationLevel
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentDefaults,
    DocumentStore,
    HashPartitions,
    Index,
    Int64,
    Metadata,
    QuerySession,
    SessionOptions,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases
from tests.loose import fields

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    seen: datetime | None = Field(default=None, alias="lastSeen")


class ByInt(BaseModel):
    id: int = 0


class ByLong(BaseModel):
    id: Int64 = 0


class ByString(BaseModel):
    id: str


Opener = Callable[..., AbstractAsyncContextManager[QuerySession]]
OPENERS: dict[str, Opener] = {
    "query": DocumentStore.query_session,
    "lightweight": DocumentStore.lightweight_session,
    "identity": DocumentStore.identity_session,
    "dirty": DocumentStore.dirty_tracked_session,
}


def options(**given: object) -> StoreOptions:
    values = {"schema": f"sessions_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE, **given}
    return StoreOptions(**values)  # type: ignore[arg-type]


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        yield store


@marks("load_many_with_no_ids", "no_ids_send_no_command", "ids_still_load_their_documents")
@pytest.mark.parametrize("opener", OPENERS)
async def test_loading_many(store: DocumentStore, opener: str) -> None:
    await store.bulk_insert([user := User(name="a")])
    async with OPENERS[opener](store) as session:
        for model in (User, ByInt, ByLong, ByString):
            assert await session.load_many(model, []) == []
        assert await session.load_many(User, [user.id]) == [user]


@marks(
    "document_identity_shared_store_regressions",
    "load_non_existing_with_a_store_should_return_new_added_document",
    "load_non_existing_with_a_store_should_return_new_added_document_dirty_tracking",
)
@marks("document_storage_shared_store_regressions", "pending_with_dirty_checks_async")
@pytest.mark.parametrize("tracking", ["identity", "dirty"])
async def test_a_document_that_is_not_saved_yet(store: DocumentStore, tracking: str) -> None:
    user = User(name="new")
    opened = store.identity_session() if tracking == "identity" else store.dirty_tracked_session()
    async with opened as session:
        assert await session.load(User, user.id) is None
        session.store(user)
        assert await session.load(User, user.id) is user
        assert await session.load_many(User, [user.id]) == [user]
        user.name = "changed"
        assert session.pending_changes.updated == (user,)
        await session.save_changes()
        assert not session.pending_changes.updated
    async with store.lightweight_session() as session:
        other = User(name="other")
        session.store(other)
        assert await session.load(User, other.id) is None


@marks("document_storage_shared_store_regressions", "items_are_cancelled_when_execute_is_cancelled")
async def test_a_batch_that_is_cancelled(store: DocumentStore) -> None:
    await store.bulk_insert([user := User()])
    async with store.query_session() as session:
        slow = session.query_sql(User, t"where pg_sleep(20) is null")
        task = asyncio.ensure_future(session.batch(session.load(User, uuid4()), slow))
        await asyncio.sleep(0.5)
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    async with store.query_session() as session:
        assert await session.batch(session.load(User, user.id)) == (user,)


@marks("serializable_transactions", "synchronous_factories_still_honor_other_isolation_levels")
@pytest.mark.parametrize("level", [IsolationLevel.REPEATABLE_READ, IsolationLevel.SERIALIZABLE])
async def test_isolation(store: DocumentStore, level: IsolationLevel) -> None:
    async with store.lightweight_session(options=SessionOptions(isolation=level)) as session:
        session.store(User())
        [(found,)] = await session.query_rows((str,), t"select current_setting('transaction_isolation')")
        assert found == level.name.lower().replace("_", " ")
        await session.save_changes()


@marks("getting_and_setting_headers", "set_and_get_metadata", "get_empty_metadata")
async def test_headers(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        assert session.metadata.headers.get("a") is None
        session.metadata.headers["a"] = 1
        assert (session.metadata.headers.get("a"), session.metadata.headers.get("b")) == (1, None)


@marks(
    "delete_expected_version",
    "stale_revision_throws_and_leaves_the_document",
    "a_soft_deleted_row_is_refused_by_the_revision_check_too",
    "pending_changes_report_the_version_checked_delete",
)
async def test_deleting_a_revision(store: DocumentStore) -> None:
    store.documents.register(User, concurrency=Concurrency.REVISIONS, soft_deleted=True)
    user = User(name="one")
    async with store.lightweight_session() as session:
        for _ in range(2):
            session.store(user)
            await session.save_changes()
        session.delete_expected_version(User, user.id, 1)
        [deleted] = session.pending_changes.deleted
        assert deleted.id == user.id
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    async with store.lightweight_session() as session:
        assert await session.query(User).count() == 1
        session.delete_expected_version(User, user.id, 2)
        await session.save_changes()
        assert await session.query(User).count() == 0
        session.delete_expected_version(User, user.id, 2)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@marks(
    "document_policies",
    "attribute_can_override_a_policy",
    "fluent_interface_overrides_policies_with_single_tenancy",
)
@marks(
    "document_policies_for_metadata",
    "document_policy_for_metadata_defaults",
    "document_policy_for_metadata_all_disabled",
)
@marks("numeric_revisioning", "use_numeric_revisions_is_off_by_default", "using_fluent_interface")
@marks("configuring_mapping_deletion_style", "default_delete_style_is_remove", "example_of_using_fi_to_configure")
def test_defaults() -> None:
    plain = DocumentStore("").documents.mapping_for(User)
    assert (plain.tenancy, plain.concurrency) == (TenancyStyle.SINGLE, Concurrency.NONE)
    assert (plain.soft_deleted, plain.metadata, plain.left_out) == (False, frozenset(), frozenset())

    for tenancy, other in (
        (TenancyStyle.SINGLE, TenancyStyle.CONJOINED),
        (TenancyStyle.CONJOINED, TenancyStyle.SINGLE),
    ):
        documents = DocumentStore("", StoreOptions(tenancy=tenancy)).documents
        documents.register(ByInt, tenancy=other)
        assert documents.mapping_for(ByInt).tenancy is other
        assert documents.mapping_for(User).tenancy is tenancy

    defaults = DocumentDefaults(informational=False, soft_deleted=True, concurrency=Concurrency.REVISIONS)
    documents = DocumentStore("", StoreOptions(document_defaults=defaults)).documents
    documents.register(ByInt, soft_deleted=False, concurrency=Concurrency.NONE)
    first, second = documents.mapping_for(ByInt), documents.mapping_for(User)
    assert (first.soft_deleted, first.concurrency) == (False, Concurrency.NONE)
    assert (second.soft_deleted, second.concurrency) == (True, Concurrency.REVISIONS)
    assert Metadata.LAST_MODIFIED in first.left_out


@marks(
    "computed_tenancy_indexes",
    "create_index_that_includes_tenant_id",
    "create_multi_property_index_that_includes_tenant_id",
)
@marks(
    "computed_indexes_jsonpropertyname",
    "datetimeoffset_index_ddl_uses_json_property_name",
    "datetimeoffset_required_init_index_ddl_uses_json_property_name",
)
@marks("ignoring_indexes_on_document_table", "index_is_ignored_on_document_table", "ignore_index_through_configuration")
async def test_indexes_that_begin_with_the_tenant(marten_databases: MartenDatabases) -> None:
    chosen = options(
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=HashPartitions(Metadata.TENANT_ID, ["h0", "h1"]),
        document_defaults=DocumentDefaults(start_indexes_by_tenant=True),
    )
    conninfo = marten_databases.empty()
    async with DocumentStore(conninfo, chosen) as store:
        indexes = [Index("seen", name="seen"), Index("name", "seen", name="two")]
        store.documents.register(User, indexes=indexes, ignored_indexes=["foo"])
        await store.storage.apply_all_configured_changes_to_database()
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            await connection.execute(f"create index foo on {chosen.schema}.mt_doc_user (id)".encode())
        await store.storage.assert_database_matches_configuration()
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            query = "select indexname, split_part(indexdef, ' btree ', 2) from pg_indexes where schemaname = %s"
            found: dict[str, str] = dict(await (await connection.execute(query, (chosen.schema,))).fetchall())
        time = f"{chosen.schema}.mt_immutable_timestamptz((data ->> 'lastSeen'::text))"
        assert found["seen"] == f"(tenant_id, {time})"
        assert found["two"] == f"(tenant_id, ((data ->> 'Name'::text)), {time})"
        assert "foo" in found


async def test_an_alias_in_a_query(store: DocumentStore) -> None:
    now = datetime(2026, 1, 2, tzinfo=UTC)
    await store.bulk_insert([user := User(name="a", lastSeen=now), User(name="b")])
    async with store.query_session() as session:
        assert await session.query(User).where(fields(User).seen == now).to_list() == [user]
        with pytest.raises((ConfigurationError, AttributeError)):
            _ = fields(User).lastSeen
