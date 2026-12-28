"""Partitions for tenants that are added while the store runs, and deleting all that a tenant has."""

import asyncio
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    ConfigurationError,
    DocumentStore,
    ForeignKey,
    HashPartitions,
    Index,
    ManagedTenantPartitions,
    Metadata,
    NaturalKey,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    TagQuery,
    TenancyStyle,
    TenantIdStyle,
    UnknownTenantError,
    applies,
    natural_key_source,
)
from tests.database import MartenDatabases

MANAGED = "MultiTenancyTests.marten_managed_tenant_id_partitioning"
SUFFIXES = "MultiTenancyTests.validate_partition_suffixes"
KEYS = "CoreTests.partitioning_and_foreign_keys"
BUCKETS = "CoreTests.managed_tenant_partition_buckets"


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    boss_id: UUID | None = None


class Issue(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    title: str = ""
    assignee_id: UUID | None = None


class Country(BaseModel):
    id: str


class Database:
    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.schema = f"managed_{uuid4().hex}"
        self.tenants = f"{self.schema}_tenants"

    def store(self, auto_create: AutoCreate = AutoCreate.CREATE_OR_UPDATE, **options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {
            "tenancy": TenancyStyle.CONJOINED,
            "partition_tenants": ManagedTenantPartitions(self.tenants),
            **options,
        }
        store = DocumentStore(self.conninfo, StoreOptions(schema=self.schema, auto_create=auto_create, **settings))
        store.documents.register(User, foreign_keys=[ForeignKey("boss_id", User)])
        store.documents.register(Issue, foreign_keys=[ForeignKey("assignee_id", User)], indexes=[Index("title")])
        store.documents.register(Country, partition_by=None)
        return store

    def execute(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(sql.SQL("set search_path to {}").format(sql.Identifier(self.schema)))
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []

    def partitions(self, table: str) -> list[str]:
        query = f"select inhrelid::regclass::text from pg_inherits where inhparent = '{table}'::regclass order by 1"  # noqa: S608
        return [name.removeprefix(f"{table}_") for (name,) in self.execute(query)]

    def registered(self) -> dict[str, str]:
        return dict(self.execute(f"select * from {self.tenants}.mt_tenant_partitions"))  # noqa: S608


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


async def fill(store: DocumentStore, *tenants: str) -> None:
    """Give each tenant two users, one of whom works for the other, and an issue."""
    for tenant in tenants:
        async with store.lightweight_session(tenant=tenant) as session:
            boss = User(name=tenant)
            user = User(name=tenant, boss_id=boss.id)
            session.store(Issue(title=tenant, assignee_id=user.id), boss, user, Country(id="IN"))
            await session.save_changes()


async def count(store: DocumentStore, tenant: str) -> list[int]:
    async with store.query_session(tenant=tenant) as session:
        return [await session.query(model).count() for model in (User, Issue, Country)]


@pytest.mark.baseline(
    f"{MANAGED}.can_build_storage_with_dynamic_tenants",
    f"{MANAGED}.can_build_then_add_additive_partitions_later",
    f"{MANAGED}.exempt_from_partitioning_through_fluent_interface_usage",
    f"{MANAGED}.exempt_from_partitioning_through_attribute_usage",
)
@pytest.mark.parametrize("auto_create", [AutoCreate.CREATE_OR_UPDATE, AutoCreate.NONE])
async def test_tenants_can_be_added_at_any_time(database: Database, auto_create: AutoCreate) -> None:
    store = database.store(auto_create)
    await store.storage.add_tenants(["a1", "a2"])
    await store.storage.apply_all_configured_changes_to_database()
    async with store:
        await fill(store, "a1", "a2")
        async with store.lightweight_session(tenant="b1") as session:
            session.store(User())
            with pytest.raises(UnknownTenantError, match="no partition for tenant 'b1'"):
                await session.save_changes()
        for mode in (BulkInsertMode.INSERTS_ONLY, BulkInsertMode.OVERWRITE_EXISTING):
            with pytest.raises(UnknownTenantError, match="'b1'"):
                await store.bulk_insert([User()], tenant="b1", mode=mode)

        await store.storage.add_tenants(["a1", "b1"])
        await fill(store, "b1")
        assert [await count(store, tenant) for tenant in ("a1", "a2", "b1")] == [[2, 1, 1]] * 3
    assert database.partitions("mt_doc_user") == database.partitions("mt_doc_issue") == ["a1", "a2", "b1"]
    assert database.partitions("mt_doc_country") == []
    assert database.registered() == {"a1": "a1", "a2": "a2", "b1": "b1"}
    await database.store().storage.assert_database_matches_configuration()


async def test_a_new_table_has_all_tenants(database: Database) -> None:
    class Invoice(BaseModel):
        id: UUID = Field(default_factory=uuid4)

    await database.store().storage.add_tenants(["a1", "a2"])
    store = database.store()
    store.documents.register(Invoice)
    async with store, store.lightweight_session(tenant="a2") as session:
        session.store(Invoice())
        await session.save_changes()
    assert database.partitions("mt_doc_invoice") == ["a1", "a2"]


async def test_a_table_that_is_there(database: Database) -> None:
    async with database.store(partition_tenants=None) as store:
        await fill(store, "a1", "tenant 2")
    managed = database.store()
    await managed.storage.add_tenants({"a1": "a1", "tenant 2": "Second"})
    assert database.partitions("mt_doc_user") == ["a1", "second"]
    async with managed:
        assert await count(managed, "tenant 2") == [2, 1, 1]


@pytest.mark.baseline(
    f"{MANAGED}.add_then_remove_tenants_at_runtime",
    f"{KEYS}.remove_managed_tenant_with_a_foreign_key_between_partitioned_documents",
    f"{KEYS}.remove_managed_tenant_with_a_self_referencing_partitioned_document",
)
async def test_tenants_can_be_removed(database: Database) -> None:
    async with database.store() as store:
        await store.storage.add_tenants(["a1", "a2", "a3"])
        await fill(store, "a1", "a2", "a3")
        await store.storage.remove_tenants(["a2", "unknown"])
        assert database.partitions("mt_doc_user") == database.partitions("mt_doc_issue") == ["a1", "a3"]
        assert list(database.registered()) == ["a1", "a3"]
        assert [await count(store, tenant) for tenant in ("a1", "a2", "a3")] == [[2, 1, 1], [0, 0, 1], [2, 1, 1]]
        await store.storage.assert_database_matches_configuration()
        # The foreign keys still work.
        async with store.lightweight_session(tenant="a1") as session:
            session.store(Issue(assignee_id=uuid4()))
            with pytest.raises(psycopg.errors.ForeignKeyViolation):
                await session.save_changes()
        await store.storage.add_tenants(["a2"])
        await fill(store, "a2")


@pytest.mark.baseline(
    f"{MANAGED}.delete_all_tenant_data_will_drop_partitions",
    f"{KEYS}.delete_all_tenant_data_with_a_foreign_key_between_managed_partitioned_documents",
    f"{KEYS}.delete_all_tenant_data_with_a_self_referencing_managed_partitioned_document",
    f"{BUCKETS}.deleting_one_tenant_of_a_shared_bucket_keeps_the_other_tenants_in_it",
    f"{BUCKETS}.re_adding_a_tenant_under_another_suffix_records_the_bucket_it_went_back_into",
)
async def test_tenants_can_share_a_partition(database: Database) -> None:
    async with database.store() as store:
        await store.storage.add_tenants({"red": "warm", "orange": "Warm", "it's": "warm", "blue": "blue"})
        await fill(store, "red", "orange", "blue", "it's")
        assert database.partitions("mt_doc_user") == ["blue", "warm"]
        await store.clean.delete_all_tenant_data("red")
        assert [await count(store, tenant) for tenant in ("red", "orange", "blue")] == [[0, 0, 0], [2, 1, 1], [2, 1, 1]]
        assert database.partitions("mt_doc_user") == ["blue", "warm"]
        assert database.registered() == {"orange": "Warm", "it's": "warm", "blue": "blue"}
        await store.storage.assert_database_matches_configuration()

        await store.storage.add_tenants(["red"])
        assert database.registered()["red"] == "warm"
        await fill(store, "red")
        for tenant in ("red", "orange", "it's"):
            await store.clean.delete_all_tenant_data(tenant)
        assert database.partitions("mt_doc_user") == database.partitions("mt_doc_issue") == ["blue"]
        assert database.registered() == {"blue": "blue"}
        assert await count(store, "blue") == [2, 1, 1]


async def test_a_partition_can_get_more_tenants(database: Database) -> None:
    async with database.store() as store:
        await store.storage.add_tenants({"red": "warm"})
        await fill(store, "red")
        before = database.execute("select 'mt_doc_user_warm'::regclass::oid")
        await store.storage.add_tenants({"orange": "warm"})
        await fill(store, "orange")
        assert [await count(store, tenant) for tenant in ("red", "orange")] == [[2, 1, 1]] * 2
        # Its rows were not copied, and the foreign keys are back.
        assert database.execute("select 'mt_doc_user_warm'::regclass::oid") == before
        await store.storage.assert_database_matches_configuration()


@pytest.mark.baseline(f"{MANAGED}.delete_all_documents_keeps_the_managed_tenants_registered")
async def test_cleaning_keeps_the_tenants(database: Database) -> None:
    async with database.store() as store:
        await store.storage.add_tenants(["a1", "a2"])
        await fill(store, "a1")
        await store.clean.delete_all_documents()
        assert await count(store, "a1") == [0, 0, 0]
        await fill(store, "a2")
        await store.clean.completely_remove_all()
        with pytest.raises(psycopg.errors.UndefinedTable):
            database.registered()


async def test_many_can_add_the_same_tenant(database: Database) -> None:
    await asyncio.gather(*(database.store().storage.add_tenants(["a1", f"b{n}"]) for n in range(4)))
    assert database.partitions("mt_doc_user") == ["a1", "b0", "b1", "b2", "b3"]


@pytest.mark.baseline(
    f"{SUFFIXES}.guid_params_overload_uses_hyphen_free_suffix",
    f"{SUFFIXES}.guid_overload_with_suffix_func_uses_func_for_suffix",
    f"{SUFFIXES}.guid_overload_with_suffix_func_valid_suffixes_should_not_throw_validation",
    f"{SUFFIXES}.guid_overload_with_suffix_func_builds_correct_mapping",
    f"{SUFFIXES}.reporter_real_world_guid_suffix_passes_both_checks",
    f"{SUFFIXES}.suffix_starting_with_digit_should_not_throw",
    f"{SUFFIXES}.valid_simple_suffixes_should_not_throw",
    f"{SUFFIXES}.valid_suffix_with_underscores_should_not_throw",
    f"{SUFFIXES}.valid_suffix_starting_with_underscore_should_not_throw",
    f"{SUFFIXES}.valid_mixed_case_and_digits_should_not_throw",
    f"{SUFFIXES}.suffix_within_identifier_length_limit_should_not_throw",
    f"{MANAGED}.can_build_storage_with_dynamic_tenants_by_variable_tenant_and_suffix_mappings",
)
async def test_names_of_partitions(database: Database) -> None:
    storage = database.store().storage
    one, two = uuid4(), uuid4()
    await storage.add_tenants([one])
    await storage.add_tenants({two: f"t_{two.hex[:8]}"})
    await storage.add_tenants(["1st", "_x", "Big1", "a" * 50])
    names = [one.hex, f"t_{two.hex[:8]}", "1st", "_x", "big1", "a" * 50]
    assert set(database.partitions("mt_doc_issue")) == set(names)
    assert database.registered()[str(one)] == one.hex


@pytest.mark.baseline(
    f"{SUFFIXES}.suffix_with_spaces_should_throw",
    f"{SUFFIXES}.suffix_with_hyphen_should_throw",
    f"{SUFFIXES}.suffix_with_semicolon_should_throw",
    f"{SUFFIXES}.suffix_with_single_quote_should_throw",
    f"{SUFFIXES}.suffix_with_dot_should_throw",
    f"{SUFFIXES}.empty_suffix_should_throw",
    f"{SUFFIXES}.multiple_invalid_suffixes_should_report_all_in_message",
    f"{SUFFIXES}.suffix_exceeding_identifier_length_limit_should_throw",
    f"{SUFFIXES}.add_tenants_params_overload_should_throw_for_illegal_suffixes",
    f"{SUFFIXES}.add_tenants_dictionary_overload_should_throw_for_illegal_suffixes",
)
async def test_names_that_are_refused(database: Database) -> None:
    storage = database.store().storage
    for wrong in ("a b", "a-b", "a;b", "a'b", "a.b", "", "é"):
        for tenants in (["good", wrong], {"good": "good", "x": wrong}):
            with pytest.raises(ConfigurationError, match="cannot be in the name") as raised:
                await storage.add_tenants(tenants)
            assert repr(wrong) in str(raised.value)
            assert "'good'" not in str(raised.value)
    with pytest.raises(ConfigurationError, match="'a b', 'c d'"):
        await storage.add_tenants(["a b", "c d"])
    with pytest.raises(ConfigurationError, match=r"too long.* 50 characters"):
        await storage.add_tenants(["a" * 51])


async def test_stores_that_are_refused(database: Database) -> None:
    unmanaged = database.store(partition_tenants=None).storage
    for call in (unmanaged.add_tenants(["a"]), unmanaged.remove_tenants(["a"])):
        with pytest.raises(ConfigurationError, match="ManagedTenantPartitions"):
            await call
    with pytest.raises(ConfigurationError, match="for StoreOptions"):
        database.store(partition_tenants=HashPartitions(Metadata.TENANT_ID, ["a"])).documents.register(
            type("Other", (User,), {}), partition_by=ManagedTenantPartitions()
        )


class Badge(RootModel[str], frozen=True):
    pass


class Hired(BaseModel):
    badge: Badge


class Worked(BaseModel):
    hours: int


class Employee(BaseModel):
    id: UUID | None = None
    badge: Annotated[Badge | None, NaturalKey()] = None
    hours: int = 0

    @natural_key_source
    @applies
    def on_hired(self, event: Hired) -> None:
        self.badge = event.badge

    @applies
    def on_worked(self, event: Worked) -> None:
        self.hours += event.hours


@pytest.mark.baseline(
    "EventSourcingTests.multi_tenancy_and_event_capture.delete_all_tenant_data_catches_event_data",
    "DocumentDbTests.tenant_id_style_on_admin_operations.delete_all_tenant_data_matches_the_corrected_tenant_id",
)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_all_that_a_tenant_has(database: Database, partitioned: bool) -> None:
    store = database.store(
        partition_tenants=ManagedTenantPartitions() if partitioned else None,
        tenant_id_style=TenantIdStyle.FORCE_LOWER_CASE,
        partition_archived_streams=partitioned,
    )
    store.events.register_tag(Badge)
    store.projections.snapshot(Employee, SnapshotLifecycle.INLINE)
    if partitioned:
        await store.storage.add_tenants(["ONE", "two"])
    async with store:
        ids = {tenant: uuid4() for tenant in ("one", "two")}
        for tenant, stream in ids.items():
            await fill(store, tenant)
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(
                    stream, NewEvent(Hired(badge=Badge("b")), tags=[Badge("b")]), Worked(hours=1)
                )
                await session.save_changes()
        await store.clean.delete_all_tenant_data("One")
        async with store.query_session(tenant="one") as session:
            assert await session.events.fetch_stream(ids["one"]) == []
            assert await session.events.query_by_tags(TagQuery(Badge("b"))) == []
        async with store.query_session(tenant="two") as session:
            assert len(await session.events.fetch_stream(ids["two"])) == 2
            assert len(await session.events.query_by_tags(TagQuery(Badge("b")))) == 1
        assert [await count(store, tenant) for tenant in ("one", "two")] == [[0, 0, 0], [2, 1, 1]]
    left = database.execute(
        "select table_name from information_schema.columns where column_name = 'tenant_id'"
        " and table_schema = current_schema()"
    )
    for (table,) in left:
        assert database.execute(f"select count(*) from {table} where tenant_id = 'one'") == [(0,)], table  # noqa: S608


async def test_a_store_without_tenants_has_none_to_delete(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), StoreOptions(schema="nothing")) as store:
        with pytest.raises(ConfigurationError, match="no tables with tenants"):
            await store.clean.delete_all_tenant_data("one")


async def test_tenants_of_a_program_that_knows_no_documents(database: Database) -> None:
    """Even when tenants share a partition, and refer to documents of each other in it."""
    application = database.store()
    await application.storage.add_tenants({"a": "small", "big": "big"})
    await application.storage.apply_all_configured_changes_to_database()
    database.execute(
        "create table rest (tenant_id varchar) partition by list (tenant_id);"
        "create table rest_all partition of rest default"
    )
    options = StoreOptions(
        schema=database.schema,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(database.tenants),
    )
    async with application:
        await fill(application, "a", "big")
        for _ in range(2):
            async with DocumentStore(database.conninfo, options) as tool:
                await tool.storage.add_tenants({"b": "small", "c'd": "other"})
        await fill(application, "b", "c'd")
        for tenant in ("a", "b", "big", "c'd"):
            assert await count(application, tenant) == [2, 1, 1]
        for table in ("mt_doc_user", "mt_doc_issue"):
            assert database.partitions(table) == ["big", "other", "small"]
        assert database.partitions("rest") == ["all"]
        await application.storage.assert_database_matches_configuration()
