"""What a store does unless told otherwise, and what its errors say."""

from collections.abc import Callable
from datetime import timedelta
from enum import IntEnum
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, IsolationLevel
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentStore,
    EnumStorage,
    Index,
    JsonOptions,
    ManagedTenantPartitions,
    MartenError,
    MultiDatabaseStore,
    SessionOptions,
    SingleServer,
    StoreOptions,
    StreamIdentity,
    TelemetryOptions,
    TenancyStyle,
    TenantIdStyle,
    TrackLevel,
    UnknownEventTypeError,
    errors,
    fields,
)
from tests.database import MartenDatabases

CORE = "CoreTests"
DEFAULTS = f"{CORE}.RestoreV9DefaultsTests"
OPTIONS = f"{CORE}.StoreOptionsTests"
SESSIONS = f"{CORE}.SessionOptionsTests"
SCHEMAS = f"{CORE}.DocumentSchemaResolverTests"

type MakeStore = Callable[..., DocumentStore]


class Colour(IntEnum):
    RED = 1
    BLUE = 2


class Paint(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    age: int = 0
    colour: Colour = Colour.BLUE


class Numbered(BaseModel):
    id: int = 0


class Mixed(BaseModel):
    pass


class Price(BaseModel):
    amount: int
    currency: str


class Priced(BaseModel):
    id: Price


class Nameless(BaseModel):
    name: str


p = fields(Paint)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
def make(conninfo: str) -> MakeStore:
    def make(**options: object) -> DocumentStore:
        settings = {"schema": f"defaults_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | options
        return DocumentStore(conninfo, StoreOptions(**settings))  # type: ignore[arg-type]

    return make


async def column(conninfo: str, statement: str, *parameters: object) -> list[object]:
    async with await AsyncConnection.connect(conninfo) as connection:
        rows = await connection.execute(statement.encode(), parameters)
        return [value for (value,) in await rows.fetchall()]


@pytest.mark.baseline(
    f"{DEFAULTS}.archived_stream_partitioning_and_strict_identity_are_off_by_default",
    f"{DEFAULTS}.strict_identity_follows_archived_stream_partitioning",
    f"{DEFAULTS}.tenant_partitioned_events_leave_archived_partitioning_and_strict_identity_off",
    f"{DEFAULTS}.asking_for_both_tenant_and_archived_partitioning_is_still_refused",
    f"{DEFAULTS}.event_metadata_is_off_by_default",
    f"{DEFAULTS}.event_counters_and_fetch_for_writing_metrics_are_on_by_default",
    f"{OPTIONS}.default_enum_storage_should_be_integer",
    f"{OPTIONS}.default_tenant_id_style_is_case_sensitive",
    f"{OPTIONS}.single_tenancy_by_default",
    f"{CORE}.applying_metrics.applies_the_event_counters_by_default",
)
def test_options() -> None:
    options = StoreOptions()
    assert not options.partition_archived_streams
    assert not options.has_strict_stream_ids
    assert StoreOptions(partition_archived_streams=True).has_strict_stream_ids
    by_tenant = StoreOptions(partition_events_by_tenant=True, tenancy=TenancyStyle.CONJOINED)
    assert not by_tenant.partition_archived_streams
    assert not by_tenant.has_strict_stream_ids
    with pytest.raises(ConfigurationError, match="excludes `partition_archived_streams`"):
        StoreOptions(partition_events_by_tenant=True, tenancy=TenancyStyle.CONJOINED, partition_archived_streams=True)
    assert options.recorded_event_metadata == frozenset()
    assert options.telemetry.event_counters
    assert options.telemetry.fetch_for_writing_metrics
    assert options.json.enums is EnumStorage.INTEGER
    assert options.tenancy is TenancyStyle.SINGLE
    assert options.tenant_id_style is TenantIdStyle.CASE_SENSITIVE
    assert options.stream_identity is StreamIdentity.GUID


@pytest.mark.baseline(
    f"{OPTIONS}.default_duplicated_field_enum_storage_should_be_the_same_as_enum_storage",
    f"{OPTIONS}.duplicated_field_enum_storage_should_be_the_same_as_enum_storage",
    f"{OPTIONS}.duplicated_field_enum_storage_should_be_the_same_as_enum_storage_when_enum_storage_was_updated",
    f"{OPTIONS}.enum_storage_should_not_change_when_duplicated_field_enum_storage_was_changed",
    f"{OPTIONS}.duplicated_field_enum_storage_after_it_had_value_assigned_should_not_change_when_enum_storage_was_updated",
)
@pytest.mark.parametrize("columns", [None, EnumStorage.INTEGER, EnumStorage.STRING])
@pytest.mark.parametrize("documents", [None, EnumStorage.INTEGER, EnumStorage.STRING])
async def test_enums_in_columns(
    make: MakeStore, conninfo: str, documents: EnumStorage | None, columns: EnumStorage | None
) -> None:
    """They are stored like those in documents, unless told otherwise. Neither setting changes the other."""
    json = (
        JsonOptions(column_enums=columns) if documents is None else JsonOptions(enums=documents, column_enums=columns)
    )
    async with make(json=json) as store:
        store.documents.register(Paint, duplicated=["colour"])
        async with store.lightweight_session() as session:
            session.store(Paint())
            await session.save_changes()
            assert await session.query(Paint).where(p.colour == Colour.BLUE).count() == 1
        table = f"{store.options.schema}.mt_doc_paint"
        stored = {EnumStorage.INTEGER: "2", EnumStorage.STRING: "Blue"}
        inside = documents or EnumStorage.INTEGER
        assert await column(conninfo, f"select data ->> 'Colour' from {table}") == [stored[inside]]  # noqa: S608
        assert await column(conninfo, f"select colour::text from {table}") == [stored[columns or inside]]  # noqa: S608


@pytest.mark.baseline(
    f"{DEFAULTS}.document_metadata_is_off_by_default",
    f"{DEFAULTS}.computed_indexes_do_not_start_with_tenant_id_on_conjoined_documents_by_default",
    f"{DEFAULTS}.computed_indexes_do_not_start_with_tenant_id_on_single_tenanted_documents",
    f"{SCHEMAS}.ValidateRegisteredDocumentNames",
    f"{SCHEMAS}.ValidateUnregisteredDocumentNames",
    f"{SCHEMAS}.ValidateEventTableNames",
    f"{SCHEMAS}.ValidateDocumentWithCustomTableNames",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_tables(make: MakeStore, conninfo: str, tenancy: TenancyStyle) -> None:
    schema, events = (f"{name}_{uuid4().hex[:8]}" for name in ("documents", "events"))
    shared = tenancy is TenancyStyle.CONJOINED
    store = make(schema=schema, event_schema=events, tenancy=tenancy)
    indexes = [Index("age", name="by_age"), Index("name", unique=True, name="one_name")]
    if shared:
        indexes.append(Index("name", unique=True, per_tenant=True, name="one_name_each"))
    store.documents.register(Paint, tenancy=tenancy, indexes=indexes, alias="colours")
    async with store, store.lightweight_session(tenant="a" if shared else None) as session:
        session.store(Paint(), Numbered())
        session.events.start_stream(uuid4(), Mixed())
        await session.save_changes()

    tables = "select tablename::text from pg_tables where schemaname = %s"
    assert {"mt_doc_colours", "mt_doc_numbered"} <= set(await column(conninfo, tables, schema))
    assert {"mt_events", "mt_streams", "mt_event_progression"} <= set(await column(conninfo, tables, events))
    columns = "select column_name::text from information_schema.columns where table_schema = %s and table_name = %s"
    found = set(await column(conninfo, columns, schema, "mt_doc_colours"))
    assert found == {"id", "data", "mt_last_modified", "mt_dotnet_type", "mt_version"} | (
        {"tenant_id"} if shared else set()
    )
    definitions = "select indexdef from pg_indexes where schemaname = %s and indexname = %s"
    for name, tenants in {"by_age": 0, "one_name": 0, "one_name_each": 1}.items():
        for text in await column(conninfo, definitions, schema, name):
            assert str(text).count("tenant_id") == tenants


@pytest.mark.baseline(
    f"{DEFAULTS}.a_global_unique_index_on_a_conjoined_document_stays_global",
    f"{DEFAULTS}.a_per_tenant_unique_index_names_tenant_id_once",
)
async def test_indexes_that_start_with_the_tenant(make: MakeStore, conninfo: str) -> None:
    async with make() as store:
        store.documents.register(
            Paint,
            tenancy=TenancyStyle.CONJOINED,
            start_indexes_by_tenant=True,
            indexes=[
                Index("age", name="by_age"),
                Index("name", unique=True, name="one_name"),
                Index("name", unique=True, per_tenant=True, name="one_name_each"),
            ],
        )
        await store.storage.apply_all_configured_changes_to_database()
        definitions = (
            "select indexdef from pg_indexes where schemaname = %s and (indexname like 'by_%%' or indexname like %s)"
        )
        found = [str(each) for each in await column(conninfo, definitions, store.options.schema, "one_name%")]
        columns = {each.split()[each.split().index("INDEX") + 1]: each.split(" USING btree ")[1] for each in found}
        assert columns == {
            "by_age": "(tenant_id, (((data ->> 'Age'::text))::integer))",
            "one_name": "(((data ->> 'Name'::text)))",
            "one_name_each": "(tenant_id, ((data ->> 'Name'::text)))",
        }


@pytest.mark.baseline(
    f"{CORE}.Bug_2274_not_equals_canonicalization.Marten_Correctly_Throws_Index_Exception_When_Inserting_Using_Bang_Equals",
    f"{CORE}.Bug_2274_not_equals_canonicalization"
    ".Marten_Should_Not_Throw_Exception_When_Asserting_Configuration_For_Bang_Equals",
)
async def test_an_index_with_a_condition(make: MakeStore) -> None:
    """PostgreSQL writes its condition in another way than it was given, which is no difference."""
    async with make() as store:
        store.documents.register(Paint, indexes=[Index("name", unique=True, where="(data ->> 'Name') != ''")])
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        async with store.lightweight_session() as session:
            session.store(Paint(), Paint(), Paint(name="1"))
            await session.save_changes()
            session.store(Paint(name="1"))
            with pytest.raises((DocumentAlreadyExistsError, psycopg.errors.UniqueViolation)):
                await session.save_changes()


@pytest.mark.baseline(
    f"{SESSIONS}.build_connection_by_default",
    f"{SESSIONS}.build_from_connection",
    f"{SESSIONS}.can_choke_on_custom_timeout",
    f"{SESSIONS}.can_define_custom_timeout_via_pgcstring",
    f"{SESSIONS}.can_override_pgcstring_timeout_in_sessionoptions",
)
async def test_timeouts(conninfo: str) -> None:
    """That of a session counts first, then that of the store, then what the connection string says."""
    timeout = t"select current_setting('statement_timeout')"

    async def of(store: DocumentStore, options: SessionOptions | None = None) -> str | None:
        async with store.query_session(options=options) as session:
            return next(iter(await session.query_rows(str, timeout)))

    slow = make_conninfo(conninfo, options="-c statement_timeout=7000")
    async with DocumentStore(conninfo, StoreOptions()) as store:
        assert await of(store) == "0"
        assert await of(store, SessionOptions(timeout=timedelta(seconds=3))) == "3s"
        assert await of(store) == "0"
        async with await AsyncConnection.connect(slow) as connection:
            assert await of(store, SessionOptions(connection=connection)) == "7s"
        async with store.query_session(options=SessionOptions(timeout=timedelta(milliseconds=50))) as session:
            with pytest.raises(psycopg.errors.QueryCanceled):
                await session.query_rows(str, t"select pg_sleep(5)::text")
    async with DocumentStore(slow, StoreOptions()) as store:
        assert await of(store) == "7s"
        assert await of(store, SessionOptions(timeout=timedelta(seconds=3))) == "3s"
    async with DocumentStore(slow, StoreOptions(command_timeout=timedelta(seconds=4))) as store:
        assert await of(store) == "4s"


@pytest.mark.baseline(
    f"{CORE}.all_exceptions_should_derive_from_MartenException.all_exceptions_types",
    f"{CORE}.UnknownEventTypeExceptionTests.carries_the_alias_and_the_default_sequence",
)
def test_errors() -> None:
    found = [each for each in vars(errors).values() if isinstance(each, type) and issubclass(each, Exception)]
    assert len(found) > 30
    assert all(issubclass(each, MartenError) for each in found)
    assert UnknownEventTypeError("trip_started").type_name == "trip_started"


@pytest.mark.baseline(
    f"{CORE}.delete_expected_version_api_tests.delete_expected_version_throws_when_the_document_type_has_no_concurrency",
    f"{CORE}.assert_expected_version_api_tests.assert_expected_version_throws_when_the_document_type_has_no_concurrency",
)
async def test_versions_that_nobody_keeps(make: MakeStore) -> None:
    async with make() as store:
        store.documents.register(Paint, concurrency=Concurrency.NONE)
        paint = Paint()
        async with store.lightweight_session() as session:
            session.store(paint)
            await session.save_changes()
        for name in ("delete_expected_version", "assert_expected_version"):
            async with store.lightweight_session() as session:
                with pytest.raises(ConfigurationError, match="Paint"):
                    getattr(session, name)(paint, uuid4())


@pytest.mark.baseline(
    f"{CORE}.Bug_5562_identity_probe_side_effects.a_document_with_no_usable_id_still_throws",
    f"{CORE}.Bug_5562_identity_probe_side_effects.a_multi_property_value_object_is_still_refused",
)
def test_documents_without_a_usable_id(make: MakeStore) -> None:
    store = make()
    with pytest.raises(ConfigurationError, match="Nameless"):
        store.documents.register(Nameless)
    with pytest.raises(ConfigurationError, match="Price"):
        store.documents.register(Priced)


@pytest.mark.baseline(
    f"{CORE}.stream_identity_mismatch_message.guid_message_names_the_setting_and_the_overloads",
    f"{CORE}.stream_identity_mismatch_message.string_message_names_the_setting_and_the_overloads",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_ids_of_the_wrong_kind(make: MakeStore, identity: StreamIdentity) -> None:
    wrong: UUID | str = "quest-1" if identity is StreamIdentity.GUID else uuid4()
    async with make(stream_identity=identity) as store, store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match=rf"{identity.name} stream ids \(StoreOptions.stream_identity\)"):
            session.events.append(wrong, Mixed())


@pytest.mark.baseline(
    f"{CORE}.store_lifecycle_regressions.enumerating_against_a_reachable_database_provisions_nothing",
    f"{CORE}.ability_to_fetch_postgres_server_version.can_fetch_postgres_server_version",
    f"{CORE}.next_sequence_value_tests.next_sequence_value_as_long_returns_sequential_longs_with_qualified_string_name",
)
async def test_looking_changes_nothing(make: MakeStore, conninfo: str) -> None:
    async with make() as store:
        store.documents.register(Numbered)
        script = await store.storage.to_database_script()
        assert "mt_hilo" in script
        assert "mt_doc_numbered" in script
        schemas = "select nspname::text from pg_namespace where nspname = %s"
        assert await column(conninfo, schemas, store.options.schema) == []
        async with store.query_session() as session:
            (version,) = await session.query_rows(int, t"select current_setting('server_version_num')::int")
            assert version is not None
            assert version >= 150000
        (big,) = await column(conninfo, f"select 'seq_{store.options.schema}'")
        async with await AsyncConnection.connect(conninfo, autocommit=True) as connection:
            await connection.execute(f"create sequence public.{big} start 3000000000".encode())
        async with store.query_session() as session:
            assert [await session.next_sequence_value(f"public.{big}") for _ in range(2)] == [3000000000, 3000000001]


@pytest.mark.baseline(
    f"{CORE}.serialization_regressions.serializing_null_with_systemtextjson_should_return_string_null",
)
async def test_a_field_without_a_value(make: MakeStore, conninfo: str) -> None:
    class Open(BaseModel):
        id: UUID = Field(default_factory=uuid4)
        data: Paint | None = None

    async with make() as store, store.lightweight_session() as session:
        session.store(Open())
        await session.save_changes()
        table = f"{store.options.schema}.mt_doc_open"
        assert await column(conninfo, f"select (data -> 'Data')::text from {table}") == ["null"]  # noqa: S608


OBJECTS = f"{CORE}.adding_custom_schema_objects"


@pytest.mark.baseline(
    f"{OBJECTS}.enable_an_extension_with_multitenancy_no_tenants_upfront_does_not_register_extension",
    f"{OBJECTS}.enable_an_extension_with_multitenancy_with_tenants_upfront_through_config",
    f"{OBJECTS}.enable_an_extension_with_multitenancy_with_tenants_upfront_through_manual_apply",
    f"{OBJECTS}.extension_feature_is_not_active_without_any_extended_objects",
)
@pytest.mark.parametrize("extensions", [frozenset[str](), frozenset({"unaccent"})])
async def test_extensions_in_databases_of_tenants(conninfo: str, extensions: frozenset[str]) -> None:
    """Each database has its own. .NET does not create them in a database that comes later until that is asked for."""
    known, later = (f"extended_{name}_{uuid4().hex[:8]}" for name in ("known", "later"))
    installed = "select extname::text from pg_extension where extname = 'unaccent'"
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, extensions=extensions)
    store = MultiDatabaseStore(SingleServer(conninfo, tenants=[known]), options)
    store.documents.register(Paint)
    try:
        await store.apply_all_configured_changes_to_databases()
        assert await column(make_conninfo(conninfo, dbname=known), installed) == [*extensions]
        async with store:
            await (await store.for_tenant(later)).storage.apply_all_configured_changes_to_database()
            assert await column(make_conninfo(conninfo, dbname=later), installed) == [*extensions]
            if extensions:
                for tenant in (known, later):
                    async with store.query_session(tenant=tenant) as session:
                        assert list(await session.query_rows(bool, t"select unaccent('\u00c6') = 'AE'")) == [True]
        assert await column(conninfo, installed) == []
    finally:
        async with await AsyncConnection.connect(conninfo, autocommit=True) as connection:
            for name in (known, later):
                await connection.execute(f"drop database if exists {name} with (force)".encode())


@pytest.mark.baseline(
    f"{CORE}.managed_tenant_partition_buckets.deleting_one_tenant_of_a_shared_bucket_keeps_the_buckets_event_sequence",
)
async def test_deleting_a_tenant_that_shares_its_partition(make: MakeStore, conninfo: str) -> None:
    options = {"partition_events_by_tenant": True, "partition_tenants": ManagedTenantPartitions()}
    async with make(tenancy=TenancyStyle.CONJOINED, **options) as store:
        await store.storage.add_tenants({"red": "warm", "orange": "warm"})

        async def append(tenant: str) -> None:
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(uuid4(), Mixed())
                await session.save_changes()

        await append("red")
        await append("orange")
        await store.clean.delete_all_tenant_data("red")
        await append("orange")
        events = f"select tenant_id::text || seq_id from {store.options.schema}.mt_events order by seq_id"  # noqa: S608
        found = await column(conninfo, events)
        assert len(found) == len(set(found)) == 2
        assert all(str(each).startswith("orange") for each in found)


@pytest.mark.baseline(
    f"{CORE}.session_and_transaction_regressions.do_not_blow_up_3911",
    f"{CORE}.session_and_transaction_regressions.do_not_blow_up_starting_an_async_transaction",
)
async def test_telling_all_about_connections(make: MakeStore) -> None:
    async with make(telemetry=TelemetryOptions(track_connections=TrackLevel.VERBOSE)) as store:
        for options in (None, SessionOptions(isolation=IsolationLevel.SERIALIZABLE)):
            async with store.lightweight_session(options=options) as session:
                assert await session.query(Paint).count() == 0
                session.store(paint := Paint())
                await session.save_changes()
                session.delete(paint)
                await session.save_changes()


@pytest.mark.baseline(
    f"{CORE}.working_with_initial_data.runs_all_the_initial_data_sets_on_startup",
    f"{CORE}.working_with_initial_data.runs_all_the_initial_data_sets_on_startup_2",
    f"{CORE}.working_with_initial_data.runs_all_the_initial_data_sets_on_startup_on_other_store",
    f"{CORE}.working_with_initial_data.runs_all_the_initial_data_sets_on_startup_on_other_store_separate",
    f"{CORE}.working_with_initial_data.initial_data_should_populate_db_with_query_in_populate_method",
    f"{CORE}.store_lifecycle_regressions.initial_data_should_populate_db",
)
async def test_initial_data(make: MakeStore) -> None:
    async def add(store: DocumentStore) -> None:
        async with store.lightweight_session() as session:
            session.store(Paint(name=f"after {await session.query(Paint).count()}"))
            await session.save_changes()

    async with make(initial_data=(add, add, add)) as store, store.query_session() as session:
        assert await session.query(Paint).count() == 0
        await store.populate_initial_data()
        assert await session.query(Paint).order_by(p.name).select(p.name).to_list() == ["after 0", "after 1", "after 2"]
