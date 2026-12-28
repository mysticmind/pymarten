"""What a store tells about its documents: how they are stored, how their indexes are used, and how a query runs."""

import asyncio
from collections.abc import AsyncIterator, Callable
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncConnection
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentStore,
    ForeignKey,
    GinIndex,
    Index,
    IndexUsage,
    ListPartitions,
    Metadata,
    RangePartitions,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
    fields,
)
from tests.database import MartenDatabases

CORE = "CoreTests"
USAGE = f"{CORE}.document_store_usage_tests"
DIAGNOSTICS = f"{CORE}.document_store_diagnostics_tests"
INDEXES = f"{CORE}.document_store_diagnostics_index_usage_tests"
READ_ONLY = f"{CORE}.read_only_view_of_store_options_on_document_store"

type MakeStore = Callable[..., DocumentStore]


class Address(BaseModel):
    city: str = ""


class Parcel(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    state: str = ""
    weight: int = 0
    ship_to: Address = Address()


class Animal(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    owner_id: UUID | None = None


class Dog(Animal):
    pass


class HouseCat(Animal):
    pass


p = fields(Parcel)


@pytest.fixture
def make(marten_databases: MartenDatabases) -> MakeStore:
    def make(**options: object) -> DocumentStore:
        settings = {"schema": f"insight_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | options
        return DocumentStore(marten_databases.empty(), StoreOptions(**settings))  # type: ignore[arg-type]

    return make


@pytest.fixture
async def admin(marten_databases: MartenDatabases) -> AsyncIterator[AsyncConnection]:
    async with await AsyncConnection.connect(marten_databases.empty(), autocommit=True) as connection:
        yield connection


@pytest.mark.baseline(
    f"{USAGE}.usage_includes_a_descriptor_per_registered_document_mapping",
    f"{USAGE}.mapping_descriptor_carries_concurrency_and_tenancy_overrides",
    f"{DIAGNOSTICS}.document_types_lists_registered_mappings",
    f"{DIAGNOSTICS}.document_types_list_subclasses_against_the_root_table",
    f"{DIAGNOSTICS}.mapping_descriptor_carries_subclasses_for_a_hierarchy",
    f"{DIAGNOSTICS}.mapping_descriptor_carries_duplicated_fields_and_indexes",
    f"{DIAGNOSTICS}.a_computed_index_reports_the_members_it_was_declared_over",
    f"{DIAGNOSTICS}.a_multi_member_computed_index_reports_every_member_in_order",
    f"{DIAGNOSTICS}.each_mapping_reports_its_own_metadata_capture",
    f"{DIAGNOSTICS}.indexes_and_duplicated_fields_are_reported_complete",
    f"{READ_ONLY}.fetch_the_document_types",
    f"{READ_ONLY}.find_existing_mapping",
    f"{READ_ONLY}.resolve_mapping_from_sub_class",
)
async def test_how_documents_are_stored(make: MakeStore, admin: AsyncConnection) -> None:
    store = make()
    store.documents.register(
        Parcel,
        concurrency=Concurrency.OPTIMISTIC,
        soft_deleted=True,
        duplicated=["weight"],
        metadata=[Metadata.HEADERS],
        indexes=[Index("state"), Index("state", "ship_to.city", unique=True), GinIndex("ship_to")],
    )
    store.documents.register(
        Animal,
        tenancy=TenancyStyle.CONJOINED,
        subclasses=[Dog, HouseCat],
        foreign_keys=[ForeignKey("owner_id", Parcel)],
    )
    # The store need not be open.
    animal, dead, parcel = store.describe_documents()
    schema = store.options.schema
    assert (dead.model.__name__, dead.table) == ("DeadLetterEvent", "mt_doc_deadletterevent")
    assert (parcel.model, parcel.schema, parcel.table) == (Parcel, schema, "mt_doc_parcel")
    assert (parcel.id_field, parcel.id_type) == ("id", "uuid")
    assert (parcel.tenancy, parcel.concurrency, parcel.soft_deleted) == (
        TenancyStyle.SINGLE,
        Concurrency.OPTIMISTIC,
        True,
    )
    assert (parcel.metadata, parcel.duplicated) == (frozenset({Metadata.HEADERS}), {"weight": "weight"})
    assert (parcel.subclasses, parcel.partitions, parcel.foreign_keys) == ({}, None, ())
    assert {index.fields: index.unique for index in parcel.indexes} == {
        ("weight",): False,
        (Metadata.DELETED,): False,
        ("state",): False,
        ("state", "ship_to.city"): True,
        ("ship_to",): False,
    }
    assert (animal.tenancy, animal.concurrency, animal.soft_deleted) == (
        TenancyStyle.CONJOINED,
        Concurrency.NONE,
        False,
    )
    assert animal.subclasses == {Dog: "dog", HouseCat: "house_cat"}
    assert [key.field for key in animal.foreign_keys] == ["owner_id"]
    assert not animal.metadata

    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        for described in (animal, parcel):
            rows = await admin.execute(
                "select indexname from pg_indexes where schemaname = %s and tablename = %s", (schema, described.table)
            )
            found = {name for (name,) in await rows.fetchall()}
            assert found == {index.name for index in described.indexes} | {
                f"pkey_{described.table}_tenant_id_id" if described is animal else f"pkey_{described.table}_id"
            }


@pytest.mark.baseline(
    f"{DIAGNOSTICS}.mapping_descriptor_carries_structured_partitioning",
    f"{DIAGNOSTICS}.mapping_descriptor_has_no_partitioning_when_not_partitioned",
)
def test_partitions(make: MakeStore) -> None:
    store = make()
    ranges = RangePartitions("weight", {"low": (0, 10), "high": (11, 100)})
    store.documents.register(Parcel, partition_by=ranges)
    store.documents.register(Animal)
    animal, _, parcel = store.describe_documents()
    assert (parcel.partitions, animal.partitions) == (ranges, None)


async def usage(store: DocumentStore, name: str, counted: Callable[[IndexUsage], bool]) -> IndexUsage:
    """The server counts with some delay."""
    async with asyncio.timeout(30):
        while True:
            [found] = [each for each in (await store.describe_index_usage(Parcel)).indexes if name in each.name]
            if counted(found):
                return found
            await asyncio.sleep(0.25)


@pytest.mark.baseline(
    f"{INDEXES}.a_read_through_an_index_is_counted",
    f"{INDEXES}.a_type_whose_table_does_not_exist_yet_reports_no_indexes_and_says_why",
    f"{INDEXES}.the_report_says_which_postgresql_and_what_the_counters_cover",
    f"{CORE}.document_store_diagnostics_explain_tests.an_indexed_filter_reports_the_index_and_no_table_scan",
    f"{CORE}.document_store_diagnostics_explain_tests.an_id_lookup_reads_through_the_primary_key",
    f"{CORE}.document_store_diagnostics_explain_tests"
    ".an_unindexed_filter_scans_the_table_and_examines_more_than_it_returns",
)
async def test_use_of_indexes(make: MakeStore, admin: AsyncConnection) -> None:
    async with make() as store:
        store.documents.register(Parcel, indexes=[Index("state")])
        assert (await store.describe_index_usage(Parcel)).indexes == []
        parcels = [Parcel(state="MO" if number % 1000 == 0 else "TX", weight=number) for number in range(5000)]
        await store.bulk_insert(parcels)
        await admin.execute(f"analyze {store.options.schema}.mt_doc_parcel".encode())
        async with store.query_session() as session:
            by_state = session.query(Parcel).where(p.state == "MO")
            for _ in range(3):
                assert await by_state.count() == 5
            plan = await by_state.explain(analyze=True)
            assert "mt_doc_parcel_idx_state" in str(plan)
            assert "Seq Scan" not in str(plan)
            plan = await session.query(Parcel).where(p.id == parcels[0].id).explain()
            assert "pkey_mt_doc_parcel_id" in str(plan)
            plan = await session.query(Parcel).where(p.weight == 7).explain(analyze=True)
            assert "Seq Scan" in str(plan)
            assert "4999" in str(plan)
        found = await usage(store, "idx_state", lambda each: each.scans > 0 and each.writes >= 5000)
        assert not found.is_unique
        assert not found.is_primary_key
        assert found.size_bytes > 0
        assert found.last_used is not None
        key = await usage(store, "pkey", lambda each: each.is_primary_key)
        assert key.is_unique


@pytest.mark.baseline(f"{INDEXES}.an_index_of_a_partitioned_table_is_reported_once")
async def test_use_of_indexes_with_partitions(make: MakeStore) -> None:
    async with make(tenancy=TenancyStyle.CONJOINED) as store:
        colours = ListPartitions(Metadata.TENANT_ID, {"red": "red", "blue": "blue"})
        store.documents.register(Parcel, partition_by=colours, indexes=[Index("state")])
        for tenant in ("red", "blue"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(Parcel(state=tenant))
                await session.save_changes()
        names = [each.name for each in (await store.describe_index_usage(Parcel)).indexes]
        assert len(names) == len(set(names)) == 2
        assert not any("red" in name or "blue" in name for name in names)
        found = await usage(store, "idx_state", lambda each: each.writes >= 2)
        assert found.writes == 2
        assert found.size_bytes > 0


class Weighed(BaseModel):
    grams: int


class Load(BaseModel):
    id: UUID
    grams: int = 0

    @applies
    def weighed(self, event: Weighed) -> None:
        self.grams += event.grams


def test_describing_decides_nothing(make: MakeStore) -> None:
    store = make()
    store.projections.snapshot(Load, SnapshotLifecycle.INLINE)
    assert [each.projected for each in store.describe_documents() if each.model is Load] == [True]
    store.documents.register(Load, indexes=[Index("grams")])
    [load] = [each for each in store.describe_documents() if each.model is Load]
    assert ("grams",) in [index.fields for index in load.indexes]
