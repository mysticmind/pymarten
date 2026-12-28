"""What stores say about their databases and projections, unions of events, and how some values are stored."""

import json
from dataclasses import replace
from decimal import Decimal
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    Concurrency,
    DocumentStore,
    MultiDatabaseStore,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    TenancyStyle,
    applies,
)
from pymarten.events.progress import ShardState
from pymarten.schema.tenants import check_tenant_name
from pymarten.testing import ProjectionScenario
from tests.database import MartenDatabases

OPTIONS = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)


class Opened(BaseModel):
    owner: str


class Credited(BaseModel):
    amount: Decimal


class Debited(BaseModel):
    amount: Decimal
    reason: str


class Ledger(BaseModel):
    id: UUID
    owner: str = ""
    balance: Decimal = Decimal(0)
    debits: int = 0

    @applies
    def opened(self, event: Opened) -> None:
        self.owner = event.owner

    @applies
    def entered(self, event: Credited | Debited) -> None:
        match event:
            case Credited():
                self.balance += event.amount
            case Debited():
                self.balance -= event.amount
                self.debits += 1


def options() -> StoreOptions:
    return StoreOptions(schema=f"reports_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)


@pytest.mark.baseline(
    "MultiTenancyTests.DocumentStore_IMartenStorage_implementation"
    ".event_store_all_databases_returns_one_event_database_per_database",
    "MultiTenancyTests.projection_statuses_per_database"
    ".reads_the_projection_registry_with_no_tenant_on_a_database_per_tenant_store",
)
async def test_every_database_tells_its_progress(marten_databases: MartenDatabases) -> None:
    databases = {name: (marten_databases.new(OPTIONS), [name]) for name in ("a", "b", "c")}
    async with MultiDatabaseStore(StaticDatabases(databases), OPTIONS) as store:
        store.projections.snapshot(Ledger, SnapshotLifecycle.ASYNC)
        async with store.lightweight_session(tenant="a") as session:
            session.events.start_stream(uuid4(), Opened(owner="ann"), Credited(amount=Decimal(1)))
            await session.save_changes()
        await (await store.for_tenant("a")).projection_daemon().catch_up()
        found = {}
        for each in await store.databases():
            [status] = await each.projection_statuses()
            assert (status.shard_name, status.lifecycle) == ("Ledger:All", ProjectionLifecycle.ASYNC)
            assert (status.state, status.error) == (ShardState.UNKNOWN, None)
            progress = {row.name: row.sequence for row in await each.projection_progress()}
            assert progress.get("Ledger:All", 0) == status.processed_sequence
            found[each.database] = status.processed_sequence, status.event_store_sequence
        assert found == {"a": (2, 2), "b": (0, 0), "c": (0, 0)}


@pytest.mark.baseline(
    "CoreTests.Bug_6229_database_creation_before_resource_setup"
    ".asserting_a_missing_database_names_it_and_creates_nothing"
)
async def test_a_missing_database_is_named(marten_databases: MartenDatabases) -> None:
    server, name = marten_databases.empty(), f"missing_{uuid4().hex[:8]}"
    store = DocumentStore(make_conninfo(server, dbname=name), OPTIONS)
    store.documents.register(Ledger)
    with pytest.raises(psycopg.OperationalError, match=f'"{name}" does not exist'):
        async with store:
            await store.storage.assert_database_matches_configuration()
    with psycopg.connect(server) as connection:
        assert connection.execute("select 1 from pg_database where datname = %s", (name,)).fetchone() is None


@pytest.mark.baseline(
    "DaemonTests.union_event_specifications.an_appended_union_is_recorded_as_its_active_case",
    "DaemonTests.union_event_specifications.apply_of_the_union_projects_every_case",
)
async def test_events_of_a_union(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        store.projections.snapshot(Ledger, SnapshotLifecycle.ASYNC)
        async with ProjectionScenario(store) as scenario:
            entry: Credited | Debited = Credited(amount=Decimal(10))
            own = uuid4()
            await scenario.start_stream(own, Opened(owner="ann"), entry)
            assert await scenario.load(Ledger, own) == Ledger(id=own, owner="ann", balance=Decimal(10))
            entry = Debited(amount=Decimal(3), reason="fee")
            await scenario.append(own, entry)
            async with scenario.query_session() as session:
                events = await session.events.fetch_stream(own)
            assert [event.type_name for event in events] == ["opened", "credited", "debited"]
            assert events[-1].data == entry
            assert await scenario.load(Ledger, own) == Ledger(id=own, owner="ann", balance=Decimal(7), debits=1)


@pytest.mark.baseline("DaemonTests.progression_regressions.it_keeps_answering_nothing_after_an_event_type_registers")
async def test_an_event_store_that_nobody_has_used(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        assert await store.projection_progress() == []
        store.events.register(Opened)
        assert await store.projection_progress() == []
        assert await store.projection_statuses() == []


class Numbered(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    number: int = 0


@pytest.mark.baseline(
    "CoreTests.closed_shape_optimistic_concurrency_mapped_member_tests.mapped_revision_member_round_trips_in_a_fresh_session"
)
async def test_a_revision_with_another_name(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        store.documents.register(Numbered, concurrency=Concurrency.REVISIONS, version_field="number")
        document = Numbered(name="v1")
        for name, number in (("v1", 1), ("v2", 2)):
            document.name = name
            async with store.lightweight_session() as session:
                if number > 1:
                    document.number = number
                session.store(document)
                await session.save_changes()
            assert document.number == number
        async with store.query_session() as query:
            assert await query.load(Numbered, document.id) == Numbered(id=document.id, name="v2", number=2)
            metadata = await query.metadata_for(document)
            assert metadata is not None
            assert metadata.version == 2


@pytest.mark.baseline("CoreTests.closed_shape_streaming_tests.stream_by_id_writes_json_to_target_stream")
async def test_the_json_of_a_document(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        document = Numbered(name="as it is stored")
        async with store.lightweight_session() as session:
            session.store(document)
            await session.save_changes()
        async with store.query_session() as query:
            text = await query.load_json(Numbered, document.id)
        assert text is not None
        assert json.loads(text) == {"Id": str(document.id), "Name": "as it is stored", "Number": 0}


@pytest.mark.baseline(
    "CoreTests.StoreOptionsTests.add_document_types",
    "CoreTests.read_only_view_of_store_options_on_document_store.can_find_all_event_types",
    "CoreTests.read_only_view_of_store_options_on_document_store.can_retrieve_projections",
)
async def test_what_is_registered(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        store.documents.register(Numbered)
        store.events.register(Opened)
        store.projections.snapshot(Ledger, SnapshotLifecycle.ASYNC)
        assert {usage.model for usage in store.describe_documents()} >= {Numbered, Ledger}
        usage = await store.describe_event_store()
        assert {each.name for each in usage.projections} == {"Ledger"}
        assert usage.event_types.keys() >= {"opened", "credited", "debited"}


@pytest.mark.baseline(
    "CoreTests.sql_injection_via_tenant_id_partition_suffix.tenant_id_guard_accepts_realistic_tenant_ids"
)
@pytest.mark.parametrize(
    "tenant", ["tenant-a", "6f1a3c2e-5b1d-4f0a-9c3e-8d7b6a5f4e3c", "acme_corp", "Tenant.One", DEFAULT_TENANT]
)
def test_tenants_that_can_have_partitions(tenant: str) -> None:
    check_tenant_name(tenant)


class FolioId(RootModel[UUID], frozen=True):
    pass


class RoomNumber(RootModel[str], frozen=True):
    pass


@pytest.mark.baseline(
    "EventSourcingTests.stream_identity_tags.the_usage_descriptor_says_which_tag_types_are_stream_identities",
    "TenantPartitionedEventsTests.single_db_usage_descriptor_tenant_ids"
    ".usage_descriptor_carries_managed_tenants_in_tenant_ids",
)
async def test_tags_and_tenants_that_are_registered(marten_databases: MartenDatabases) -> None:
    chosen = replace(options(), tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True)
    async with DocumentStore(marten_databases.empty(), chosen) as store:
        store.events.register(Opened)
        store.events.register_tag(FolioId, "folio", stream_identity=True, primary=True)
        store.events.register_tag(RoomNumber, "room")
        assert (await store.describe_event_store()).tenants == ()
        await store.storage.add_tenants(["red", "blue"])
        usage = await store.describe_event_store()
        assert set(usage.tenants) == {"red", "blue"}
        assert [(tag.python_type, tag.suffix, tag.stream_identity, tag.primary) for tag in usage.tag_types] == [
            (FolioId, "folio", True, True),
            (RoomNumber, "room", False, False),
        ]
