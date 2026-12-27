"""Copying an event store whose tenants share a sequence into one with partitions for them."""

from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    ConjoinedToPartitionedMigration,
    DocumentStore,
    EventMigrationError,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagQuery,
    TagStorage,
    TenancyStyle,
    TenantToMigrate,
    applies,
)
from tests.database import MartenDatabases

SUITE = "TenantPartitionedEventsTests.conjoined_to_partitioned_migration"
STATE = "TenantPartitionedEventsTests.Bug_6240_migration_carries_stream_and_skip_state"
TAGS = "TenantPartitionedEventsTests.Bug_6234_migration_carries_explicit_tags"


class Driven(BaseModel):
    miles: int


class Region(RootModel[str], frozen=True):
    pass


class Trip(BaseModel):
    id: UUID
    miles: int = 0

    @applies
    def driven(self, event: Driven) -> None:
        self.miles += event.miles


class Stores:
    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.name = uuid4().hex

    def open(self, *, partitioned: bool, **options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {
            "schema": f"{'new' if partitioned else 'old'}_{self.name}",
            "tenancy": TenancyStyle.CONJOINED,
            "auto_create": AutoCreate.CREATE_OR_UPDATE,
            "partition_events_by_tenant": partitioned,
            **options,
        }
        store = DocumentStore(self.conninfo, StoreOptions(**settings))
        store.events.register_tag(Region, "region")
        if store.options.stream_identity is StreamIdentity.GUID:
            store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC)
        return store

    def rows(self, store: DocumentStore, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(sql.SQL("set search_path to {}").format(sql.Identifier(store.options.schema)))
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []


@pytest.fixture
def stores(marten_databases: MartenDatabases) -> Stores:
    return Stores(marten_databases.empty())


@pytest.fixture
async def old(stores: Stores) -> AsyncIterator[DocumentStore]:
    async with stores.open(partitioned=False) as store:
        yield store


@pytest.fixture
async def new(stores: Stores) -> AsyncIterator[DocumentStore]:
    async with stores.open(partitioned=True) as store:
        yield store


async def drive(store: DocumentStore, tenant: str, *miles: int, stream: UUID | None = None) -> UUID:
    stream = stream or uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *(NewEvent(Driven(miles=each), tags=[Region("north")]) for each in miles))
        await session.save_changes()
    return stream


async def everything(store: DocumentStore, tenant: str) -> tuple[list[Any], list[Any]]:
    async with store.query_session(tenant=tenant) as session:
        return (
            sorted(await session.events.query_stream_states().to_list(), key=lambda each: str(each.id)),
            await session.events.query_all_raw_events().include_archived().include_tags().to_list(),
        )


@pytest.mark.baseline(
    f"{SUITE}.migrates_a_conjoined_store_into_per_tenant_partitions_end_to_end",
    f"{STATE}.a_skipped_event_stays_skipped",
    f"{STATE}.a_streams_created_and_last_modified_times_survive",
    f"{STATE}.a_compacted_stream_keeps_its_compacted_version",
    f"{TAGS}.tags_from_with_tag_survive_the_migration",
)
@pytest.mark.parametrize("batch_size", [2, 1000])
@pytest.mark.parametrize("tag_storage", TagStorage)
async def test_everything_is_copied(stores: Stores, batch_size: int, tag_storage: TagStorage) -> None:
    async with (
        stores.open(partitioned=False, tag_storage=tag_storage, event_metadata=True) as old,
        stores.open(partitioned=True, tag_storage=tag_storage, event_metadata=True) as new,
    ):
        first = await drive(old, "acme", 1, 100)
        other = await drive(old, "beta", 5)
        await drive(old, "acme", 3, stream=first)
        archived, compacted = await drive(old, "acme", 7, 8), await drive(old, "acme", 10, 20, 30)
        async with old.lightweight_session(tenant="acme") as session:
            session.metadata.correlation_id = "abc"
            session.events.append(first, Driven(miles=4))
            session.events.archive_stream(archived)
            assert await session.events.compact_stream(Trip, compacted)
            await session.save_changes()
        await old.mark_events_as_skipped([2], tenant="acme")

        migration = ConjoinedToPartitionedMigration(old, new, batch_size=batch_size)
        assert await migration.build_plan() == [
            TenantToMigrate(
                tenant_id=name, event_count=count, stream_count=streams, last_sequence=last, is_completed=done
            )
            for name, count, streams, last, done in (("acme", 7, 3, 10, False), ("beta", 1, 1, 3, False))
        ]
        result = await migration.execute()
        assert (result.migrated, result.skipped, result.event_count) == (["acme", "beta"], [], 8)
        for tenant in ("acme", "beta"):
            assert await everything(new, tenant) == await everything(old, tenant)
        states, events = await everything(new, "acme")
        assert [event.sequence for event in events if event.is_skipped] == [2]
        assert {each.compacted_version for each in states} == {0, 3}
        assert next(event for event in events if event.data == Driven(miles=4)).correlation_id == "abc"

        # New events go on after those of the same tenant.
        await drive(new, "acme", 5, stream=first)
        await drive(new, "beta", 6, stream=other)
        assert [(await everything(new, tenant))[1][-1].sequence for tenant in ("acme", "beta")] == [11, 4]
        await new.projection_daemon().catch_up()
        async with new.query_session(tenant="acme") as session:
            assert [(await session.load(Trip, stream)) for stream in (first, compacted, archived)] == [
                Trip(id=first, miles=13),
                Trip(id=compacted, miles=60),
                None,
            ]
            assert len(await session.events.query_by_tags(TagQuery(Region("north")))) == 4
        marks = "select name, last_seq_id from mt_event_progression where name like 'High%' order by 1"
        assert stores.rows(new, marks) == [("HighWaterMark", 10), ("HighWaterMark:acme", 11), ("HighWaterMark:beta", 4)]
        assert (await migration.execute()).skipped == ["acme", "beta"]


@pytest.mark.baseline(f"{SUITE}.tenant_subset_migrates_only_the_requested_tenants")
async def test_some_tenants_go_first(old: DocumentStore, new: DocumentStore) -> None:
    for tenant in ("acme", "beta", "tenant-3"):
        await drive(old, tenant, 1)
    result = await ConjoinedToPartitionedMigration(old, new, tenants=["beta"]).execute()
    assert result.migrated == ["beta"]
    assert await new.fetch_tenants() == {"beta": "beta"}
    rest = ConjoinedToPartitionedMigration(old, new)
    assert {each.tenant_id: each.is_completed for each in await rest.build_plan()} == {
        "acme": False,
        "beta": True,
        "tenant-3": False,
    }
    with pytest.raises(ConfigurationError, match="Give each tenant a name"):
        await rest.execute()
    await new.storage.add_tenants({"tenant-3": "third"})
    result = await rest.execute()
    assert (result.migrated, result.skipped) == (["acme", "tenant-3"], ["beta"])
    assert (await everything(new, "tenant-3")) == (await everything(old, "tenant-3"))


async def test_a_run_that_fails_goes_on_later(
    old: DocumentStore, new: DocumentStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    for tenant in ("acme", "beta", "gamma"):
        await drive(old, tenant, 1, 2)
    migration = ConjoinedToPartitionedMigration(old, new, batch_size=1)
    plan = await migration.build_plan()
    late = await drive(old, "beta", 3)

    async def too_early() -> list[TenantToMigrate]:
        return plan

    with monkeypatch.context() as patch:
        patch.setattr(migration, "build_plan", too_early)
        with pytest.raises(EventMigrationError, match="'beta' had 2 events at first, but 3"):
            await migration.execute()
    assert await everything(new, "beta") == ([], [])
    result = await migration.execute()
    assert (result.migrated, result.skipped, result.event_count) == (["beta", "gamma"], ["acme"], 5)
    assert late in {state.id for state in (await everything(new, "beta"))[0]}


async def test_events_without_a_tenant(old: DocumentStore, new: DocumentStore) -> None:
    await drive(old, "*DEFAULT*", 1)
    await drive(old, "acme", 1)
    await ConjoinedToPartitionedMigration(old, new).execute()
    assert await new.fetch_tenants() == {"*DEFAULT*": "__default__", "acme": "acme"}
    assert await everything(new, "*DEFAULT*") == await everything(old, "*DEFAULT*")


async def test_numbers_that_failed_saves_used_up_are_not_copied(old: DocumentStore, new: DocumentStore) -> None:
    stream = await drive(old, "acme", 1)
    async with old.lightweight_session(tenant="acme") as session:
        session.events.append(uuid4(), Driven(miles=1))
        session.events.start_stream(stream, Driven(miles=1))
        with pytest.raises(Exception, match="exists"):
            await session.save_changes()
    await drive(old, "acme", 2, stream=stream)
    assert (await ConjoinedToPartitionedMigration(old, new).execute()).event_count == 2
    async with new.projection_daemon():
        await new.wait_for_non_stale_projection_data(timedelta(seconds=20))


@pytest.mark.baseline(
    f"{SUITE}.source_must_be_conjoined_and_target_must_be_partitioned",
    f"{SUITE}.refuses_to_run_when_target_is_the_same_database_and_schema",
    f"{STATE}.a_target_that_keeps_less_event_metadata_than_the_source_is_refused",
)
def test_stores_that_do_not_fit(stores: Stores) -> None:
    def problem(old: dict[str, Any], new: dict[str, Any]) -> str:
        source, target = (stores.open(**{"partitioned": number == 1, **o}) for number, o in enumerate((old, new)))
        with pytest.raises(ConfigurationError) as raised:
            ConjoinedToPartitionedMigration(source, target)
        return str(raised.value)

    assert "CONJOINED" in problem({"tenancy": TenancyStyle.SINGLE}, {})
    assert "no partitions" in problem({"partitioned": True}, {})
    assert "partition_events_by_tenant" in problem({}, {"partitioned": False})
    assert "stream_identity" in problem({}, {"stream_identity": StreamIdentity.STRING})
    assert "event_metadata" in problem({"event_metadata": True}, {})
    assert "schema" in problem({"schema": "same"}, {"schema": "same"})
