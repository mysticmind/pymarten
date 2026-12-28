"""Reading how far one projection has come, from rows that daemons of either side leave behind."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import LiteralString
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, ProjectionProgress, StoreOptions, TenancyStyle
from pymarten.events.base import ShardParts, parse_shard_name
from tests.database import MartenDatabases

READING = "DaemonTests.read_projection_progress"
TENANTS = "DaemonTests.Bug_5171_tenant_progression_filter"
STATUS = "DaemonTests.Bug_5172_read_progress_extended_columns"
CORRECTING = "DaemonTests.daemon_progress_regressions"
DELETING = "EventSourcingTests.daemon_and_rebuild_regressions"
HEARTBEAT = datetime(2026, 8, 4, 12, 30, 15, tzinfo=UTC)


class Counted(BaseModel):
    pass


class Rows:
    def __init__(self, conninfo: str, store: DocumentStore) -> None:
        self.conninfo, self.store = conninfo, store

    def add(self, name: str, sequence: int, status: str | None = None, heartbeat: datetime | None = None) -> None:
        with psycopg.connect(self.conninfo) as connection:
            query = "insert into {} (name, last_seq_id, agent_status, heartbeat) values (%s, %s, %s, %s)"
            table = sql.Identifier(self.store.options.schema, "mt_event_progression")
            connection.execute(sql.SQL(query).format(table), (name, sequence, status, heartbeat))

    def park(self, name: str, version: int, key: str, tenant: str) -> None:
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(
                "insert into mt_parked_identities (projection_name, projection_version, shard_key, tenant_id, identity,"
                " identity_type, first_failing_seq, resume_after, failure_category)"
                " values (%s, %s, %s, %s, 'x', 'String', 1, 0, 'Other')",
                (name, version, key, tenant),
            )

    def read(self, query: LiteralString) -> list[tuple[object, ...]]:
        with psycopg.connect(self.conninfo) as connection:
            cursor = connection.execute(query)
            return cursor.fetchall() if cursor.description else []

    async def names(self, tenant: str | None = None) -> list[tuple[str, int]]:
        return sorted((row.name, row.sequence) for row in await self.store.projection_progress(tenant=tenant))

    async def sequence(self, projection: str, tenant: str | None = None, version: int | None = None) -> int | None:
        row = await self.store.progress_of(projection, tenant=tenant, version=version)
        return row.sequence if row else None


@pytest.fixture
async def rows(marten_databases: MartenDatabases) -> AsyncIterator[Rows]:
    conninfo = marten_databases.new(StoreOptions())
    store = DocumentStore(conninfo)
    async with store:
        yield Rows(conninfo, store)


@pytest.mark.parametrize(
    ("name", "parts"),
    [
        ("Orders:All", ("Orders", 1, "All", None)),
        ("Orders:V2:All", ("Orders", 2, "All", None)),
        ("Orders:V12:All:acme", ("Orders", 12, "All", "acme")),
        ("Orders:All:a:b", ("Orders", 1, "All", "a:b")),
        ("Orders:acme", ("Orders", 1, "acme", None)),
        ("HighWaterMark", ("HighWaterMark", 1, None, None)),
        ("HighWaterMark:acme", ("HighWaterMark", 1, None, "acme")),
        ("odd", ("odd", 1, None, None)),
    ],
)
def test_names_of_progress(name: str, parts: tuple[str, int, str | None, str | None]) -> None:
    assert parse_shard_name(name) == ShardParts(*parts)


@pytest.mark.baseline(
    f"{TENANTS}.underscore_in_a_tenant_id_is_not_treated_as_a_wildcard",
    f"{TENANTS}.percent_in_a_tenant_id_does_not_match_everything",
    f"{TENANTS}.a_shard_key_equal_to_a_tenant_id_is_not_reported_as_that_tenants_progress",
    f"{TENANTS}.the_tenants_high_water_row_is_still_included",
    f"{TENANTS}.a_null_tenant_still_returns_every_row",
)
async def test_progress_of_a_tenant(rows: Rows) -> None:
    written = {
        "HighWaterMark:acme_corp": 250,
        "Orders:All": 1,
        "Orders:All:a%b": 11,
        "Orders:All:acme": 7,
        "Orders:All:acme-corp": 77,
        "Orders:All:acmeXcorp": 99,
        "Orders:All:acme_corp": 10,
        "Orders:All:axxb": 12,
        "Orders:V2:acme": 600,
        "Orders:acme": 500,
    }
    for name, sequence in written.items():
        rows.add(name, sequence)
    assert await rows.names("acme_corp") == [("HighWaterMark:acme_corp", 250), ("Orders:All:acme_corp", 10)]
    assert await rows.names("acmeXcorp") == [("Orders:All:acmeXcorp", 99)]
    assert await rows.names("acme-corp") == [("Orders:All:acme-corp", 77)]
    assert await rows.names("a%b") == [("Orders:All:a%b", 11)]
    assert await rows.names("acme") == [("Orders:All:acme", 7)]
    assert await rows.names() == sorted(written.items())


@pytest.mark.baseline(
    f"{READING}.reads_the_store_global_row",
    f"{READING}.returns_null_when_no_row_exists",
    f"{READING}.newest_version_wins_across_a_blue_green_deploy",
    f"{READING}.null_tenant_matches_only_the_bare_store_global_row",
    f"{READING}.does_not_match_a_projection_whose_name_is_a_prefix",
    f"{READING}.exact_shard_name_reads_the_specific_version_not_the_newest",
    f"{READING}.exact_shard_name_returns_null_when_the_identity_does_not_exist",
    f"{READING}.exact_shard_name_distinguishes_tenant_rows",
)
async def test_progress_of_a_projection(rows: Rows) -> None:
    rows.add("Orders:All", 42)
    row = await rows.store.progress_of("Orders")
    assert row is not None
    assert (row.projection, row.version, row.tenant_id, row.sequence) == ("Orders", 1, None, 42)
    assert (row.status, row.heartbeat) == (None, None)
    assert row.last_updated is not None
    assert await rows.sequence("Unobserved") is None

    rows.add("Orders:All:tenant1", 99)
    rows.add("OrdersHistory:All", 5)
    assert [await rows.sequence("Orders"), await rows.sequence("Orders", "tenant1")] == [42, 99]
    assert [await rows.sequence("OrdersHistory"), await rows.sequence("Order")] == [5, None]

    # The newest version counts, even if it is not as far yet.
    rows.add("Orders:V2:All", 25)
    rows.add("Orders:V10:All", 40)
    assert await rows.sequence("Orders") == 40
    assert [await rows.sequence("Orders", version=version) for version in (1, 2, 9, 10)] == [42, 25, None, 40]
    assert await rows.sequence("Orders", "tenant1") == 99


@pytest.mark.baseline(
    f"{STATUS}.the_projection_name_overload_reads_the_persisted_status_and_heartbeat",
    f"{STATUS}.the_exact_shard_name_overload_reads_the_persisted_status_and_heartbeat",
    f"{STATUS}.the_winning_version_supplies_the_telemetry",
    f"{STATUS}.an_undecorated_row_reports_nulls",
)
async def test_status_of_a_projection(rows: Rows) -> None:
    def noted(row: ProjectionProgress | None) -> tuple[int, str | None, datetime | None] | None:
        return (row.sequence, row.status, row.heartbeat) if row else None

    rows.add("Orders:All", 10, "Stopped", HEARTBEAT.replace(hour=7))
    rows.add("Orders:V3:All", 40, "Running", HEARTBEAT)
    rows.add("Orders:All:tenant1", 17, "Paused", HEARTBEAT)
    rows.add("Bills:All", 42)
    assert noted(await rows.store.progress_of("Orders")) == (40, "Running", HEARTBEAT)
    assert noted(await rows.store.progress_of("Orders", version=1)) == (10, "Stopped", HEARTBEAT.replace(hour=7))
    assert noted(await rows.store.progress_of("Orders", tenant="tenant1")) == (17, "Paused", HEARTBEAT)
    assert noted(await rows.store.progress_of("Bills")) == (42, None, None)


async def test_internal_rows_are_no_projections(rows: Rows) -> None:
    rows.add("HighWaterAllocationFence", 5)
    rows.add("HighWaterStuckGap", 3)
    assert await rows.names() == []


# Repairs


@pytest.mark.baseline(
    "DaemonTests.basic_functionality.try_correct_progression",
    f"{CORRECTING}.a_shard_behind_the_highest_sequence_keeps_its_position",
    "DaemonTests.Bug_5108_durable_allocation_fence.correcting_progress_leaves_the_fence_row_alone",
)
async def test_corrects_what_is_ahead_of_the_events(rows: Rows) -> None:
    async with rows.store.lightweight_session() as session:
        session.events.append(uuid4(), *[Counted()] * 5)
        await session.save_changes()
    assert await rows.store.correct_projection_progress() == []
    for name, sequence in {"HighWaterMark": 105, "Bills:All": 105, "Orders:All": 5, "Orders:V2:All": 2}.items():
        rows.add(name, sequence)
    rows.add("HighWaterAllocationFence", 105)
    assert await rows.store.correct_projection_progress() == ["Bills:All", "HighWaterMark"]
    assert await rows.names() == [("Bills:All", 5), ("HighWaterMark", 5), ("Orders:All", 5), ("Orders:V2:All", 2)]
    assert rows.read("select last_seq_id from mt_event_progression where name = 'HighWaterAllocationFence'") == [(105,)]
    assert await rows.store.correct_projection_progress() == []


async def test_corrects_the_progress_of_each_tenant(marten_databases: MartenDatabases) -> None:
    schema = f"progress_{uuid4().hex}"
    options = StoreOptions(
        schema=schema,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_events_by_tenant=True,
    )
    conninfo = marten_databases.empty()
    async with DocumentStore(conninfo, options) as store:
        store.events.register(Counted)
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.add_tenants(["a", "b"])
        for tenant, count in {"a": 2, "b": 4}.items():
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(uuid4(), *[Counted()] * count)
                await session.save_changes()
        rows = Rows(conninfo, store)
        for name in ("HighWaterMark:a", "HighWaterMark:b", "Orders:All:a", "Orders:All:b"):
            rows.add(name, 3)
        assert await store.correct_projection_progress() == ["HighWaterMark:a", "Orders:All:a"]
        assert await rows.names("a") == [("HighWaterMark:a", 2), ("Orders:All:a", 2)]
        assert await rows.names("b") == [("HighWaterMark:b", 3), ("Orders:All:b", 3)]


NAMES = (
    "HighWaterMark",
    "HighWaterMark:a_b",
    "HighWaterMark:aXb",
    "Orders:All",
    "Orders:All:a_b",
    "Orders:All:aXb",
    "Orders:V2:All",
    "Orders:V2:All:a_b",
    "Orders:V2:east",
    "Orders:east",
    "OrdersHistory:All",
)


@pytest.mark.baseline(
    f"{DELETING}.deletes_an_orphan_progression_row_by_raw_shard_identity",
    f"{DELETING}.non_existent_identity_is_a_clean_no_op",
    f"{DELETING}.only_the_matching_identity_is_deleted",
    f"{DELETING}.per_tenant_identity_deletes_only_that_tenants_row",
    f"{DELETING}.deletes_row_for_every_shard_name_identity_permutation",
    f"{DELETING}.store_global_high_water_row_is_deletable_by_its_literal_identity",
    f"{DELETING}.deleting_one_tenants_high_water_row_leaves_a_lookalike_tenant_alone",
    f"{DELETING}.deleting_one_does_not_touch_a_sibling_that_differs_by_one_axis",
)
@pytest.mark.parametrize("name", NAMES)
async def test_deletes_the_progress_of_what_is_gone(rows: Rows, name: str) -> None:
    for sequence, each in enumerate(NAMES, start=1):
        rows.add(each, sequence)
    before = await rows.names()
    assert not await rows.store.delete_projection_progress("Retired:V3:All")
    assert await rows.names() == before
    assert await rows.store.delete_projection_progress(name)
    assert await rows.names() == [row for row in before if row[0] != name]
    assert not await rows.store.delete_projection_progress(name)


@pytest.mark.baseline(
    "EventSourcingTests.parking_failing_identities.ejecting_the_shard_deletes_its_parks_and_index_rows"
)
@pytest.mark.parametrize(
    ("name", "left"),
    [
        ("Order_s:All", [(1, "a", "east"), (2, "a", "All"), (2, "b", "All")]),
        ("Order_s:east", [(1, "a", "All"), (1, "b", "All"), (2, "a", "All"), (2, "b", "All")]),
        ("Order_s:V2:All:a", [(1, "a", "All"), (1, "a", "east"), (1, "b", "All"), (2, "b", "All")]),
        ("HighWaterMark", [(1, "a", "All"), (1, "a", "east"), (1, "b", "All"), (2, "a", "All"), (2, "b", "All")]),
    ],
)
async def test_what_was_noted_about_documents_goes_too(rows: Rows, name: str, left: list[tuple[int, str, str]]) -> None:
    for version, tenant, key in [(1, "a", "All"), (1, "b", "All"), (1, "a", "east"), (2, "a", "All"), (2, "b", "All")]:
        rows.park("Order_s", version, key, tenant)
    rows.read("create table mt_slice_index_order_s_v2 as select unnest(array['a', 'b']) as tenant_id")
    await rows.store.delete_projection_progress(name)
    kept = rows.read("select projection_version, tenant_id, shard_key from mt_parked_identities order by 1, 2, 3")
    assert kept == left
    index = rows.read("select tenant_id from mt_slice_index_order_s_v2 order by 1")
    assert index == ([("b",)] if name == "Order_s:V2:All:a" else [("a",), ("b",)])


@pytest.mark.baseline(
    f"{STATUS}.without_extended_tracking_both_overloads_still_work_and_report_nulls",
    "DaemonTests.projection_progression_operations.fetch_all_projections",
)
async def test_rows_without_a_status(rows: Rows) -> None:
    rows.add("five:All", 12)
    rows.add("six:All", 25)
    assert {("five:All", 12), ("six:All", 25)} <= set(await rows.names())
    found = await rows.store.progress_of("five")
    assert found is not None
    assert (found.sequence, found.status, found.heartbeat) == (12, None, None)


@pytest.mark.baseline(
    "DaemonTests.progression_regressions.a_configuration_that_declares_no_events_still_reads_a_provisioned_event_store"
)
async def test_a_store_that_knows_no_events(rows: Rows) -> None:
    rows.add("five:All", 42)
    options = StoreOptions(schema=rows.store.options.schema, auto_create=AutoCreate.NONE)
    async with DocumentStore(rows.conninfo, options) as monitor:
        found = await monitor.progress_of("five")
        assert found is not None
        assert found.sequence == 42
        assert await monitor.projection_progress()


SURVIVING = "DaemonTests.progression_regressions"


@pytest.mark.baseline(
    f"{SURVIVING}.an_upgrade_does_not_drop_the_columns_from_an_existing_table",
    f"{SURVIVING}.the_threshold_columns_are_still_created",
)
async def test_columns_of_the_progress_stay(rows: Rows) -> None:
    """.NET creates some that nothing here writes, and a store there may need them."""
    rows.add("five:All", 4242)
    query: LiteralString = (
        "select column_name::text from information_schema.columns where table_name = 'mt_event_progression'"
    )
    before = {name for (name,) in rows.read(query)}
    assert before >= {
        *("mode", "rebuild_threshold", "assigned_node"),
        *("warning_behind_threshold", "critical_behind_threshold", "heartbeat", "agent_status", "pause_reason"),
        *("running_on_node", "failure_category", "failure_event_sequence", "failure_event_type"),
        "failure_event_tenant_id",
    }
    options = StoreOptions(schema=rows.store.options.schema, auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(rows.conninfo, options) as store:
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
    assert {name for (name,) in rows.read(query)} == before
    assert await rows.sequence("five") == 4242
