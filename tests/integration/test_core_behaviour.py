"""What holds for every store and session, from ``CoreTests``."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from opentelemetry import trace
from psycopg import AsyncConnection
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeSet,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Int64,
    ManagedTenantPartitions,
    SessionListener,
    SessionOptions,
    StoreOptions,
    TelemetryOptions,
    TenancyStyle,
    TrackLevel,
)
from tests.database import MartenDatabases
from tests.telemetry import Collected

type OpenStore = Callable[..., Any]
PARENTS = "CoreTests.marten_activity_parenting"
IDS = "CoreTests.identification_strategy_tests"
TRACES = "CoreTests.operation_regressions"
VERBOSE = TelemetryOptions(track_connections=TrackLevel.VERBOSE)


class Item(BaseModel):
    id: UUID
    name: str = ""


class ByInt(BaseModel):
    id: int = 0
    name: str = ""


class ByLong(BaseModel):
    id: Int64 = 0
    name: str = ""


class Opened(BaseModel):
    pass


class Noted(BaseModel):
    pass


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(**settings: object) -> DocumentStore:
            given = {"schema": f"core_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            return await stack.enter_async_context(DocumentStore(conninfo, StoreOptions(**given)))  # type: ignore[arg-type]

        yield create


@pytest.mark.baseline(
    "CoreTests.Bug_6360_no_write_retry_inside_a_caller_owned_transaction"
    ".an_external_transaction_with_the_default_write_pipeline_reports_the_deadlock"
)
async def test_a_deadlock_in_the_transaction_of_the_caller(open_store: OpenStore, conninfo: str) -> None:
    """Trying again there would only hide the deadlock behind another error."""
    store: DocumentStore = await open_store()
    await store.storage.apply_all_configured_changes_to_database()
    attempts = 0

    async def fail(connection: AsyncConnection[object]) -> None:
        nonlocal attempts
        attempts += 1
        await connection.execute("do $$ begin raise exception 'stuck' using errcode = '40P01'; end $$")

    async with await AsyncConnection.connect(conninfo) as connection:
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            session.store(Item(id=uuid4()))
            session.add_transaction_participant(fail)
            with pytest.raises(psycopg.errors.DeadlockDetected, match="stuck"):
                await session.save_changes()
        assert attempts == 1


@pytest.mark.baseline("CoreTests.executing_arbitrary_sql_as_part_of_transaction.can_run_extra_sql")
async def test_sql_between_documents(open_store: OpenStore) -> None:
    metadata = sa.MetaData()
    tables = (
        sa.Table("names", metadata, sa.Column("name", sa.String, primary_key=True)),
        "create table {schema}.data (raw_value jsonb)",
    )
    store: DocumentStore = await open_store(schema_objects=tables)
    await store.storage.apply_all_configured_changes_to_database()
    schema, content = store.options.schema, '{"answer": 42}'
    async with store.lightweight_session() as session:
        session.queue_sql(t"insert into {schema:i}.names (name) values ('Jeremy')")
        session.queue_sql(t"insert into {schema:i}.names (name) values ({'Babu'})")
        session.store(Item(id=uuid4()))
        session.queue_sql(t"insert into {schema:i}.names (name) values ('Oskar')")
        session.store(Item(id=uuid4()))
        session.queue_sql(t"insert into {schema:i}.data (raw_value) values ({content}::jsonb)")
        await session.save_changes()
        names = await session.query_rows(str, t"select name from {schema:i}.names order by name")
        assert names == ["Babu", "Jeremy", "Oskar"]
        assert await session.query_rows(int, t"select (raw_value -> 'answer')::int from {schema:i}.data") == [42]
        assert await session.query(Item).count() == 2


class Recorder(SessionListener):
    def __init__(self) -> None:
        self.seen: list[ChangeSet] = []

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self.seen.append(changes)


@pytest.mark.baseline("CoreTests.registering_document_commit_listeners.a_deletion_is_reported_by_type_and_identity")
async def test_a_listener_learns_what_is_deleted(open_store: OpenStore) -> None:
    recorder, item = Recorder(), Item(id=uuid4())
    store: DocumentStore = await open_store(listeners=(recorder,))
    async with store.lightweight_session() as session:
        session.store(item)
        await session.save_changes()
    async with store.lightweight_session() as session:
        session.delete(item)
        await session.save_changes()
    assert len(recorder.seen) == 2
    [deletion] = recorder.seen[1].deleted
    assert (deletion.model, deletion.id) == (Item, item.id)


async def parent_of_the_session(store: DocumentStore, telemetry: Collected) -> int | None:
    async with store.query_session() as session:
        await session.load(Item, uuid4())
    [span] = [span for span in telemetry.spans if span.name == "marten.connection"]
    return None if span.parent is None else span.parent.span_id


@pytest.mark.baseline(
    f"{PARENTS}.marten_span_is_a_root_when_there_is_no_ambient_activity",
    f"{PARENTS}.marten_span_parents_to_the_current_activity_when_that_activity_is_a_root",
    f"{PARENTS}.marten_span_parents_to_the_current_activity_when_that_activity_has_a_remote_parent",
    f"{PARENTS}.marten_span_parents_to_the_nearest_activity_not_an_ancestor",
)
@pytest.mark.parametrize("depth", range(4))
async def test_the_parent_of_a_session(open_store: OpenStore, telemetry: Collected, depth: int) -> None:
    """That is the current span, and not one above it."""
    store: DocumentStore = await open_store(telemetry=TelemetryOptions(track_connections=TrackLevel.NORMAL))
    await store.storage.apply_all_configured_changes_to_database()
    tracer, expected = trace.get_tracer("tests"), None
    async with AsyncExitStack[Any]() as stack:
        for level in range(depth):
            span = stack.enter_context(tracer.start_as_current_span(f"level {level}"))
            expected = span.get_span_context().span_id
        assert await parent_of_the_session(store, telemetry) == expected


@pytest.mark.baseline(
    f"{TRACES}.append_traces_one_append_event_per_event",
    f"{TRACES}.start_stream_traces_one_append_event_per_event",
)
async def test_each_event_is_traced(open_store: OpenStore, telemetry: Collected) -> None:
    store: DocumentStore = await open_store(telemetry=VERBOSE)
    stream = uuid4()

    async def traced(save: Callable[[DocumentSession], object]) -> list[object]:
        telemetry.exporter.clear()
        async with store.lightweight_session() as session:
            save(session)
            await session.save_changes()
        [span] = [span for span in telemetry.spans if span.name == "marten.connection"]
        return [(event.attributes or {}).get("Type") for event in span.events if event.name == "marten.append.event"]

    async with store.lightweight_session() as session:
        await session.save_changes()
    assert await traced(lambda s: s.events.start_stream(stream, Opened(), Noted())) == ["opened", "noted"]
    assert await traced(lambda s: s.events.append(stream, Noted(), Noted())) == ["noted", "noted"]


@pytest.mark.baseline(
    f"{IDS}.hilo_int__assign_if_missing_uses_the_per_type_sequence",
    f"{IDS}.hilo_int__assign_if_missing_is_idempotent_for_positive_ids",
    f"{IDS}.hilo_int__identity_reads_the_id_member",
    f"{IDS}.hilo_long__assign_if_missing_uses_the_per_type_sequence",
    f"{IDS}.hilo_long__assign_if_missing_is_idempotent_for_positive_ids",
    f"{IDS}.hilo_long__identity_reads_the_id_member",
)
@pytest.mark.parametrize("model", [ByInt, ByLong])
async def test_numbers_as_ids(open_store: OpenStore, model: type[ByInt | ByLong]) -> None:
    store: DocumentStore = await open_store()
    other = ByLong if model is ByInt else ByInt
    async with store.lightweight_session() as session:
        first, second, own = model(name="first"), model(name="second"), model(id=9999, name="own")
        elsewhere = other(name="elsewhere")
        session.store(first, second, own, elsewhere)
        await session.save_changes()
        assert (first.id, second.id, own.id) == (1, 2, 9999)
        assert elsewhere.id == 1
        for document in (first, second, own):
            assert await session.load(model, document.id) == document


@pytest.mark.baseline(
    "CoreTests.sql_injection_via_tenant_id_partition_suffix.tenant_id_guard_rejects_ddl_unsafe_values"
)
@pytest.mark.parametrize("tenant", ['s1"; select 1', "s1'; select 1", "s1\\'; select 1", "s1\n; select 1", "s1\0"])
async def test_tenants_that_would_break_sql(open_store: OpenStore, tenant: str) -> None:
    store: DocumentStore = await open_store(
        tenancy=TenancyStyle.CONJOINED, partition_tenants=ManagedTenantPartitions(), partition_events_by_tenant=True
    )
    store.documents.register(Item)
    await store.storage.apply_all_configured_changes_to_database()
    with pytest.raises(ConfigurationError, match="cannot be in the name"):
        await store.storage.add_tenants([tenant])


@pytest.mark.baseline("CoreTests.RestoreV9DefaultsTests.side_effects_on_inline_projections_are_on_by_default")
def test_defaults() -> None:
    assert StoreOptions().inline_side_effects
