"""Both sides split the event store by tenant in the same way, and go on with each other's sequences and progress."""

import asyncio
from collections.abc import Callable
from datetime import timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    Archived,
    AutoCreate,
    DocumentStore,
    ManagedTenantPartitions,
    NaturalKey,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagStorage,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.schema.migration import lock_tenants
from tests.compat.bridge import DotnetError
from tests.compat.test_migrations import Schemas, schemas

__all__ = ["schemas"]


class Sort(RootModel[str]):
    pass


class Heaped(BaseModel):
    by: int
    sort: str = "fine"


class Heap(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def heaped(self, event: Heaped) -> None:
        self.total += event.by


class KeyedHeap(BaseModel):
    id: str
    total: int = 0

    @applies
    def heaped(self, event: Heaped) -> None:
        self.total += event.by


class SortedHeap(BaseModel):
    id: UUID
    sort: Annotated[Sort | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def heaped(self, event: Heaped) -> None:
        self.sort = Sort(event.sort)


class Shared:
    """Schemas that .NET and PyMarten split by tenant."""

    def __init__(self, schemas: Schemas, setup: str) -> None:
        self.schemas = schemas
        self.setup = setup.split()
        self.model: type[Heap | KeyedHeap] = KeyedHeap if "strings" in self.setup else Heap

    def dotnet(self, step: str, *, schema: str | None = None, **request: Any) -> Any:  # noqa: ANN401
        settings = {"start": step, "setup": self.setup, "schema": schema or self.schemas.ours, **request}
        return self.schemas._bridge("tenant_events", self.schemas.conninfo, StoreOptions(), **settings)

    def store(self, schema: str | None = None) -> DocumentStore:
        schema, setup = schema or self.schemas.ours, self.setup
        options = StoreOptions(
            schema=schema,
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            tenancy=TenancyStyle.CONJOINED,
            partition_events_by_tenant="together" not in setup,
            partition_tenants=ManagedTenantPartitions() if "documents" in setup else None,
            stream_identity=StreamIdentity.STRING if "strings" in setup else StreamIdentity.GUID,
            event_metadata="metadata" in setup,
            strict_stream_ids=True if "strict" in setup else None,
            tag_storage=TagStorage.HSTORE if "hstore" in setup else TagStorage.TABLES,
        )
        store = DocumentStore(self.schemas.conninfo, options)
        store.events.register(Heaped)
        if "tags" in setup or "hstore" in setup:
            store.events.register_tag(Sort, "sort")
        if "keys" in setup:
            store.projections.snapshot(SortedHeap, SnapshotLifecycle.INLINE)
        store.projections.snapshot(self.model, SnapshotLifecycle.ASYNC, is_global="global" in setup)
        return store

    def new_id(self) -> UUID | str:
        return str(uuid4()) if "strings" in self.setup else uuid4()

    async def append(self, store: DocumentStore, tenant: str, stream: Any, amount: int) -> None:  # noqa: ANN401
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream, Heaped(by=amount) if amount else Archived(reason="done"))
            await session.save_changes()

    async def total(self, store: DocumentStore, tenant: str, stream: Any) -> int:  # noqa: ANN401
        async with store.query_session(tenant=tenant) as session:
            found = await session.load(self.model, stream)
            assert found is not None
            return found.total

    def progress(self) -> dict[str, int]:
        with psycopg.connect(self.schemas.conninfo) as connection:
            query = sql.SQL("select name, last_seq_id from {}")
            table = sql.Identifier(self.schemas.ours, "mt_event_progression")
            return dict(connection.execute(query.format(table)).fetchall())


@pytest.fixture
def share(schemas: Schemas) -> Callable[[str], Shared]:
    return lambda setup: Shared(schemas, setup)


SETUPS = [
    "",
    "strings",
    "documents",
    "metadata",
    "strict",
    "tags",
    "hstore",
    "keys",
    "documents keys tags metadata",
    "global",
]
TENANTS = {"acme": "acme", "globex": "Warm", "initech": "Warm"}


@pytest.mark.parametrize("setup", SETUPS)
async def test_both_sides_make_the_same_schema(share: Callable[[str], Shared], setup: str) -> None:
    shared = share(setup)
    schemas = shared.schemas
    taken = ",".join(f"{tenant}={suffix}" for tenant, suffix in TENANTS.items())
    shared.dotnet("create", schema=schemas.theirs)
    shared.dotnet("add", schema=schemas.theirs, taken=taken)
    storage = shared.store().storage
    await storage.apply_all_configured_changes_to_database()
    await storage.add_tenants(TENANTS)

    ours, theirs = schemas.describe(schemas.ours), schemas.describe(schemas.theirs)
    assert {kind: difference for kind in ours if (difference := set(ours[kind]) ^ set(theirs[kind]))} == {}
    # .NET 10.7 misses the sequences of tenants, even in the schema that it made.
    reports = []
    for schema in (schemas.ours, schemas.theirs):
        with pytest.raises(DotnetError) as raised:
            shared.dotnet("assert", schema=schema)
        reports.append(sorted(str(raised.value).replace(schema, "schema").splitlines()))
    assert reports[0] == reports[1]
    assert all("CREATE SEQUENCE" in line for line in reports[0] if line.strip() and "Exception" not in line)
    for schema in (schemas.ours, schemas.theirs):
        await shared.store(schema).storage.assert_database_matches_configuration()


@pytest.mark.parametrize("setup", ["", "strings", "documents keys tags"])
@pytest.mark.parametrize("dotnet_first", [True, False])
async def test_both_sides_share_the_events_of_tenants(
    share: Callable[[str], Shared], setup: str, dotnet_first: bool
) -> None:
    shared = share(setup)
    taken = ",".join(f"{tenant}={suffix}" for tenant, suffix in TENANTS.items())
    async with shared.store() as store:
        if dotnet_first:
            shared.dotnet("create")
            shared.dotnet("add", taken=taken)
        else:
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.add_tenants(TENANTS)
        streams = {tenant: shared.new_id() for tenant in TENANTS}
        for tenant, stream in streams.items():
            await shared.append(store, tenant, stream, 1)
            shared.dotnet("append", tenant=tenant, stream=str(stream), number=10)

        async def ours() -> None:
            async with store.projection_daemon():
                await store.wait_for_non_stale_projection_data(timedelta(seconds=20))

        async def theirs() -> None:
            shared.dotnet("daemon")

        steps = [theirs, ours] if dotnet_first else [ours, theirs]
        for number, run in enumerate(steps, 1):
            await run()
            for tenant, stream in streams.items():
                read = shared.dotnet("load", tenant=tenant, stream=str(stream))
                assert read["total"] == await shared.total(store, tenant, stream) == 11 * number
                await shared.append(store, tenant, stream, 1)
                shared.dotnet("append", tenant=tenant, stream=str(stream), number=10)
        name = f"{shared.model.__name__}:All"
        progress = shared.progress()
        assert {tenant: progress[f"{name}:{tenant}"] for tenant in TENANTS} == {
            tenant: progress[f"HighWaterMark:{tenant}"] for tenant in TENANTS
        }
        assert progress[f"{name}:acme"] == 4

        with pytest.raises(DotnetError):
            shared.dotnet("append", tenant="nobody", stream=str(shared.new_id()), number=1)


@pytest.mark.parametrize("setup", ["global", "global strings", "global together", "global strings together"])
async def test_both_sides_share_global_streams(share: Callable[[str], Shared], setup: str) -> None:
    shared = share(setup)
    async with shared.store() as store:
        shared.dotnet("create")
        if "together" not in shared.setup:
            shared.dotnet("add", taken="acme=acme,globex=globex")
            await store.storage.add_tenants(["acme", "globex"])
        streams = shared.new_id(), shared.new_id()
        for amount in (1, 2):
            await shared.append(store, "acme", streams[0], amount)
            shared.dotnet("append", tenant="globex", stream=str(streams[0]), number=10 * amount)
        # .NET 10.7 takes this for an event of the global projection, so it cannot archive a stream of a tenant.
        await shared.append(store, "acme", streams[1], 0)
        shared.dotnet("append", tenant="globex", stream=str(streams[1]), number=0)
        await store.projection_daemon().catch_up()
        assert await shared.total(store, "acme", streams[0]) == 33
        assert shared.dotnet("load", tenant="acme", stream=str(streams[0]))["total"] == 33
        shared.dotnet("append", tenant="globex", stream=str(streams[0]), number=5)
        shared.dotnet("daemon")
        await store.projection_daemon().catch_up()
        assert await shared.total(store, "globex", streams[0]) == 38
        with psycopg.connect(shared.schemas.conninfo) as connection:
            query = sql.SQL("select tenant_id, version, type from {} where stream_id = %s order by 1, 2").format(
                sql.Identifier(shared.schemas.ours, "mt_events")
            )
            found = [connection.execute(query, (stream,)).fetchall() for stream in streams]
        assert found[0] == [("*DEFAULT*", version, "heaped") for version in range(1, 6)]
        assert found[1] == [("*DEFAULT*", 1, "archived"), ("acme", 1, "archived")]


@pytest.mark.parametrize("step", ["erase", "remove"])
async def test_both_sides_remove_the_same_from_a_tenant(share: Callable[[str], Shared], step: str) -> None:
    shared = share("keys tags documents")
    schemas, left = shared.schemas, {}
    taken = ",".join(f"{tenant}={suffix}" for tenant, suffix in TENANTS.items())
    for schema in (schemas.theirs, schemas.ours):
        async with shared.store(schema) as store:
            shared.dotnet("create", schema=schema)
            shared.dotnet("add", schema=schema, taken=taken)
            for tenant in TENANTS:
                await shared.append(store, tenant, shared.new_id(), 1)
            await store.projection_daemon().catch_up()
            for suffix, tenant in (("acme", "acme"), ("Warm", "globex")):
                if schema == schemas.theirs:
                    shared.dotnet(step, schema=schema, taken=suffix if step == "remove" else tenant)
                elif step == "remove":
                    await store.storage.remove_tenants([suffix])
                else:
                    await store.clean.delete_all_tenant_data(tenant)
        described = schemas.describe(schema)
        with psycopg.connect(schemas.conninfo) as connection:
            rows = {
                table: connection.execute(sql.SQL(query).format(sql.Identifier(schema, table))).fetchall()
                for table, query in {
                    "mt_event_progression": "select name, last_seq_id from {} order by 1",
                    "mt_events": "select tenant_id, seq_id from {} order by 1, 2",
                    "mt_streams": "select tenant_id, version from {} order by 1",
                    "mt_event_tag_sort": "select tenant_id, seq_id from {} order by 1, 2",
                    "mt_natural_key_sortedheap": "select tenant_id, natural_key_value from {} order by 1, 2",
                    "mt_doc_heap": "select tenant_id from {} order by 1",
                    "mt_tenant_partitions": "select * from {} order by 1",
                }.items()
            }
        left[schema] = described, rows
    assert left[schemas.ours][1] == left[schemas.theirs][1]
    ours, theirs = left[schemas.ours][0], left[schemas.theirs][0]
    # .NET 10.7 means to drop the sequences of tenants that are gone, but leaves them.
    gone = {"mt_events_sequence_acme"} | ({"mt_events_sequence_Warm"} if step == "remove" else set())
    assert {name for name, _ in theirs.pop("sequences")} - {name for name, _ in ours.pop("sequences")} == gone
    # It also takes the tenant from the list of a partition that others still use. Here, that stays meant for it.
    for found in (ours, theirs):
        found["partitions"] = [(name, key) for name, key, _ in found["partitions"]]
    assert ours == theirs


async def test_only_one_side_adds_tenants_at_a_time(share: Callable[[str], Shared]) -> None:
    shared = share("documents")
    schema = shared.schemas.ours
    async with (
        shared.store() as store,
        await psycopg.AsyncConnection.connect(shared.schemas.conninfo) as holder,
    ):
        await store.storage.apply_all_configured_changes_to_database()
        await lock_tenants(holder, schema)
        theirs = asyncio.create_task(asyncio.to_thread(shared.dotnet, "add", taken="acme=acme"))
        ours = asyncio.create_task(store.storage.add_tenants(["acme"]))
        done, _ = await asyncio.wait({theirs, ours}, timeout=3)
        assert done == set()
        await holder.rollback()
        await asyncio.wait_for(asyncio.gather(theirs, ours), timeout=30)
        await shared.append(store, "acme", shared.new_id(), 1)
        shared.dotnet("append", tenant="acme", stream=str(shared.new_id()), number=10)
