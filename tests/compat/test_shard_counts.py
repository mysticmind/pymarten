"""A projection in several shards, which the daemons of .NET and PyMarten run in turns."""

from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import scalar_row
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    RebuildIncompleteError,
    RebuildState,
    RebuildStrategy,
    ShardCountError,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from pymarten.events.daemon import lock_id_for
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_inline_projections import OrderShipped
from tests.database import MartenDatabases

BROKEN: set[object] = set()


class SlicedParcel(BaseModel):
    id: UUID
    carriers: list[str] = []

    @applies
    def on_shipped(self, event: OrderShipped) -> None:
        if self.id in BROKEN:
            raise ValueError("no such carrier")
        self.carriers.append(event.carrier)


class KeyedSlicedParcel(BaseModel):
    id: str
    carriers: list[str] = []

    @applies
    def on_shipped(self, event: OrderShipped) -> None:
        self.carriers.append(event.carrier)


PROGRESS = (
    "select jsonb_build_array(name, last_seq_id) from mt_event_progression where name like '%SlicedParcel:%' order by 1"
)


def model_of(options: StoreOptions) -> type[SlicedParcel | KeyedSlicedParcel]:
    return SlicedParcel if options.stream_identity is StreamIdentity.GUID else KeyedSlicedParcel


def open_store(conninfo: str, options: StoreOptions, count: int) -> DocumentStore:
    store = DocumentStore(conninfo, options)
    store.projections.snapshot(model_of(options), SnapshotLifecycle.ASYNC, shard_count=count)
    return store


def fetch(conninfo: str, query: str) -> list[Any]:
    with psycopg.connect(conninfo, row_factory=scalar_row) as connection:
        return connection.execute(query.encode()).fetchall()


@pytest.mark.parametrize("turns", ["npnp", "pnpn", "NpPn", "PnNp"])
async def test_both_run_the_same_shards(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    turns: str,
) -> None:
    """A capital letter stands for a rebuild."""
    options = replace(options, auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo, model = marten_databases.new(options), model_of(options)
    streams = [new_stream_id(options) for _ in range(12)]
    async with open_store(conninfo, options, 4) as store:
        for turn, side in enumerate(turns, 1):
            async with store.lightweight_session(tenant=tenant) as session:
                for stream in streams:
                    session.events.append(stream, OrderShipped(carrier=str(turn)))
                await session.save_changes()
            if side in "nN":
                action = "run" if side == "n" else "rebuild"
                answer = dotnet_marten(
                    "ranges", conninfo, options, tenant=tenant, start=action, number=4, timeoutSeconds=20
                )
                assert answer["locks"] == {name: lock_id_for("public", name, 4444) for name in answer["locks"]}
                assert len(answer["locks"]) == 4
            else:
                daemon = store.projection_daemon()
                await (daemon.catch_up() if side == "p" else daemon.rebuild(model))
            async with store.query_session(tenant=tenant) as session:
                parcels = await session.query(model).to_list()
            assert {parcel.id for parcel in parcels} == {*streams}
            assert all(parcel.carriers == [str(n) for n in range(1, turn + 1)] for parcel in parcels), turn
            fence, *shards = sorted(fetch(conninfo, PROGRESS), key=lambda row: not row[0].endswith(":All"))
            assert fence == [f"{model.__name__}:All", 2**63 - 1]
            assert [position for _, position in shards] == [12 * turn] * 4


@pytest.mark.parametrize("first", ["n", "p"])
@pytest.mark.parametrize(("before", "after"), [(4, 1), (1, 4), (4, 2)])
async def test_neither_goes_on_with_another_number(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, first: str, before: int, after: int
) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo = marten_databases.new(options)
    async with open_store(conninfo, options, before) as old, open_store(conninfo, options, after) as new:
        stream = new_stream_id(options)
        for carrier in ("a", "b"):
            async with old.lightweight_session() as session:
                session.events.append(stream, OrderShipped(carrier=carrier))
                await session.save_changes()
            if carrier == "b":
                break
            if first == "n":
                dotnet_marten("ranges", conninfo, options, start="run", number=before, timeoutSeconds=20)
            else:
                await old.projection_daemon().catch_up()
        if first == "n":
            with pytest.raises(ShardCountError):
                await new.projection_daemon().catch_up()
            await new.projection_daemon().rebuild(SlicedParcel)
            with pytest.raises(DotnetError, match="ShardCount"):
                dotnet_marten("ranges", conninfo, options, start="run", number=before, timeoutSeconds=20)
        else:
            with pytest.raises(DotnetError, match="ShardCount"):
                dotnet_marten("ranges", conninfo, options, start="run", number=after, timeoutSeconds=20)
            dotnet_marten("ranges", conninfo, options, start="rebuild", number=after, timeoutSeconds=20)
            with pytest.raises(ShardCountError):
                await old.projection_daemon().catch_up()
        await new.projection_daemon().catch_up()
        async with new.query_session() as session:
            assert (await session.load(SlicedParcel, stream)) == SlicedParcel(id=stream, carriers=["a", "b"])  # type: ignore[arg-type]


@pytest.mark.parametrize("end", ["resume", "abandon", "python", "python resumes", "python abandons"])
async def test_an_interrupted_rebuild_of_dotnet_is_noticed(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, end: str
) -> None:
    """Some documents then have all events, although no progress is recorded."""
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo = marten_databases.new(options)
    common: dict[str, Any] = {"number": 1, "timeoutSeconds": 20}
    left = "select count(*) from mt_rebuild_queue"
    async with open_store(conninfo, options, 1) as store:
        streams = [new_stream_id(options) for _ in range(150)]  # more than one page of the queue

        async def ship(carrier: str, *to: Any) -> None:  # noqa: ANN401
            async with store.lightweight_session() as session:
                for stream in to:
                    session.events.append(stream, OrderShipped(carrier=carrier))
                await session.save_changes()

        await ship("poison", streams[0])  # The oldest one comes last.
        await ship("a", *streams)
        running = store.projection_daemon()
        await running.catch_up()
        async with store.lightweight_session() as session:
            session.delete(SlicedParcel, streams[0])
            await session.save_changes()
        await ship("b", *streams[1:])
        with pytest.raises(DotnetError):
            dotnet_marten("ranges", conninfo, options, start="rebuild by identity", broken=True, **common)
        assert 0 < fetch(conninfo, left)[0] < 150
        for daemon in (running, store.projection_daemon()):
            with pytest.raises(RebuildIncompleteError):
                await daemon.catch_up()
        if end == "python":
            await running.rebuild(SlicedParcel)
            assert fetch(conninfo, f"{left} union all select count(*) from mt_rebuild_plan") == [0, 0]  # noqa: S608
        elif end == "python resumes":
            await running.resume_rebuild(SlicedParcel)
            [plan] = await running.rebuild_plans(SlicedParcel)
            assert (plan.state, plan.total, plan.completed) == (RebuildState.COMPLETED, 150, 150)
        elif end == "python abandons":
            await running.abandon_rebuild(SlicedParcel)
            assert fetch(conninfo, left) == [0]
        else:
            dotnet_marten("ranges", conninfo, options, start=end, **common)
        if end in ("abandon", "python abandons"):
            with pytest.raises(RebuildIncompleteError):
                await running.catch_up()
            await running.rebuild(SlicedParcel)
        await ship("c", *streams)
        await store.projection_daemon().catch_up()
        dotnet_marten("ranges", conninfo, options, start="run", **common)
        async with store.query_session() as reader:
            parcels = {parcel.id: parcel.carriers for parcel in await reader.query(SlicedParcel).to_list()}
        assert parcels == {streams[0]: ["poison", "a", "c"]} | {stream: ["a", "b", "c"] for stream in streams[1:]}


@pytest.mark.parametrize("end", ["resume", "abandon"])
async def test_dotnet_ends_an_interrupted_rebuild(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, end: str
) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo = marten_databases.new(options)
    common: dict[str, Any] = {"number": 1, "timeoutSeconds": 20}
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(SlicedParcel, SnapshotLifecycle.ASYNC, rebuild_strategy=RebuildStrategy.BY_IDENTITY)
        streams = [uuid4() for _ in range(150)]

        async def ship(carrier: str) -> None:
            async with store.lightweight_session() as session:
                for stream in streams:
                    session.events.append(stream, OrderShipped(carrier=carrier))
                await session.save_changes()

        await ship("a")
        daemon = store.projection_daemon(DaemonOptions(park_failures=False))
        BROKEN.add(streams[0])  # The oldest one comes last.
        try:
            with pytest.raises(ValueError, match="no such carrier"):
                await daemon.rebuild(SlicedParcel)
        finally:
            BROKEN.clear()
        assert fetch(conninfo, "select count(*) from mt_rebuild_queue") == [50]
        await ship("b")
        dotnet_marten("ranges", conninfo, options, start=end, **common)
        [plan] = await daemon.rebuild_plans(SlicedParcel)
        if end == "resume":
            assert (plan.state, plan.completed, plan.ceiling) == (RebuildState.COMPLETED, 150, 150)
        else:
            with pytest.raises(RebuildIncompleteError):
                await daemon.catch_up()
            await daemon.rebuild(SlicedParcel)
        dotnet_marten("ranges", conninfo, options, start="run", **common)
        async with store.query_session() as reader:
            parcels = {parcel.id: parcel.carriers for parcel in await reader.query(SlicedParcel).to_list()}
        assert parcels == {stream: ["a", "b"] for stream in streams}
