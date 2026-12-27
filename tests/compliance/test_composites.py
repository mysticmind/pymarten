"""Ports ``CompositeProjectionCompliance``, and tests what later stages see."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel
from sqlalchemy import Column, Integer, MetaData, Table, Uuid

from pymarten import (
    AutoCreate,
    CompositeProjection,
    ConfigurationError,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    FlatTableProjection,
    MultiStreamProjection,
    ProjectionDeleted,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    Updated,
    applies,
    projects,
)
from tests.database import MartenDatabases

SUITE = "CompositeProjectionCompliance"
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))


class CompositeCounted(BaseModel):
    amount: int


class Closed(BaseModel):
    pass


class Tally(BaseModel):
    id: UUID
    total: int = 0
    event_count: int = 0

    @applies
    def on_counted(self, event: CompositeCounted) -> None:
        if event.amount < 0:
            raise ValueError("negative")
        self.total += event.amount
        self.event_count += 1

    def should_delete(self, _: Closed) -> bool:
        return True


class CompositeFirstStageTally(Tally):
    pass


class CompositeSecondStageTally(Tally):
    pass


First = CompositeFirstStageTally


class Overview(BaseModel):
    id: str
    version: int = 0
    totals: dict[str, int] = {}
    log: list[str] = []


class Overviews(MultiStreamProjection[Overview]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(CompositeCounted, lambda _: "all")
        self.identity(Updated[First], lambda _: "all")
        self.identity(ProjectionDeleted[First], lambda _: "all")

    @applies
    def on_counted(self, event: CompositeCounted, overview: Overview) -> None:
        overview.log.append(f"counted {event.amount}")

    @applies
    def on_updated(self, event: Event[Updated[First]], overview: Overview) -> None:
        tally = event.data.entity
        overview.totals[str(tally.id)] = tally.total
        overview.log.append(f"updated {tally.total}")
        assert (event.sequence, event.version) == (0, 0)
        tally.total = -1  # nobody else sees this

    @applies
    def on_deleted(self, event: ProjectionDeleted[First], overview: Overview) -> None:
        del overview.totals[str(event.identity)]
        overview.log.append("deleted")


class Seen(BaseModel):
    id: UUID
    total: int
    stored_total: int


class Watcher(EventProjection):
    @projects
    async def on_updated(self, event: Updated[First], session: DocumentSession) -> Seen:
        # Unlike in .NET, what earlier stages wrote can also be read.
        stored = await session.load(First, event.entity.id)
        assert stored is not None
        return Seen(id=event.entity.id, total=event.entity.total, stored_total=stored.total)


class Totals(FlatTableProjection):
    table = Table("totals", MetaData(), Column("id", Uuid, primary_key=True), Column("total", Integer))

    def __init__(self) -> None:
        super().__init__()
        self.project(Updated[First], key=lambda event: event.entity.id).map("total", lambda event: event.entity.total)
        self.delete(ProjectionDeleted[First], key="identity")


type NewStore = Callable[..., Any]


@pytest.fixture
async def new_store(marten_databases: MartenDatabases) -> AsyncIterator[NewStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            conninfo: str | None = None, tenancy: TenancyStyle = TenancyStyle.SINGLE
        ) -> tuple[DocumentStore, str]:
            options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, tenancy=tenancy)
            conninfo = conninfo or marten_databases.new(options)
            return await stack.enter_async_context(DocumentStore(conninfo, options)), conninfo

        yield create


def compose(store: DocumentStore) -> CompositeProjection:
    composite = store.projections.composite("ComplianceComposite")
    composite.add(Overviews(), stage=2)  # The order in which they are added does not matter.
    composite.snapshot(First)
    composite.snapshot(CompositeSecondStageTally, stage=2)
    composite.add(Watcher(), stage=2)
    composite.add(Totals(), stage=3)
    return composite


async def append(store: DocumentStore, stream: UUID, *events: BaseModel | int, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(
            stream, *[CompositeCounted(amount=event) if isinstance(event, int) else event for event in events]
        )
        await session.save_changes()


async def every[T: BaseModel](store: DocumentStore, model: type[T], tenant: str | None = None) -> dict[Any, T]:
    async with store.query_session(tenant=tenant) as session:
        return {document.id: document for document in await session.query(model).to_list()}  # type: ignore[attr-defined]


async def progress(store: DocumentStore) -> dict[str, int]:
    rows = await store.projection_progress()
    return {row.name.removesuffix(":All"): row.sequence for row in rows if row.name.endswith(":All")}


MEMBERS = ["ComplianceComposite", "CompositeFirstStageTally", "CompositeSecondStageTally", "Overview", "Totals"]


def fetch(conninfo: str, query: str) -> list[Any]:
    with psycopg.connect(conninfo) as connection:
        return connection.execute(query.encode()).fetchall()


@pytest.mark.compliance(
    f"{SUITE}.every_stage_materializes_from_one_async_pass",
    f"{SUITE}.rebuilding_the_composite_tears_members_down_rather_than_replaying_over_them",
    f"{SUITE}.a_composite_presents_itself_as_exactly_one_shard",
)
async def test_all_stages_run_together(new_store: NewStore) -> None:
    store, conninfo = await new_store()
    compose(store)
    assert len(store.projections.asynchronous) == 1
    stream, other = uuid4(), uuid4()
    await append(store, stream, 1, 2, 4)
    await append(store, other, 5)
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}

    async def check() -> None:
        for model in (First, CompositeSecondStageTally):
            tallies = await every(store, model)
            assert {id_: (each.total, each.event_count) for id_, each in tallies.items()} == {
                stream: (7, 3),
                other: (5, 1),
            }
        assert await progress(store) == dict.fromkeys([*MEMBERS, "Watcher"], 4)
        seen = await every(store, Seen)
        assert seen[stream] == Seen(id=stream, total=7, stored_total=7)
        assert dict(fetch(conninfo, "select id, total from totals")) == {stream: 7, other: 5}
        overview = (await every(store, Overview))["all"]
        assert overview.totals == {str(stream): 7, str(other): 5}
        assert overview.log == ["updated 7", "updated 5", "counted 1", "counted 2", "counted 4", "counted 5"]
        assert overview.version == 4

    await check()
    await store.projection_daemon(QUICK).rebuild("ComplianceComposite")
    await check()

    await append(store, stream, Closed())
    await append(store, uuid4(), Closed())  # Nothing to delete, so nobody hears of it.
    await append(store, other, 1)
    await store.projection_daemon(QUICK).catch_up()
    assert list(await every(store, First)) == [other]
    assert dict(fetch(conninfo, "select id, total from totals")) == {other: 6}
    overview = (await every(store, Overview))["all"]
    assert overview.totals == {str(other): 6}
    assert sorted(overview.log[6:8]) == ["deleted", "updated 6"]
    assert overview.log[8:] == ["counted 1"]


async def test_a_part_that_fails(new_store: NewStore) -> None:
    """The others wait for it, because they may depend on it."""
    store, _ = await new_store()
    compose(store)
    stream, other = uuid4(), uuid4()
    await append(store, stream, 1)
    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()
    await append(store, stream, 2, -1)
    await append(store, other, 3)
    with pytest.raises(ValueError, match="negative"):
        await daemon.catch_up()
    assert await daemon.parked_identities() == []
    assert set((await progress(store)).values()) == {1}
    assert list(await every(store, First)) == [stream]


async def test_tenants(new_store: NewStore) -> None:
    store, _ = await new_store(tenancy=TenancyStyle.CONJOINED)
    composite = store.projections.composite("ComplianceComposite")
    composite.snapshot(First)
    composite.add(Overviews(), stage=2)
    stream = uuid4()
    await append(store, stream, 1, tenant="red")
    await append(store, stream, 2, tenant="blue")
    await store.projection_daemon(QUICK).catch_up()
    for tenant, total in (("red", 1), ("blue", 2)):
        overview = (await every(store, Overview, tenant))["all"]
        assert overview.log == [f"updated {total}", f"counted {total}"]


async def test_parts_with_a_different_past(new_store: NewStore) -> None:
    """They would repeat events, or miss some."""
    store, conninfo = await new_store()
    store.projections.snapshot(First, SnapshotLifecycle.ASYNC)
    stream = uuid4()
    await append(store, stream, 1)
    await store.projection_daemon(QUICK).catch_up()

    store, _ = await new_store(conninfo)
    composite = store.projections.composite("ComplianceComposite")
    composite.snapshot(First)
    daemon = store.projection_daemon(QUICK)
    with pytest.raises(ConfigurationError, match="rebuild ComplianceComposite"):
        await daemon.catch_up()
    await daemon.rebuild("ComplianceComposite")
    await daemon.catch_up()

    composite.snapshot(CompositeSecondStageTally)
    with pytest.raises(ConfigurationError, match="CompositeSecondStageTally:All did not run as a part"):
        await daemon.catch_up()
    await daemon.rebuild("ComplianceComposite")
    await append(store, stream, 2)
    await daemon.catch_up()
    assert (await every(store, CompositeSecondStageTally))[stream].total == 3
    async with store.query_session() as session:
        latest = await session.events.fetch_latest(First, stream)
    assert latest is not None
    assert latest.total == 3


async def test_mistakes(new_store: NewStore) -> None:
    store, _ = await new_store()
    composite = compose(store)
    with pytest.raises(ConfigurationError, match="already a projection called"):
        store.projections.composite("ComplianceComposite")
    with pytest.raises(ConfigurationError, match="already has a projection"):
        composite.snapshot(First)
    for part in (First, "Overview", Overviews, Totals):
        with pytest.raises(ConfigurationError, match="part of ComplianceComposite; name that instead"):
            await store.projection_daemon(QUICK).rebuild(part)
    with pytest.raises(ConfigurationError, match="only exists within a composite"):
        await append(store, uuid4(), Updated[Seen](entity=Seen(id=uuid4(), total=1, stored_total=1)))

    class Single(SingleStreamProjection[Tally]):
        @applies
        def on_updated(self, event: Updated[First], tally: Tally) -> None: ...

    empty, _ = await new_store()
    with pytest.raises(ConfigurationError, match="cannot receive"):
        empty.projections.add(Overviews(), ProjectionLifecycle.ASYNC)
    composite = empty.projections.composite("Empty")
    with pytest.raises(ConfigurationError, match="cannot receive"):
        composite.add(Overviews())
    with pytest.raises(ConfigurationError, match="cannot receive"):
        composite.add(Single(), stage=2)
    with pytest.raises(ConfigurationError, match="has no projections"):
        await empty.projection_daemon(QUICK).catch_up()
