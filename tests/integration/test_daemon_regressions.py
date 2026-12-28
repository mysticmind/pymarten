"""What once went wrong in Marten's daemon."""

import asyncio
import itertools
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from pymarten import (
    Archived,
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentAlreadyExistsError,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventRange,
    EventSlice,
    MultiStreamProjection,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    Updated,
    applies,
    fields,
    projects,
)
from pymarten.events import daemon
from pymarten.events.daemon import ProjectionDaemon
from tests.database import MartenDatabases

INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))
SOON = timedelta(seconds=30)


class Opened(BaseModel):
    name: str


class Raised(BaseModel):
    amount: int


class Assigned(BaseModel):
    person: UUID


class Closed(BaseModel):
    pass


class Unrelated(BaseModel):
    pass


class Person(BaseModel):
    id: UUID
    name: str


class Account(BaseModel):
    id: UUID
    name: str
    total: int = 0


class Accounts(SingleStreamProjection[Account]):
    def create(self, event: Event[Opened]) -> Account:
        return Account(id=UUID(str(event.stream_id)), name=event.data.name)

    @applies
    def on_raised(self, event: Raised, account: Account) -> None:
        account.total += event.amount

    def should_delete(self, _: Closed) -> bool:
        return True


class Task(BaseModel, frozen=True):
    id: UUID
    person: str = ""


class Tasks(SingleStreamProjection[Task]):
    async def evolve_async(
        self, state: Task | None, identity: UUID, session: QuerySession, event: Event[Opened | Assigned]
    ) -> Task | None:
        match event.data:
            case Opened():
                return Task(id=identity)
            case Assigned(person=id_) if state is not None:
                person = await session.load(Person, id_)
                return state.model_copy(update={"person": person.name if person else "?"})
            case _:
                return state


class Name(BaseModel):
    id: UUID
    name: str


class Names(SingleStreamProjection[Name]):
    def create(self, event: Event[Opened]) -> Name:
        return Name(id=UUID(str(event.stream_id)), name=event.data.name.lower())


type OpenStore = Callable[..., Any]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(
            *projections: tuple[Any, ProjectionLifecycle],
            tenancy: TenancyStyle = TenancyStyle.SINGLE,
            stream_identity: StreamIdentity = StreamIdentity.GUID,
        ) -> DocumentStore:
            options = StoreOptions(
                auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy, stream_identity=stream_identity
            )
            store = DocumentStore(marten_databases.new(None), options)
            store.events.register(Opened, Raised, Assigned, Closed, Unrelated)
            for projection, lifecycle in projections:
                store.projections.add(projection, lifecycle)
            return await stack.enter_async_context(store)

        yield open_one


async def append(
    store: DocumentStore, *streams: tuple[UUID | str, Sequence[BaseModel]], tenant: str | None = None
) -> None:
    """In one transaction."""
    async with store.lightweight_session(tenant=tenant) as session:
        for stream, events in streams:
            session.events.append(stream, *events)
        await session.save_changes()


async def every[T: BaseModel](store: DocumentStore, model: type[T], tenant: str | None = None) -> dict[Any, T]:
    async with store.query_session(tenant=tenant) as session:
        return {document.id: document for document in await session.query(model).to_list()}  # type: ignore[attr-defined]


@pytest.mark.baseline(
    "DaemonTests.Bug_2201_out_of_order_exception_with_hard_deletes."
    "should_complete_projection_when_only_hard_deletes_exist_in_batch",
)
async def test_a_page_with_nothing_but_deletes(open_store: OpenStore) -> None:
    store = await open_store((Accounts(), ASYNC), tenancy=TenancyStyle.CONJOINED)
    streams = [uuid4() for _ in range(300)]
    async with store.projection_daemon(QUICK) as daemon:
        await append(store, *((stream, [Opened(name="x")]) for stream in streams), tenant="north")
        await store.wait_for_non_stale_projection_data(SOON)
        assert len(await every(store, Account, "north")) == 300
        await append(store, (streams[-1], [Closed()]), tenant="north")
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    assert await every(store, Account, "north") == {id_: Account(id=id_, name="x") for id_ in streams[:-1]}


@pytest.mark.baseline(
    "DaemonTests.Bug_4730_double_apply_with_out_of_order_stream."
    "control_stream_update_applied_exactly_once_despite_out_of_order_sibling",
)
async def test_a_stream_that_fails_does_not_make_others_count_twice(open_store: OpenStore) -> None:
    class Strict(Accounts):
        @applies
        @override
        def on_raised(self, event: Raised, account: Account) -> None:
            if event.amount < 0:
                raise ValueError("negative")
            account.total += event.amount

    store = await open_store((Strict(), ASYNC))
    good = [uuid4() for _ in range(4)]
    bad = uuid4()
    await append(
        store,
        (good[0], [Opened(name="a"), Raised(amount=5)]),
        (bad, [Opened(name="b"), Raised(amount=-1), Raised(amount=2)]),
        *((stream, [Opened(name="c"), Raised(amount=7)]) for stream in good[1:]),
    )
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        await append(store, *((stream, [Raised(amount=1)]) for stream in good))
        await store.wait_for_non_stale_projection_data(SOON)
        assert [str(parked.identity) for parked in await daemon.parked_identities()] == [str(bad)]
    accounts = await every(store, Account)
    assert [accounts[stream].total for stream in good] == [6, 8, 8, 8]
    assert bad not in accounts


@pytest.mark.baseline("DaemonTests.Bug_2074_recovering_from_errors.do_not_blow_up")
async def test_an_error_that_passes(open_store: OpenStore) -> None:
    attempts = itertools.count(1)

    class Issues(BaseModel):
        id: str
        count: int = 0

    class Counter(MultiStreamProjection[Issues]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Raised, lambda _: "all")

        @applies
        def on_raised(self, _: Raised, issues: Issues) -> None:
            if next(attempts) <= 2:
                raise ConnectionError("something it asks is away for a moment")
            issues.count += 1

    store = await open_store((Counter(), ASYNC))
    async with store.projection_daemon(QUICK):
        await append(store, (uuid4(), [Raised(amount=1)] * 1000))
        await store.wait_for_non_stale_projection_data(SOON)
    assert (await every(store, Issues))["all"].count == 1000


@pytest.mark.baseline(
    "DaemonTests.rebuild_regressions.do_not_blow_up",
    "DaemonTests.rebuild_regressions.Bug_2519_actually_finish_the_rebuild",
    "DaemonTests.rebuild_regressions.should_be_able_to_apply_an_update_batch_with_no_changes",
)
@pytest.mark.parametrize("events", [0, 5])
async def test_a_rebuild_without_anything_to_build(open_store: OpenStore, events: int) -> None:
    store = await open_store((Accounts(), ASYNC), (Names(), INLINE))
    await append(store, *((uuid4(), [Unrelated(), Unrelated()]) for _ in range(events)))
    daemon = store.projection_daemon(QUICK)
    await daemon.rebuild(Account)
    await daemon.rebuild_all()
    await daemon.catch_up()
    assert await every(store, Account) == {}
    progress = await store.progress_of(Accounts)
    assert progress is not None
    assert progress.sequence == events * 2
    # And it goes on from there.
    await append(store, (stream := uuid4(), [Opened(name="a")]))
    await daemon.catch_up()
    assert list(await every(store, Account)) == [stream]


@pytest.mark.baseline(
    "DaemonTests.rebuild_regressions.should_rebuild_all_documents",
    "DaemonTests.Bug_sequential_rebuilds_throws_internally.rebuild_throw_reproduction",
)
async def test_rebuilds_one_after_another(open_store: OpenStore, caplog: pytest.LogCaptureFixture) -> None:
    store = await open_store((Accounts(), ASYNC), (Names(), INLINE))
    streams = [uuid4() for _ in range(3)]
    await append(store, *((stream, [Opened(name="Ann"), *[Raised(amount=1)] * 500]) for stream in streams))
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        for _ in range(2):
            await daemon.rebuild(Name)
            await daemon.rebuild(Accounts)
        await store.wait_for_non_stale_projection_data(SOON)
    for _ in range(2):
        await store.projection_daemon(QUICK).rebuild(Name)
    assert await every(store, Name) == {stream: Name(id=stream, name="ann") for stream in streams}
    assert await every(store, Account) == {stream: Account(id=stream, name="Ann", total=500) for stream in streams}
    assert [record for record in caplog.records if record.levelno >= logging.WARNING] == []


@pytest.mark.baseline(
    "DaemonTests.async_projection_regressions.use_query_session_within_async_aggregation",
    "DaemonTests.async_projection_regressions.user_load_async_inside_apply_under_parallel_daemon_fanout",
)
async def test_an_aggregate_that_reads_other_documents(open_store: OpenStore) -> None:
    store = await open_store((Tasks(), ASYNC), tenancy=TenancyStyle.CONJOINED)
    people = {tenant: [Person(id=uuid4(), name=f"{tenant} {n}") for n in range(20)] for tenant in ("north", "south")}
    streams = {person.id: uuid4() for each in people.values() for person in each}
    for tenant, each in people.items():
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(*each)
            await session.save_changes()
        await append(
            store,
            *((streams[person.id], [Opened(name="x"), Assigned(person=person.id)]) for person in each),
            tenant=tenant,
        )
    # The other tenant's people are not found.
    await append(store, (lost := uuid4(), [Opened(name="y"), Assigned(person=people["south"][0].id)]), tenant="north")

    async def check() -> None:
        for tenant, each in people.items():
            tasks = await every(store, Task, tenant)
            assert {streams[person.id]: person.name for person in each}.items() <= {
                id_: task.person for id_, task in tasks.items()
            }.items()
        assert (await every(store, Task, "north"))[lost].person == "?"

    await store.projection_daemon(QUICK).catch_up()
    await check()
    await store.projection_daemon(QUICK).rebuild(Tasks)
    await check()


@pytest.mark.baseline("DaemonTests.Bug_2073_tenancy_problems.do_not_throw_tenancy_errors")
async def test_streams_with_string_ids_of_a_tenant(open_store: OpenStore) -> None:
    class Paper(BaseModel, frozen=True):
        id: str
        content: str

    class Papers(SingleStreamProjection[Paper]):
        def create(self, event: Event[Opened]) -> Paper:
            return Paper(id=str(event.stream_id), content=event.data.name)

        @applies
        def on_raised(self, event: Raised, paper: Paper) -> Paper:
            return paper.model_copy(update={"content": f"{paper.content} {event.amount}"})

    store = await open_store((Papers(), ASYNC), tenancy=TenancyStyle.CONJOINED, stream_identity=StreamIdentity.STRING)
    async with store.projection_daemon(QUICK) as daemon:
        for tenant in ("north", "south"):
            await append(store, ("a", [Opened(name=tenant), Raised(amount=1)]), tenant=tenant)
        await store.wait_for_non_stale_projection_data(SOON)
        assert (daemon.running, daemon.failures) == (["Paper"], {})
    for tenant in ("north", "south"):
        assert await every(store, Paper, tenant) == {"a": Paper(id="a", content=f"{tenant} 1")}


@pytest.mark.baseline(
    "DaemonTests.daemon_projection_regressions.owning_child_archives_stream_non_owning_child_is_a_noop",
    "DaemonTests.composite_single_pass_rebuild."
    "rebuild_composite_single_pass_writes_every_member_correctly_and_advances_only_the_composite_shard",
)
async def test_a_stream_that_only_one_part_of_a_composite_knows(open_store: OpenStore) -> None:
    class Sum(BaseModel):
        id: UUID
        amount: int

    class Sums(SingleStreamProjection[Sum]):
        def create(self, event: Event[Raised]) -> Sum:
            return Sum(id=UUID(str(event.stream_id)), amount=event.data.amount)

    store = await open_store()
    composite = store.projections.composite("Both")
    composite.add(Names())
    composite.add(Sums())
    archived, other = uuid4(), uuid4()
    await append(store, (archived, [Opened(name="a"), Archived(reason="done")]), (other, [Raised(amount=3)]))
    daemon = store.projection_daemon(QUICK)
    # As in .NET, a rebuild leaves out the events of archived streams, unless the projection asks for them.
    for expected in ({archived: Name(id=archived, name="a")}, {}):
        await daemon.catch_up()
        assert await every(store, Name) == expected
        assert await every(store, Sum) == {other: Sum(id=other, amount=3)}
        async with store.query_session() as session:
            states = [await session.events.fetch_stream_state(stream) for stream in (archived, other)]
        assert [state.is_archived for state in states if state] == [True, False]
        await daemon.rebuild("Both")


class Mail(BaseModel):
    id: UUID
    text: str


@pytest.mark.baseline(
    "DaemonTests.async_projection_regressions.queries_inside_apply_under_parallel_daemon_fanout",
    "DaemonTests.event_projections_end_to_end_ihost.run_simultaneously",
)
async def test_an_event_projection_that_queries(open_store: OpenStore) -> None:
    class Mails(EventProjection):
        @projects
        async def on_assigned(self, event: Event[Assigned], session: DocumentSession) -> None:
            people = await session.query(Person).to_list()
            session.store(*[Mail(id=event.id, text=person.name) for person in people if person.id == event.data.person])

    store = await open_store((Mails(), ASYNC), (Tasks(), ASYNC), (Names(), ASYNC))
    people = [Person(id=uuid4(), name=f"person {n}") for n in range(30)]
    async with store.lightweight_session() as session:
        session.store(*people)
        await session.save_changes()
    async with store.projection_daemon(QUICK):
        for person in people:
            await append(store, (uuid4(), [Opened(name="x"), Assigned(person=person.id)]))
        await store.wait_for_non_stale_projection_data(SOON)
    names = sorted(person.name for person in people)
    assert sorted(mail.text for mail in (await every(store, Mail)).values()) == names
    assert sorted(task.person for task in (await every(store, Task)).values()) == names
    assert len(await every(store, Name)) == 30


@pytest.mark.baseline(
    "DaemonTests.side_effects_in_aggregations.add_events_single_stream_guid_identifier",
    "DaemonTests.side_effects_in_aggregations.add_events_single_stream_guid_identifier_when_starting_a_stream",
    "DaemonTests.side_effects_in_aggregations.add_events_single_stream_string_identifier",
    "DaemonTests.side_effects_in_aggregations.add_events_single_stream_string_identifier_when_starting_a_stream",
)
@pytest.mark.parametrize("identity", list(StreamIdentity))
@pytest.mark.parametrize("first", [3, 5])
async def test_a_side_effect_continues_the_stream(open_store: OpenStore, identity: StreamIdentity, first: int) -> None:
    guids = identity is StreamIdentity.GUID
    id_type: Any = UUID if guids else str

    class Meter(BaseModel):
        id: id_type
        version: int = 0
        steps: int = 0
        alarms: int = 0

    class Meters(SingleStreamProjection[Meter]):
        @applies
        def on_unrelated(self, _: Unrelated, meter: Meter) -> None:
            meter.steps += 1

        @applies
        def on_raised(self, _: Raised, meter: Meter) -> None:
            meter.alarms += 1

        async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Meter], /) -> None:
            if changes.snapshot and changes.snapshot.steps % 5 == 0 and changes.snapshot.alarms == 0:
                changes.append_event(Raised(amount=1))

    store = await open_store((Meters(), ASYNC), stream_identity=identity)
    stream = uuid4() if guids else "meter"
    daemon = store.projection_daemon(QUICK)

    async def settle() -> None:
        await daemon.catch_up()
        await daemon.catch_up()  # The first time appended an event.

    await append(store, (stream, [Unrelated()] * first))
    await settle()
    done = Meter(id=stream, version=6, steps=5, alarms=1)
    assert await every(store, Meter) == {stream: done if first == 5 else Meter(id=stream, version=3, steps=3)}
    if first == 3:
        await append(store, (stream, [Unrelated()] * 2))
        await settle()
    assert await every(store, Meter) == {stream: done}
    async with store.query_session() as session:
        state = await session.events.fetch_stream_state(stream)
        assert state is not None
        assert state.version == 6


# Only streams of one type


class Sum(BaseModel):
    id: UUID
    total: int = 0


class Sums(SingleStreamProjection[Sum]):
    stream_type = Account

    @applies
    def on_raised(self, event: Raised, total: Sum) -> None:
        total.total += event.amount


class Bucket(BaseModel):
    id: int
    total: int = 0


class Buckets(MultiStreamProjection[Bucket]):
    stream_type = Account

    def __init__(self) -> None:
        super().__init__()
        self.identity(Raised, lambda event: event.amount % 2)
        self.use_slice_index()

    @applies
    def on_raised(self, event: Raised, bucket: Bucket) -> None:
        bucket.total += event.amount


class Notes(EventProjection):
    stream_type = Account

    @projects
    def on_raised(self, event: Event[Raised]) -> Mail:
        return Mail(id=event.id, text=str(event.data.amount))


@pytest.mark.baseline(
    "DaemonTests.fetching_events.filter_on_aggregate_type_name_if_exists",
    "DaemonTests.fetching_events.simple_fetch_with_guid_identifiers",
)
@pytest.mark.parametrize("tenancy", list(TenancyStyle))
async def test_only_streams_of_one_type(open_store: OpenStore, tenancy: TenancyStyle) -> None:
    store = await open_store((Sums(), ASYNC), (Buckets(), ASYNC), (Notes(), ASYNC), tenancy=tenancy)
    tenants = ["north", "south"] if tenancy is TenancyStyle.CONJOINED else [None]
    stream, other, untyped = uuid4(), uuid4(), uuid4()
    for tenant in tenants:
        async with store.lightweight_session(tenant=tenant) as session:
            # The same ids, but in another tenant they are streams of other types.
            kinds: list[Any] = [Account, Name] if tenant != "south" else [Name, Account]
            session.events.start_stream(stream, Raised(amount=1), Raised(amount=2), aggregate=kinds[0])
            session.events.start_stream(other, Raised(amount=10), Raised(amount=21), aggregate=kinds[1])
            session.events.start_stream(untyped, Raised(amount=100))
            await session.save_changes()

    async def check() -> None:
        for tenant in tenants:
            own, total, buckets = (stream, 3, {1: 1, 0: 2}) if tenant != "south" else (other, 31, {0: 10, 1: 21})
            assert await every(store, Sum, tenant) == {own: Sum(id=own, total=total)}
            assert {key: each.total for key, each in (await every(store, Bucket, tenant)).items()} == buckets
            assert len(await every(store, Mail, tenant)) == 2
            async with store.query_session(tenant=tenant) as session:
                for key, amount in buckets.items():
                    found = await session.events.fetch_document_events(Bucket, key)
                    assert [event.data.amount for event in found.events] == [amount]
                for id_ in (stream, other, untyped):
                    found = await session.events.fetch_document_events(Sum, id_)
                    assert len(found.events) == (2 if id_ == own else 0)

    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()
    await check()
    for tenant in tenants:
        where = {} if tenant is None else {"tenant": tenant}
        for id_ in (stream, other, untyped):
            await daemon.rebuild_identity(Sum, id_, **where)
        for key in (0, 1):
            await daemon.rebuild_identity(Bucket, key, **where)
            await daemon.rebuild_identity_by_scan(Bucket, key, **where)
    await check()
    await daemon.rebuild_all()
    await check()


async def test_a_stream_type_is_for_the_daemon(open_store: OpenStore) -> None:
    store = await open_store()
    for projection, lifecycle in ((Sums(), INLINE), (Sums(), ProjectionLifecycle.LIVE), (Notes(), INLINE)):
        with pytest.raises(ConfigurationError, match="must be async, because it has a stream_type"):
            store.projections.add(projection, lifecycle)
    with pytest.raises(ConfigurationError, match="cannot be a part of Both"):
        store.projections.composite("Both").add(Sums())


# Event projections in a composite one


class Invoiced(BaseModel):
    customer: str
    amounts: list[int]


class Corrected(BaseModel):
    amounts: list[int]


class Flagged(BaseModel):
    customer: str
    flag: str


class Invoice(BaseModel):
    id: UUID
    customer: str = ""
    amounts: list[int] = []

    @applies
    def on_invoiced(self, event: Invoiced) -> None:
        self.customer, self.amounts = event.customer, event.amounts

    @applies
    def on_corrected(self, event: Corrected) -> None:
        self.amounts = event.amounts


class Line(BaseModel):
    id: UUID
    invoice_id: UUID
    customer: str
    amount: int
    flag: str | None = None


class Lines(EventProjection):
    @override
    def teardown_documents(self) -> list[type[BaseModel]]:
        return [Line]

    @projects
    def on_invoice(self, event: Updated[Invoice], session: DocumentSession) -> None:
        invoice = event.entity
        session.delete_where(Line, fields(Line).invoice_id == invoice.id)
        session.store(
            *(Line(id=uuid4(), invoice_id=invoice.id, customer=invoice.customer, amount=n) for n in invoice.amounts)
        )

    @projects
    def on_flagged(self, event: Flagged, session: DocumentSession) -> None:
        line = fields(Line)
        session.patch_where(Line, line.customer == event.customer).set(line.flag, event.flag)


class Audits(EventProjection):
    @projects
    def on_invoiced(self, event: Event[Invoiced]) -> Mail:
        return Mail(id=UUID(str(event.stream_id)), text=event.data.customer)


@pytest.mark.baseline(
    "DaemonTests.event_projection_members_write_into_the_shared_batch."
    "a_stage_two_event_projection_writes_rows_from_the_upstream_snapshot",
    "DaemonTests.event_projection_members_write_into_the_shared_batch.a_stage_two_event_projection_patch_is_applied",
    "DaemonTests.Bug_5175_composite_member_teardown.every_member_reports_its_own_teardown_rules",
    "DaemonTests.Bug_5175_composite_member_teardown.rebuilding_deletes_every_members_documents_first",
    "DaemonTests.Bug_6471_bare_projection_published_types.the_member_reports_what_it_publishes",
    "DaemonTests.Bug_6471_bare_projection_published_types.a_rebuild_does_not_count_the_events_twice",
)
@pytest.mark.parametrize("columns", [(), ("invoice_id", "customer")])
async def test_an_event_projection_in_a_later_stage(open_store: OpenStore, columns: tuple[str, ...]) -> None:
    store = await open_store()
    store.documents.register(Line, duplicated=columns)
    composite = store.projections.composite("Invoicing")
    composite.snapshot(Invoice)
    composite.add(Lines(), stage=2)
    daemon = store.projection_daemon(QUICK)
    acme = uuid4()

    async def lines() -> list[tuple[int, str | None]]:
        return sorted((line.amount, line.flag) for line in (await every(store, Line)).values())

    await append(
        store,
        (acme, [Invoiced(customer="Acme", amounts=[10, 20])]),
        (uuid4(), [Invoiced(customer="Other", amounts=[30])]),
    )
    await daemon.catch_up()
    assert await lines() == [(10, None), (20, None), (30, None)]
    await append(store, (acme, [Corrected(amounts=[5])]))
    await daemon.catch_up()
    assert await lines() == [(5, None), (30, None)]
    await append(store, (uuid4(), [Flagged(customer="Acme", flag="overdue")]))
    await daemon.catch_up()
    assert await lines() == [(5, "overdue"), (30, None)]
    for _ in range(2):
        await daemon.rebuild("Invoicing")
        assert await lines() == [(5, "overdue"), (30, None)]


@pytest.mark.baseline(
    "DaemonTests.event_projection_members_write_into_the_shared_batch.a_stage_after_an_event_projection_still_writes",
)
async def test_a_stage_after_an_event_projection(open_store: OpenStore) -> None:
    store = await open_store()
    composite = store.projections.composite("Invoicing")
    composite.add(Audits())
    composite.snapshot(Invoice, stage=2)
    await append(store, (stream := uuid4(), [Invoiced(customer="Acme", amounts=[10])]))
    await store.projection_daemon(QUICK).catch_up()
    assert await every(store, Mail) == {stream: Mail(id=stream, text="Acme")}
    assert await every(store, Invoice) == {stream: Invoice(id=stream, customer="Acme", amounts=[10])}


@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
@pytest.mark.parametrize("by_evolve", [False, True])
async def test_numbers_that_look_like_no_id(
    open_store: OpenStore, lifecycle: ProjectionLifecycle, *, by_evolve: bool
) -> None:
    """A session gives a document with the id 0 or less the next number, which is that of another one here."""

    class Level(BaseModel):
        id: int = 0
        seen: int = 0

    class Evolving(MultiStreamProjection[Level]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Raised, lambda event: event.amount)

        @override
        def evolve(self, state: Level | None, _: int, event: Event[Raised]) -> Level:
            return Level(seen=state.seen + 1 if state else 1)  # Without the id.

    class Applying(MultiStreamProjection[Level]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Raised, lambda event: event.amount)

        @applies
        def on_raised(self, _: Raised, state: Level) -> Level:
            return Level(seen=state.seen + 1)

    store = await open_store((Evolving() if by_evolve else Applying(), lifecycle))
    for _ in range(2):
        await append(store, (uuid4(), [Raised(amount=n) for n in (-1, 0, 1, 2)]))
        await store.projection_daemon(QUICK).catch_up()
    assert {id_: level.seen for id_, level in (await every(store, Level)).items()} == dict.fromkeys((-1, 0, 1, 2), 2)


# What the daemon notes


@pytest.mark.baseline(
    "DaemonTests.daemon_progress_regressions.last_updated_advances_as_a_projection_shard_processes_more_events",
    "DaemonTests.daemon_progress_regressions."
    "deliberate_write_after_shutdown_is_not_clobbered_by_a_late_stopped_heartbeat",
)
async def test_nothing_is_noted_once_the_daemon_has_stopped(open_store: OpenStore) -> None:
    store = await open_store((Names(), ASYNC))
    updated = "select last_updated, agent_status from mt_event_progression where name = 'Name:All'"
    options = replace(QUICK, status_heartbeat=timedelta(milliseconds=20))
    async with await psycopg.AsyncConnection.connect(store._conninfo, autocommit=True) as connection:
        times = []
        async with store.projection_daemon(options):
            for _ in range(2):
                await append(store, (uuid4(), [Opened(name="a")]))
                await store.wait_for_non_stale_projection_data(SOON)
                times += await (await connection.execute(updated)).fetchall()
        assert times[0][0] < times[1][0]
        await connection.execute("update mt_event_progression set agent_status = 'Deliberate'")
        [before] = await (await connection.execute(updated)).fetchall()
        await asyncio.sleep(0.3)
        assert await (await connection.execute(updated)).fetchall() == [before]


@pytest.mark.baseline(
    "DaemonTests.daemon_progress_regressions.a_duplicate_key_on_a_document_table_still_pauses_the_shard",
    "DaemonTests.daemon_batch_regressions.should_catch_apply_event_exceptions",
    "DaemonTests.daemon_batch_regressions.should_catch_marten_command_exceptions",
)
@pytest.mark.parametrize("fails", ["in the code", "in the database"])
async def test_what_cannot_be_applied(open_store: OpenStore, fails: str) -> None:
    class Copies(EventProjection):
        @projects
        def on_opened(self, event: Event[Opened], session: DocumentSession) -> None:
            if fails == "in the code":
                raise ValueError("cannot be copied")
            session.insert(Mail(id=UUID(str(event.stream_id)), text=event.data.name))

    store = await open_store((Copies(), ASYNC))
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.store(Mail(id=stream, text="already here"))
        session.events.append(stream, Opened(name="a"))
        await session.save_changes()
    error: type[Exception] = ValueError if fails == "in the code" else DocumentAlreadyExistsError
    with pytest.raises(error):
        await store.projection_daemon(QUICK).catch_up()

    async with store.projection_daemon(QUICK) as daemon:
        async with asyncio.timeout(20):
            while (progress := await store.progress_of(Copies)) is None or progress.status != "Paused":  # noqa: ASYNC110
                await asyncio.sleep(0.02)
        assert progress.sequence == 0
        assert [type(failure) for failure in daemon.failures.values()] == [error]
        async with store.lightweight_session() as session:
            session.delete(Mail, stream)
            await session.save_changes()
        if fails == "in the database":  # It goes on by itself once the cause is gone.
            await store.wait_for_non_stale_projection_data(SOON)
            assert await every(store, Mail) == {stream: Mail(id=stream, text="a")}


@pytest.mark.baseline(
    "DaemonTests.build_aggregate_multiple_projections."
    "rebuild_with_gaps_in_sequence_from_initial_position_before_high_water_is_started",
    "DaemonTests.build_aggregate_multiple_projections."
    "rebuild_with_gaps_in_sequence_from_initial_position_after_high_water_is_started",
)
@pytest.mark.parametrize("running", [True, False])
async def test_a_rebuild_with_gaps_from_the_start(open_store: OpenStore, *, running: bool) -> None:
    store = await open_store((Accounts(), ASYNC), (Names(), ASYNC))
    streams = [uuid4() for _ in range(10)]
    await append(store, *((stream, [Opened(name="A"), Raised(amount=n)]) for n, stream in enumerate(streams)))
    async with await psycopg.AsyncConnection.connect(store._conninfo, autocommit=True) as connection:
        await connection.execute("delete from mt_events where seq_id in (1, 2, 3, 4, 9, 10, 20)")
    left = {stream: n for n, stream in enumerate(streams) if n not in (0, 1, 4)}
    quick = replace(QUICK, stale_gap_after=timedelta(milliseconds=200))
    async with AsyncExitStack[Any]() as stack:
        daemon = store.projection_daemon(quick)
        if running:
            await stack.enter_async_context(daemon)
            await store.wait_for_non_stale_projection_data(SOON)
        await daemon.rebuild(Accounts)
        await daemon.rebuild(Names)
    await daemon.catch_up()
    totals = {id_: account.total for id_, account in (await every(store, Account)).items()}
    assert totals == left | {streams[9]: 0}
    assert set(await every(store, Name)) == set(left)


# Rare events


@pytest.fixture
def slow_loads(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, int]]:
    """Loading takes as long as in a store with thousands of times as many events. Returns the ranges loaded."""
    ranges = list[tuple[int, int]]()
    load = ProjectionDaemon._load

    async def note(*args: Any, **settings: Any) -> EventRange:  # noqa: ANN401
        page = await load(*args, **settings)
        ranges.append((page.sequence_floor, page.sequence_ceiling))
        return page

    slowly = "\nwhere (select pg_sleep(least(%(up_to)s - %(after)s, 10000) * 0.0006) is not null) and "
    monkeypatch.setattr(daemon, "_LOAD", daemon._LOAD.replace("\nwhere ", slowly))
    monkeypatch.setattr(ProjectionDaemon, "_load", note)
    return ranges


@pytest.mark.baseline(
    "DaemonTests.event_loader_regressions.bare_statement_timeout_is_still_recognized",
    "DaemonTests.skip_ahead_regressions.skipping_ahead_still_returns_the_matching_events",
    "DaemonTests.skip_ahead_regressions.window_step_ceiling_never_exceeds_the_window_it_scanned",
    "DaemonTests.skip_ahead_regressions.the_next_pass_picks_up_the_events_above_the_first_window",
    "DaemonTests.skip_ahead_regressions.exhausting_the_whole_range_still_reports_the_high_water_mark",
    "DaemonTests.skip_ahead_regressions.page_floor_is_the_requested_floor",
    "DaemonTests.skip_ahead_regressions.a_page_with_no_match_at_all_also_reports_the_requested_floor",
)
@pytest.mark.parametrize("way", ["catch up", "rebuild", "background"])
async def test_rare_events_among_too_many(
    marten_databases: MartenDatabases, slow_loads: list[tuple[int, int]], way: str
) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    store = DocumentStore(make_conninfo(conninfo, options="-c statement_timeout=1000"), options)
    store.projections.add(Names(), ASYNC)
    async with store:
        store.events.register(Unrelated)
        first, last = uuid4(), uuid4()
        await append(
            store, (first, [Opened(name="first")]), (uuid4(), [Unrelated()] * 2997), (last, [Opened(name="l")])
        )
        projections = store.projection_daemon(replace(QUICK, batch_size=100))
        if way == "background":
            async with projections:
                await store.wait_for_non_stale_projection_data(SOON)
        else:
            await (projections.catch_up() if way == "catch up" else projections.rebuild(Names))
        assert set(await every(store, Name)) == {first, last}
        # Nothing is left out or repeated, and each page says how far it has looked.
        assert slow_loads == [(start, min(start + 299, 2999)) for start in range(0, 2999, 299)]
        progress = await store.progress_of(Names)
        assert progress is not None
        assert progress.sequence == 2999


@pytest.mark.baseline("DaemonTests.event_loader_regressions.unrelated_exception_is_not_a_timeout")
@pytest.mark.parametrize("error", [psycopg.errors.QueryCanceled, psycopg.errors.InsufficientPrivilege])
async def test_other_reasons_not_to_load(
    open_store: OpenStore, monkeypatch: pytest.MonkeyPatch, error: type[psycopg.Error]
) -> None:
    """Such as when even the smallest page takes too long."""
    store = await open_store((Names(), ASYNC))
    await append(store, (uuid4(), [Opened(name="a")] * 20))
    code = "query_canceled" if error is psycopg.errors.QueryCanceled else "insufficient_privilege"
    async with await psycopg.AsyncConnection.connect(store._conninfo, autocommit=True) as connection:
        await connection.execute(
            "create function refuse(bigint) returns boolean language plpgsql as"
            f" $$ begin raise exception 'no' using errcode = '{code}'; end $$".encode()
        )
    monkeypatch.setattr(daemon, "_LOAD", daemon._LOAD.replace("\nwhere ", "\nwhere refuse(e.seq_id) and "))
    with pytest.raises(error):
        await store.projection_daemon(replace(QUICK, batch_size=5)).catch_up()
