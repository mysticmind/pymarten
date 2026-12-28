"""Aggregates of many shapes: typed ids, base classes, frozen models, repositories, and all ways to act on them."""

from collections.abc import Sequence
from decimal import Decimal
from typing import Any, ClassVar, Self
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, RootModel

from pymarten import (
    ActionType,
    AutoCreate,
    Concurrency,
    DocumentStore,
    Event,
    FlatTableProjection,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
    applies,
    fields,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
CUSTOM = f"{EVENTS}.custom_projection_end_to_end"
TYPED = f"{EVENTS}.using_guid_based_strong_typed_id_for_aggregate_identity"
NAMED = f"{EVENTS}.using_string_based_strong_typed_id_for_aggregate_identity"
ABSTRACT = f"{EVENTS}.using_non_concrete_types_in_projections"
REPOSITORY = f"{EVENTS}.ScenarioAggregateAndRepository"
SHARED = f"{EVENTS}.aggregation_shared_store_regressions"
FROZEN = f"{EVENTS}.record_snapshot_with_static_apply"
BASES = f"{EVENTS}.inline_aggregation_with_base_view_class"
OPTIONS = f"{EVENTS}.projection_option_samples"
GLOBAL = f"{EVENTS}.global_document_projection"
SWITCHES = f"{EVENTS}.using_custom_aggregate_with_soft_deletes_and_update_only_events"
MAPPINGS = f"{EVENTS}.aggregates_should_be_registered_as_document_mappings_automatically"


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"shapes_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


async def append(store: DocumentStore, stream_id: StreamId, *events: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


LIFECYCLES = [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC, ProjectionLifecycle.LIVE]


class Created(BaseModel):
    pass


class Verified(BaseModel):
    pass


class Canceled(BaseModel):
    pass


class PaymentId(RootModel[UUID], frozen=True):
    pass


class PaymentName(RootModel[str], frozen=True):
    pass


class _Payment(BaseModel):
    state: str = ""

    @applies
    def on_created(self, _: Created) -> None:
        self.state = "created"

    @applies
    def on_verified(self, _: Verified) -> None:
        self.state = "verified"

    @applies
    def on_canceled(self, _: Canceled) -> None:
        self.state = "canceled"


class Payment(_Payment):
    id: PaymentId


class NamedPayment(_Payment):
    id: PaymentName


@pytest.mark.baseline(
    *(
        f"{suite}.{name}"
        for suite in (TYPED, NAMED)
        for name in (
            "can_utilize_strong_typed_id_in_aggregate_stream",
            "can_utilize_strong_typed_id_in_with_inline_aggregations",
            "can_utilize_strong_typed_id_with_async_aggregation",
            "use_fetch_for_writing",
        )
    ),
    f"{EVENTS}.fetch_for_writing_regressions"
    ".project_latest_on_an_inline_strong_typed_id_aggregate_stores_the_committed_count",
    f"{EVENTS}.project_latest_for_commit_tests.strong_typed_id_aggregate",
)
@pytest.mark.parametrize("identity", StreamIdentity)
@pytest.mark.parametrize("lifecycle", LIFECYCLES)
async def test_typed_ids(conninfo: str, identity: StreamIdentity, lifecycle: ProjectionLifecycle) -> None:
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        plain = uuid4() if identity is StreamIdentity.GUID else "payment"
        model: Any = Payment if isinstance(plain, UUID) else NamedPayment
        payment_id: Any = PaymentId(plain) if isinstance(plain, UUID) else PaymentName(plain)
        if lifecycle is not ProjectionLifecycle.LIVE:
            store.projections.snapshot(model, SnapshotLifecycle[lifecycle.name])
        await append(store, plain, Created(), Verified())

        async def stored() -> Any:  # noqa: ANN401
            if lifecycle is ProjectionLifecycle.ASYNC:
                await store.projection_daemon().catch_up()
            async with store.query_session() as query:
                return await query.load(model, payment_id)

        expected = model(id=payment_id, state="verified")
        if lifecycle is not ProjectionLifecycle.LIVE:
            assert await stored() == expected
        async with store.lightweight_session() as session:
            assert await session.events.aggregate_stream(model, plain) == expected
            stream = await session.events.fetch_for_writing(model, plain)
            assert stream.aggregate == expected
            stream.append(Canceled())
            canceled = model(id=payment_id, state="canceled")
            assert await session.events.project_latest(model, plain) == canceled
            assert await session.events.project_latest_for_commit(model, plain) == canceled
            await session.save_changes()
            assert await session.events.aggregate_stream(model, plain) == canceled
        if lifecycle is not ProjectionLifecycle.LIVE:
            assert await stored() == canceled


class Lettered(BaseModel):
    aggregate: int
    letter: str


class Tally(BaseModel):
    id: int
    letters: dict[str, int] = {}


class Tallies(MultiStreamProjection[Tally]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Lettered, lambda event: event.aggregate)

    async def evolve_async(self, tally: Tally | None, tally_id: int, _: Any, event: Event[Lettered]) -> Tally:  # noqa: ANN401
        tally = tally or Tally(id=tally_id)
        tally.letters[event.data.letter] = tally.letters.get(event.data.letter, 0) + 1
        return tally


@pytest.mark.baseline(f"{CUSTOM}.use_inline_asynchronous", f"{CUSTOM}.use_inline_synchronous")
async def test_aggregates_with_numbers(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store, store.lightweight_session() as session:
        store.projections.add(Tallies(), ProjectionLifecycle.INLINE)
        for number, letters in ((1, "aabcd"), (2, "aa"), (3, "bd"), (1, "aa")):
            session.events.append(uuid4(), *[Lettered(aggregate=number, letter=letter) for letter in letters])
        await session.save_changes()
        found = await session.load_many(Tally, [1, 2, 3])
        assert {tally.id: tally.letters for tally in found} == {
            1: {"a": 4, "b": 1, "c": 1, "d": 1},
            2: {"a": 2},
            3: {"b": 1, "d": 1},
        }


class Payments(SingleStreamProjection[Payment]):
    def evolve(self, payment: Payment | None, payment_id: PaymentId, event: Event[Created | Verified]) -> Payment:
        return Payment(id=payment_id, state=(payment.state if payment else "") + type(event.data).__name__[0])


class NamedPayments(SingleStreamProjection[NamedPayment]):
    def evolve(
        self, payment: NamedPayment | None, payment_id: PaymentName, event: Event[Created | Verified]
    ) -> NamedPayment:
        return NamedPayment(id=payment_id, state=(payment.state if payment else "") + type(event.data).__name__[0])


@pytest.mark.baseline(
    f"{CUSTOM}.use_strong_typed_guid_based_identifier", f"{CUSTOM}.use_strong_typed_string_based_identifier"
)
async def test_explicit_code_with_typed_ids(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.add(Payments(), ProjectionLifecycle.INLINE)
        await append(store, stream_id := uuid4(), Created(), Verified(), Verified())
        async with store.query_session() as query:
            payment = await query.load(Payment, PaymentId(stream_id))
            assert payment == Payment(id=PaymentId(stream_id), state="CVV")
    async with DocumentStore(conninfo, options(stream_identity=StreamIdentity.STRING)) as store:
        store.projections.add(NamedPayments(), ProjectionLifecycle.INLINE)
        await append(store, "one", Created(), Verified(), Verified())
        async with store.query_session() as query:
            named = await query.load(NamedPayment, PaymentName("one"))
            assert named == NamedPayment(id=PaymentName("one"), state="CVV")


class Step(BaseModel):
    """Not appended itself."""

    letter: ClassVar[str]


class A(Step):
    letter = "a"


class B(Step):
    letter = "b"


class Walk(BaseModel):
    id: UUID
    letters: str = ""

    @applies
    def stepped(self, step: Step) -> None:
        self.letters += step.letter


class WithMembers(BaseModel):
    """A base class that has the methods, but no id."""

    letters: str = ""

    @applies
    def a(self, _: A) -> None:
        self.letters += "a"


class WithId(WithMembers):
    id: UUID


class WithOtherId(WithId):
    id: PaymentId  # type: ignore[assignment]

    @applies
    def b(self, _: B) -> None:
        self.letters += "b"


@pytest.mark.baseline(
    f"{ABSTRACT}.inline_projection",
    f"{ABSTRACT}.live_aggregation",
    f"{BASES}.run_inline_aggregation_with_base_view_class",
    f"{BASES}.run_inline_aggregation_with_base_class_and_id_overloaded",
    f"{BASES}.run_inline_aggregation_with_base_class_and_id_overloaded_with_new",
    f"{EVENTS}.using_event_filtering_within_inline_aggregations"
    ".single_stream_projection_running_inline_only_applies_to_matching_events",
    f"{EVENTS}.appending_events_regressions.should_not_run_selects_and_deletes_to_non_affected_aggregates",
)
async def test_base_classes(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        for model in (Walk, WithId, WithOtherId):
            store.projections.snapshot(model, SnapshotLifecycle.INLINE)
        stream_id, only_b, other = uuid4(), uuid4(), uuid4()
        await append(store, stream_id, A(), B(), A())
        await append(store, only_b, B())
        await append(store, other, Created())
        async with store.query_session() as query:
            assert await query.load(Walk, stream_id) == Walk(id=stream_id, letters="aba")
            assert await query.events.aggregate_stream(Walk, stream_id) == Walk(id=stream_id, letters="aba")
            assert await query.load(WithId, stream_id) == WithId(id=stream_id, letters="aa")
            assert await query.load(WithOtherId, PaymentId(stream_id)) == WithOtherId(
                id=PaymentId(stream_id), letters="aba"
            )
            found = [await query.query(model).count() for model in (Walk, WithId, WithOtherId)]
            assert found == [2, 1, 2]


@pytest.mark.baseline(
    f"{MAPPINGS}.aggregate_projections_should_automatically_register_the_aggregate_document_type",
    f"{MAPPINGS}.aggregations_are_registered",
    f"{MAPPINGS}.async_aggregations_are_registered",
    f"{MAPPINGS}.inline_aggregations_are_registered",
)
def test_projected_types_are_documents() -> None:
    store = DocumentStore("", options())
    store.projections.add(Payments(), ProjectionLifecycle.INLINE)
    store.projections.snapshot(Walk, SnapshotLifecycle.INLINE)
    store.projections.snapshot(WithId, SnapshotLifecycle.ASYNC)
    assert {Payment, Walk, WithId} <= {each.model for each in store.describe_documents()}


class Opened(BaseModel):
    owner: str


class Moved(BaseModel):
    amount: int


class Account(BaseModel, frozen=True):
    """Cannot be changed, so its methods return another one."""

    id: UUID
    owner: str
    balance: int = 0

    @classmethod
    def create(cls, event: Event[Opened]) -> Self:
        return cls.model_validate({"id": event.stream_id, "owner": event.data.owner})

    @applies
    def moved(self, event: Moved) -> Self:
        return self.model_copy(update={"balance": self.balance + event.amount})


class LastMove(BaseModel, frozen=True):
    id: UUID
    amount: int

    @applies
    def moved(self, event: Event[Moved]) -> Self:
        return type(self)(id=self.id, amount=event.data.amount)

    @classmethod
    def create(cls, event: Event[Opened]) -> Self:
        return cls.model_validate({"id": event.stream_id, "amount": 0})


@pytest.mark.baseline(
    f"{FROZEN}.static_apply_with_current_aggregate_accumulates",
    f"{FROZEN}.static_apply_without_current_aggregate_replaces_each_event",
)
async def test_frozen_aggregates(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        for model in (Account, LastMove):
            store.projections.snapshot(model, SnapshotLifecycle.INLINE)
        account_id = uuid4()
        await append(store, account_id, Opened(owner="Alice"), Moved(amount=100), Moved(amount=-30), Moved(amount=10))
        async with store.query_session() as query:
            assert await query.load(Account, account_id) == Account(id=account_id, owner="Alice", balance=80)
            assert await query.load(LastMove, account_id) == LastMove(id=account_id, amount=10)


class Incremented(BaseModel):
    pass


class Counter(BaseModel):
    id: UUID
    created: int = 0
    applied: int = 0

    @classmethod
    def create(cls, event: Event[Incremented]) -> Self:
        return cls.model_validate({"id": event.stream_id, "created": 1})

    @applies
    def incremented(self, _: Incremented) -> None:
        self.applied += 1


@pytest.mark.baseline(
    f"{SHARED}.Create_And_Read_User_FromEventStream",
    f"{SHARED}.projection_with_create_and_ctor_should_use_create_on_event_match",
    f"{SHARED}.projection_with_create_and_ctor_should_use_default_ctor_on_no_event_match",
    f"{SHARED}.projection_with_create_method_should_use_create_not_apply",
    f"{EVENTS}.stream_aggregation.create_with_static_create_method",
)
@pytest.mark.parametrize("unrelated", [False, True])
async def test_every_event_counts_once(conninfo: str, *, unrelated: bool) -> None:
    async with DocumentStore(conninfo, options()) as store:
        await append(store, stream_id := uuid4(), *[Created()] * unrelated, *[Incremented()] * 3)
        async with store.query_session() as query:
            counter = await query.events.aggregate_stream(Counter, stream_id)
            assert counter == Counter(id=stream_id, created=1, applied=2)


class LineAdded(BaseModel):
    price: Decimal
    vat: Decimal


class Invoice(BaseModel):
    """Collects its own events, as aggregates of repositories do."""

    id: UUID
    total: Decimal = Decimal()
    version: int = 0
    _changes: list[BaseModel] = []

    @applies
    def created(self, _: Created) -> None:
        self.version += 1

    @applies
    def line_added(self, event: LineAdded) -> None:
        self.total += event.price * (100 + event.vat) / 100
        self.version += 1

    @classmethod
    def new(cls, invoice_id: UUID) -> Self:
        invoice = cls(id=invoice_id)
        invoice.created(event := Created())
        invoice._changes.append(event)
        return invoice

    def add_line(self, price: int, vat: int) -> None:
        self.line_added(event := LineAdded(price=Decimal(price), vat=Decimal(vat)))
        self._changes.append(event)


class Repository:
    def __init__(self, store: DocumentStore) -> None:
        self._store = store

    async def save(self, invoice: Invoice) -> None:
        async with self._store.lightweight_session() as session:
            before = invoice.version - len(invoice._changes)
            if before:
                stream = await session.events.fetch_for_writing(Invoice, invoice.id, expected_version=before)
                stream.append(*invoice._changes)
            else:
                session.events.start_stream(invoice.id, *invoice._changes)
            await session.save_changes()
        invoice._changes.clear()

    async def load(self, invoice_id: UUID, version: int | None = None) -> Invoice | None:
        async with self._store.query_session() as session:
            return await session.events.aggregate_stream(Invoice, invoice_id, version=version)


@pytest.mark.baseline(
    f"{REPOSITORY}.CanGuardVersion",
    f"{REPOSITORY}.CanRetrieveVersion",
    f"{REPOSITORY}.CanStoreAndHydrateAggregate",
    f"{REPOSITORY}.CanStoreAndHydrateAggregatePreviousVersion",
)
async def test_a_repository(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        repository = Repository(store)

        def new(invoice_id: UUID) -> Invoice:
            invoice = Invoice.new(invoice_id)
            invoice.add_line(100, 24)
            invoice.add_line(200, 16)
            return invoice

        invoice = new(uuid4())
        await repository.save(invoice)
        loaded = await repository.load(invoice.id)
        assert loaded is not None
        assert (loaded.total, loaded.version) == (invoice.total, 3) == (Decimal(356), 3)
        earlier = await repository.load(invoice.id, 2)
        assert earlier is not None
        assert earlier.total == 124
        with pytest.raises(StreamAlreadyExistsError):
            await repository.save(new(invoice.id))
        loaded.add_line(100, 23)
        await repository.save(loaded)
        again = await repository.load(invoice.id)
        assert again is not None
        assert again.version == 4


class Crate(BaseModel):
    kind: str
    count: int


class Loaded(Crate):
    pass


class Removed(BaseModel):
    count: int


class Stock(FlatTableProjection):
    table = sa.Table(
        "stock",
        sa.MetaData(),
        sa.Column("id", sa.Uuid, primary_key=True),
        sa.Column("quantity", sa.Integer),
        sa.Column("crates", sa.Integer),
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(Loaded).increment("quantity", by="count").increment("crates")
        self.project(Removed).decrement("quantity", by="count").decrement("crates")


@pytest.mark.baseline(f"{OPTIONS}.decrement_flat_table_columns")
async def test_counting_down_in_a_table(conninfo: str) -> None:
    async with DocumentStore(conninfo, settings := options()) as store:
        store.projections.add(Stock(), ProjectionLifecycle.INLINE)
        await append(store, stream_id := uuid4(), Loaded(kind="Coal", count=10), Loaded(kind="Ore", count=5))
        await append(store, stream_id, Removed(count=4))
    with psycopg.connect(conninfo) as connection:
        found = connection.execute(f"select id, quantity, crates from {settings.schema}.stock".encode())  # noqa: S608
        assert found.fetchall() == [(stream_id, 11, 1)]


class Shipped(BaseModel):
    parcels: list[Loaded]


class Warehouse(BaseModel):
    id: str
    quantity: int = 0


class Warehouses(MultiStreamProjection[Warehouse]):
    def __init__(self) -> None:
        super().__init__()
        self.fan_out(Shipped, lambda event: event.parcels, before_grouping=True)
        self.identity(Loaded, lambda event: event.kind)

    @applies
    def loaded(self, event: Loaded, warehouse: Warehouse) -> None:
        warehouse.quantity += event.count


class Report(BaseModel):
    id: str
    total: int = 0
    count: int = 0


class Reporting(MultiStreamProjection[Report]):
    """One document for everything."""

    def __init__(self) -> None:
        super().__init__()
        self.identity(Moved, lambda _: "report")

    @applies
    def moved(self, event: Moved, report: Report) -> None:
        report.total += event.amount
        report.count += 1


@pytest.mark.baseline(f"{OPTIONS}.fan_out_before_grouping")
async def test_parts_of_events(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.add(Warehouses(), ProjectionLifecycle.INLINE)
        parcels = [Loaded(kind=kind, count=count) for kind, count in (("north", 2), ("south", 3), ("north", 4))]
        await append(store, uuid4(), Shipped(parcels=parcels))
        async with store.query_session() as query:
            found = await query.query(Warehouse).order_by(fields(Warehouse).id).to_list()
            assert found == [Warehouse(id="north", quantity=6), Warehouse(id="south", quantity=3)]


@pytest.mark.baseline(
    f"{GLOBAL}.conjoined_tenancy_gives_one_document_per_tenant",
    f"{GLOBAL}.every_contributing_event_lands_on_the_one_document",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_one_document_for_everything(conninfo: str, tenancy: TenancyStyle) -> None:
    async with DocumentStore(conninfo, options(tenancy=tenancy)) as store:
        store.projections.add(Reporting(), ProjectionLifecycle.ASYNC)
        tenants = ("red", "blue") if tenancy is TenancyStyle.CONJOINED else (None,)
        for tenant in tenants:
            await append(store, uuid4(), Moved(amount=300), tenant=tenant)
            await append(store, uuid4(), Moved(amount=400), Moved(amount=-100), tenant=tenant)
        await store.projection_daemon().catch_up()
        for tenant in tenants:
            async with store.query_session(tenant=tenant) as query:
                assert await query.load(Report, "report") == Report(id="report", total=600, count=3)


class Act(BaseModel):
    action: ActionType
    note: str


class ActedOn(BaseModel):
    id: UUID
    note: str


class Acting(SingleStreamProjection[ActedOn]):
    def determine_action(
        self, _: ActedOn | None, document_id: UUID, events: Sequence[Event[Act]]
    ) -> tuple[ActedOn | None, ActionType]:
        act = events[-1].data
        return ActedOn(id=document_id, note=act.note), act.action


@pytest.mark.baseline(f"{OPTIONS}.what_each_action_type_does")
@pytest.mark.parametrize("deleted_before", [False, True])
@pytest.mark.parametrize(
    ("action", "left"),
    [
        (ActionType.STORE, ("second", False)),
        (ActionType.NOTHING, None),
        (ActionType.DELETE, ("first", True)),
        (ActionType.HARD_DELETE, ()),
        (ActionType.STORE_THEN_SOFT_DELETE, ("second", True)),
        (ActionType.UNDELETE_AND_STORE, ("second", False)),
    ],
)
async def test_every_action(
    conninfo: str, action: ActionType, left: tuple[str, bool] | tuple[()] | None, *, deleted_before: bool
) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.add(Acting(), ProjectionLifecycle.INLINE)
        store.documents.register(ActedOn, soft_deleted=True)
        await append(store, document_id := uuid4(), Act(action=ActionType.STORE, note="first"))
        note = "first"
        if deleted_before:
            note = "deleted"
            await append(store, document_id, Act(action=ActionType.STORE_THEN_SOFT_DELETE, note=note))
        await append(store, document_id, Act(action=action, note="second"))
        async with store.query_session() as query:
            kept = await query.query(ActedOn).to_list()
            deleted = await query.query(ActedOn).only_deleted().to_list()
        found = [(document.note, False) for document in kept] + [(document.note, True) for document in deleted]
        if left is None:
            assert found == [(note, deleted_before)]
        elif left and left[0] == "first":
            assert found == [(note, True)]
        else:
            assert found == ([left] if left else [])


class Machine(BaseModel):
    id: UUID
    count: int = 0
    is_on: bool = True


class Machines(SingleStreamProjection[Machine]):
    def determine_action(
        self, machine: Machine | None, machine_id: UUID, events: Sequence[Event[Created | Incremented | Canceled]]
    ) -> tuple[Machine | None, ActionType]:
        action = ActionType.STORE
        for event in events:
            match event.data:
                case Created():
                    machine = Machine(id=machine_id)
                case Incremented() if machine and machine.is_on:
                    machine.count += 1
                case Canceled() if machine:
                    machine.is_on, action = False, ActionType.STORE_THEN_SOFT_DELETE
        return machine, action if machine else ActionType.NOTHING


@pytest.mark.baseline(
    f"{SWITCHES}.return_correct_data_after_restarts",
    f"{SWITCHES}.use_aggregate_stream_with_custom_projection",
    f"{SWITCHES}.use_fetch_latest_with_custom_projection",
)
async def test_a_deleted_document_can_still_be_read(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.add(Machines(), ProjectionLifecycle.INLINE)
        store.documents.register(Machine, soft_deleted=True)
        await append(store, machine_id := uuid4(), Created(), Incremented(), Incremented())
        async with store.lightweight_session() as session:
            running = Machine(id=machine_id, count=2)
            assert await session.query(Machine).one() == running
            stream = await session.events.fetch_for_writing(Machine, machine_id)
            assert stream.aggregate == running
            stream.append(Incremented(), Canceled(), Incremented())
            await session.save_changes()
        stopped = Machine(id=machine_id, count=3, is_on=False)
        async with store.query_session() as query:
            assert await query.query(Machine).to_list() == []
            assert await query.load(Machine, machine_id) == stopped
            assert await query.events.aggregate_stream(Machine, machine_id) == stopped
            assert await query.events.fetch_latest(Machine, machine_id) == stopped


class Versioned(BaseModel):
    id: UUID
    special_version: int = 0
    letters: str = ""

    @applies
    def stepped(self, step: Step) -> None:
        self.letters += step.letter


@pytest.mark.baseline(
    f"{EVENTS}.setting_version_number_on_aggregate.set_version_on_aggregate_with_explicit_Version_attribute",
    f"{EVENTS}.fetching_inline_aggregates_for_writing"
    ".revision_is_updated_after_quick_appending_with_custom_mapped_version",
    f"{EVENTS}.fetching_inline_aggregates_for_writing"
    ".revision_is_updated_after_quick_appending_with_custom_mapped_version_in_batch",
)
async def test_a_version_field_with_another_name(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.snapshot(Versioned, SnapshotLifecycle.INLINE)
        store.documents.register(Versioned, concurrency=Concurrency.REVISIONS, version_field="special_version")
        await append(store, stream_id := uuid4(), A(), A(), B())
        async with store.lightweight_session() as session:
            found = await session.load(Versioned, stream_id)
            assert found == Versioned(id=stream_id, special_version=3, letters="aab")
            [stream] = await session.events.fetch_many_for_writing(Versioned, [stream_id])
            stream.append(A())
            await session.save_changes()
            found = await session.query(Versioned).where(fields(Versioned).special_version == 4).one()
            assert found.letters == "aaba"
