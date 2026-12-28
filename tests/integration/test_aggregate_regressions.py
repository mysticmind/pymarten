"""Combinations of aggregates, ids and sessions that once failed in .NET. From ``EventSourcingTests``."""

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Annotated, Any, Self
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentDefaults,
    DocumentStore,
    Event,
    NaturalKey,
    ProjectionLifecycle,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
    fields,
    natural_key_source,
)
from tests.database import MartenDatabases

FETCH = "EventSourcingTests.fetch_for_writing_regressions"
AGGREGATE = "EventSourcingTests.aggregation_projection_regressions"
LIFECYCLES = pytest.mark.parametrize("lifecycle", ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())


class PaymentId(RootModel[UUID], frozen=True):
    pass


class InvoiceId(RootModel[str], frozen=True):
    pass


class Reference(RootModel[str], frozen=True):
    pass


class Raised(BaseModel):
    amount: int
    reference: Reference = Reference("none")


class Settled(BaseModel):
    amount: int


class Cancelled(BaseModel):
    pass


class _Debt(BaseModel):
    version: int = 0
    reference: Annotated[Reference | None, NaturalKey()] = None
    outstanding: int = 0
    history: list[int] = []

    @natural_key_source
    @staticmethod
    def reference_of(event: Raised) -> Reference:
        return event.reference

    @classmethod
    def create(cls, event: Event[Raised]) -> Self:
        amount = event.data.amount
        return cls.model_validate(
            {"id": event.stream_id, "reference": event.data.reference, "outstanding": amount, "history": [amount]}
        )

    @applies
    def on_settled(self, event: Settled) -> None:
        self.outstanding -= event.amount
        self.history.append(-event.amount)

    def should_delete(self, _: Cancelled) -> bool:
        return True


class Payment(_Debt):
    id: PaymentId


class Invoice(_Debt):
    id: InvoiceId


@pytest.fixture(params=StreamIdentity, ids=lambda identity: identity.name.lower())
async def store(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"aggregates_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=request.param
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


def use(store: DocumentStore, lifecycle: ProjectionLifecycle) -> tuple[type[Payment | Invoice], Any, Any]:
    """The aggregate for this type of stream ids, a new id, and that as the aggregate has it."""
    by_guid = store.options.stream_identity is StreamIdentity.GUID
    model: type[Payment | Invoice] = Payment if by_guid else Invoice
    if lifecycle is not ProjectionLifecycle.LIVE:
        store.projections.snapshot(model, SnapshotLifecycle[lifecycle.name])
    else:
        store.projections.live_stream_aggregation(model)
    stream = uuid4()
    return (model, stream, PaymentId(stream)) if by_guid else (model, str(stream), InvoiceId(str(stream)))


@pytest.mark.baseline(
    f"{FETCH}.fetch_for_writing_by_a_guid_backed_strong_typed_id",
    f"{FETCH}.fetch_for_writing_by_a_string_backed_strong_typed_id",
    f"{FETCH}.fetch_for_exclusive_writing_by_a_strong_typed_id",
    f"{FETCH}.fetch_latest_by_a_strong_typed_id",
    f"{FETCH}.fetch_latest_on_an_inline_strong_typed_id_aggregate",
    f"{FETCH}.an_unknown_strong_typed_id_yields_an_empty_handle",
)
@LIFECYCLES
async def test_the_id_as_the_aggregate_has_it(store: DocumentStore, lifecycle: ProjectionLifecycle) -> None:
    model, stream, typed = use(store, lifecycle)
    unknown = type(typed).model_validate(uuid4() if isinstance(stream, UUID) else "unknown")
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, Raised(amount=100), Settled(amount=40))
        await session.save_changes()
        events = session.events
        for each in stream, typed:
            for found in (
                await events.fetch_latest(model, each),
                await events.aggregate_stream(model, each),
                await events.project_latest(model, each),
                (await events.fetch_for_writing(model, each, expected_version=2)).aggregate,
                (await events.fetch_for_exclusive_writing(model, each)).aggregate,
                (await events.fetch_many_for_writing(model, [each]))[0].aggregate,
            ):
                assert found is not None
                assert (found.id, found.outstanding, found.version) == (typed, 60, 2)
            text = await events.fetch_latest_json(model, each)
            assert text is not None
            assert json.loads(text)["Outstanding"] == 60
        handle = await events.fetch_for_writing(model, unknown)
        assert (handle.aggregate, handle.starting_version) == (None, 0)
        assert await events.fetch_latest(model, unknown) is None

        (await events.fetch_for_writing(model, typed)).append(Settled(amount=10))
        for each in stream, typed:
            projected = await events.project_latest(model, each)
            assert projected is not None
            assert projected.outstanding == 50
            assert await events.project_latest_for_commit(model, each) == projected
        await session.save_changes()
        assert len(await events.fetch_stream(stream)) == 3


async def test_the_id_of_something_else(store: DocumentStore) -> None:
    model, stream, _ = use(store, ProjectionLifecycle.INLINE)
    other = InvoiceId("x") if isinstance(stream, UUID) else PaymentId(uuid4())
    async with store.lightweight_session() as session:
        for fetch in session.events.fetch_latest, session.events.fetch_for_writing, session.events.project_latest:
            with pytest.raises(ConfigurationError):
                await fetch(model, other)


@pytest.mark.baseline(
    f"{FETCH}.project_latest_by_natural_key_on_an_inline_strong_typed_id_aggregate",
    f"{FETCH}.project_latest_by_natural_key_on_an_async_aggregate_leaves_the_snapshot_to_the_daemon",
)
@LIFECYCLES
async def test_project_latest_by_natural_key(store: DocumentStore, lifecycle: ProjectionLifecycle) -> None:
    model, stream, _ = use(store, lifecycle)
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, Raised(amount=100, reference=Reference("R-1")))
        await session.save_changes()
        (await session.events.fetch_for_writing(model, Reference("R-1"))).append(Settled(amount=30))
        found = await session.events.project_latest(model, Reference("R-1"))
        assert found is not None
        assert found.outstanding == 70
        assert await session.events.project_latest(model, Reference("R-2")) is None
        await session.save_changes()
        if lifecycle is ProjectionLifecycle.ASYNC:
            assert await session.load(model, found.id) is None
            await store.projection_daemon().catch_up()
        if lifecycle is not ProjectionLifecycle.LIVE:
            assert await session.load(model, found.id) == found


@pytest.mark.baseline(f"{AGGREGATE}.inline_snapshot_sees_an_earlier_save_in_the_same_external_transaction")
async def test_several_saves_in_a_transaction_of_the_caller(
    marten_databases: MartenDatabases, store: DocumentStore
) -> None:
    model, stream, typed = use(store, ProjectionLifecycle.INLINE)
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, Raised(amount=100))
        await session.save_changes()
    async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:
        await connection.execute("select 1")  # This begins the transaction.
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            for amount in 10, 20:
                session.events.append(stream, Settled(amount=amount))
                await session.save_changes()
        async with store.query_session() as other:
            before = await other.load(model, typed)
            assert before is not None
            assert before.history == [100]
        await connection.commit()
    async with store.query_session() as session:
        after = await session.load(model, typed)
        assert after is not None
        assert (after.history, after.version) == ([100, -10, -20], 3)
        assert await session.events.aggregate_stream(model, stream) == after


@pytest.mark.baseline(f"{AGGREGATE}.store_a_snapshot_before_any_event_is_appended")
async def test_a_snapshot_that_is_stored_before_any_event(store: DocumentStore) -> None:
    model, stream, typed = use(store, ProjectionLifecycle.INLINE)
    async with store.lightweight_session() as session:
        assert await session.load(model, typed) is None
        session.store(model(id=typed, outstanding=3))
        await session.save_changes()
        found = await session.load(model, typed)
        assert found is not None
        assert found.outstanding == 3
        session.events.start_stream(uuid4() if isinstance(stream, UUID) else "other", Raised(amount=1))
        await session.save_changes()


@pytest.mark.baseline(
    f"{AGGREGATE}.inline_constructor_create_runs_when_should_delete_is_present",
    f"{AGGREGATE}.async_constructor_create_runs_when_should_delete_is_present",
    f"{AGGREGATE}.should_delete_still_deletes_the_snapshot",
    f"{AGGREGATE}.live_aggregation_uses_the_event_constructor",
)
@LIFECYCLES
async def test_created_from_an_event_and_deleted(store: DocumentStore, lifecycle: ProjectionLifecycle) -> None:
    model, stream, typed = use(store, lifecycle)

    async def state() -> Payment | Invoice | None:
        if lifecycle is ProjectionLifecycle.ASYNC:
            await store.projection_daemon().catch_up()
        async with store.query_session() as session:
            if lifecycle is ProjectionLifecycle.LIVE:
                return await session.events.aggregate_stream(model, stream)
            return await session.load(model, typed)

    for events, history in ([Raised(amount=5), Settled(amount=1)], [5, -1]), ([Cancelled()], None):
        async with store.lightweight_session() as session:
            session.events.append(stream, *events)
            await session.save_changes()
        found = await state()
        assert (found and found.history) == history


@pytest.mark.baseline(
    f"{AGGREGATE}.the_stored_json_carries_the_stream_version",
    f"{AGGREGATE}.inline_snapshot_version_after_a_plain_append",
)
async def test_the_version_in_the_stored_json(store: DocumentStore) -> None:
    model, stream, typed = use(store, ProjectionLifecycle.INLINE)
    for events, version in ([Raised(amount=9), Settled(amount=1)], 2), ([Settled(amount=1)], 3):
        async with store.lightweight_session() as session:
            session.events.append(stream, *events)
            await session.save_changes()
            text = await session.load_json(model, typed)
            assert text is not None
            assert json.loads(text)["Version"] == version
            assert await session.query(model).where(fields(model).version == version).count() == 1
            latest = await session.events.fetch_latest(model, stream)
            assert latest is not None
            assert latest.version == version


class Plain(BaseModel):
    id: UUID


@pytest.mark.baseline(f"{AGGREGATE}.override_the_optimistic_concurrency_on_projected_document")
async def test_a_default_for_concurrency_is_not_for_projected_documents(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"aggregates_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        document_defaults=DocumentDefaults(concurrency=Concurrency.OPTIMISTIC),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        model, stream, typed = use(store, ProjectionLifecycle.ASYNC)
        assert store.documents.mapping_for(model).concurrency is Concurrency.REVISIONS
        assert store.documents.mapping_for(Plain).concurrency is Concurrency.OPTIMISTIC
        for _ in range(2):
            async with store.lightweight_session() as session:
                session.events.append(stream, Raised(amount=1))
                await session.save_changes()
            await store.projection_daemon().catch_up()
        async with store.query_session() as session:
            found = await session.load(model, typed)
        assert found is not None
        assert found.version == 2


@pytest.mark.baseline(
    f"{FETCH}.the_batched_fetch_latest_shares_one_snapshot_too",
    f"{FETCH}.a_batched_fetch_latest_can_come_after_other_operations",
    f"{FETCH}.a_batched_fetch_latest_can_share_a_batch_with_an_exclusive_fetch",
    f"{FETCH}.a_batched_fetch_latest_inside_a_caller_owned_transaction_need_not_be_first",
    f"{FETCH}.a_batched_expected_version_fetch_can_come_after_other_operations",
    f"{FETCH}.a_batched_exclusive_fetch_is_untouched_when_nothing_races_it",
)
@pytest.mark.parametrize("own_transaction", [False, True])
async def test_a_batch_of_several_fetches(
    marten_databases: MartenDatabases, store: DocumentStore, *, own_transaction: bool
) -> None:
    model, stream, typed = use(store, ProjectionLifecycle.ASYNC)
    locked = uuid4() if isinstance(stream, UUID) else "locked"
    async with store.lightweight_session() as session:
        for each in stream, locked:
            session.events.start_stream(each, Raised(amount=9, reference=Reference(str(each))), Settled(amount=1))
        await session.save_changes()
        await store.projection_daemon().catch_up()
        for each in stream, locked:
            session.events.append(each, Settled(amount=2))
        await session.save_changes()

    async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:
        await connection.execute("select 1")  # This begins the transaction.
        options = SessionOptions(connection=connection) if own_transaction else SessionOptions()
        async with store.lightweight_session(options=options) as session, asyncio.timeout(20):
            loaded, latest, writing, held = await session.batch(
                session.load(model, typed),
                session.events.fetch_latest(model, stream),
                session.events.fetch_for_writing(model, stream, expected_version=3),
                session.events.fetch_for_exclusive_writing(model, locked),
            )
            assert loaded is not None
            assert loaded.history == [9, -1]
            for found in latest, writing.aggregate, held.aggregate:
                assert found is not None
                assert found.history == [9, -1, -2]

            async def wait() -> list[int]:
                async with store.lightweight_session() as other:
                    fetched = await other.events.fetch_for_exclusive_writing(model, locked)
                    assert fetched.aggregate is not None
                    return fetched.aggregate.history

            # The lock lasts until the save, or the end of the transaction.
            waiting = asyncio.create_task(wait())
            await asyncio.sleep(0.3)
            assert not waiting.done()
            held.append(Settled(amount=3))
            await session.save_changes()
            if own_transaction:
                assert not waiting.done()
                await connection.commit()
            assert await waiting == [9, -1, -2, -3]
