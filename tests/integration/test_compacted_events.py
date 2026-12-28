"""Streams that begin with a ``Compacted`` event or have one in the middle, for every way to write an aggregate."""

from collections.abc import Sequence
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    ActionType,
    AutoCreate,
    Compacted,
    ConfigurationError,
    DocumentStore,
    Event,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from tests.database import MartenDatabases

SUITE = "EventSourcingTests.stream_compacting"
IDENTITY = "EventSourcingTests.stream_compacting_identity_mismatch"


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class Letters(BaseModel):
    id: UUID
    version: int = 0
    a: int = 0
    b: int = 0

    def count(self, event: object) -> None:
        self.a += isinstance(event, A)
        self.b += isinstance(event, B)


class Applying(Letters):
    @applies
    def on_a(self, event: A) -> None:
        self.count(event)

    @applies
    def on_b(self, event: B) -> None:
        self.count(event)


class Evolving(Letters):
    def evolve(self, event: A | B) -> None:
        self.count(event)


class EvolvingAsync(Letters):
    async def evolve_async(self, event: Event[A | B], _: QuerySession) -> None:
        self.count(event.data)


class Evolved(Letters):
    pass


class EvolvedElsewhere(SingleStreamProjection[Evolved]):
    def evolve(self, letters: Evolved | None, letters_id: UUID, event: Event[A | B]) -> Evolved:
        letters = letters or Evolved(id=letters_id)
        letters.count(event.data)
        return letters


class EvolvedAsync(Letters):
    pass


class EvolvedElsewhereAsync(SingleStreamProjection[EvolvedAsync]):
    async def evolve_async(
        self, letters: EvolvedAsync | None, letters_id: UUID, _: QuerySession, event: Event[A | B]
    ) -> EvolvedAsync:
        letters = letters or EvolvedAsync(id=letters_id)
        letters.count(event.data)
        return letters


class Determined(Letters):
    pass


class Determining(SingleStreamProjection[Determined]):
    def determine_action(
        self, letters: Determined | None, letters_id: UUID, events: Sequence[Event[A | B]]
    ) -> tuple[Determined | None, ActionType]:
        letters = letters or Determined(id=letters_id)
        for event in events:
            letters.count(event.data)
        return letters, ActionType.STORE


class DeterminedAsync(Letters):
    pass


class DeterminingAsync(SingleStreamProjection[DeterminedAsync]):
    async def determine_action_async(
        self, letters: DeterminedAsync | None, letters_id: UUID, _: QuerySession, events: Sequence[Event[A | B]]
    ) -> tuple[DeterminedAsync | None, ActionType]:
        letters = letters or DeterminedAsync(id=letters_id)
        for event in events:
            letters.count(event.data)
        return letters, ActionType.STORE


STYLES: list[tuple[type[Letters], type[SingleStreamProjection[Any]] | None]] = [
    (Applying, None),
    (Evolving, None),
    (EvolvingAsync, None),
    (Evolved, EvolvedElsewhere),
    (EvolvedAsync, EvolvedElsewhereAsync),
    (Determined, Determining),
    (DeterminedAsync, DeterminingAsync),
]


@pytest.mark.baseline(
    f"{SUITE}.start_with_self_aggregate",
    f"{SUITE}.start_and_continue_with_self_aggregate",
    f"{SUITE}.compacted_in_the_middle",
    f"{SUITE}.compacted_in_the_middle_build_through_async_daemon",
    f"{SUITE}.start_with_sync_evolve",
    f"{SUITE}.start_with_async_evolve",
    f"{SUITE}.start_with_sync_determine_action",
    f"{SUITE}.start_with_async_determine_action",
)
@pytest.mark.parametrize("before", [0, 3])
@pytest.mark.parametrize("after", [0, 2])
@pytest.mark.parametrize("lifecycle", ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
@pytest.mark.parametrize(("model", "projection"), STYLES, ids=[model.__name__ for model, _ in STYLES])
async def test_a_snapshot_among_the_events(
    marten_databases: MartenDatabases,
    model: type[Letters],
    projection: type[SingleStreamProjection[Any]] | None,
    lifecycle: ProjectionLifecycle,
    before: int,
    after: int,
) -> None:
    options = StoreOptions(schema=f"compacted_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        if projection is not None:
            store.projections.add(projection(), lifecycle)
        elif lifecycle is not ProjectionLifecycle.LIVE:
            store.projections.snapshot(model, SnapshotLifecycle[lifecycle.name])
        stream = uuid4()
        snapshot = Compacted[model](snapshot=model(id=stream, version=5, a=3, b=11))  # type: ignore[valid-type]
        async with store.lightweight_session() as session:
            session.events.start_stream(stream, *[A()] * before, snapshot, *[B()] * after)
            await session.save_changes()
        await store.projection_daemon().catch_up()
        async with store.query_session() as session:
            # Nothing before the snapshot matters.
            expected = model(id=stream, version=before + 1 + after, a=3, b=11 + after)
            assert await session.events.aggregate_stream(model, stream) == expected
            assert await session.events.fetch_latest(model, stream) == expected
            if lifecycle is not ProjectionLifecycle.LIVE:
                assert await session.load(model, stream) == expected


@pytest.mark.baseline(
    f"{IDENTITY}.session_level_string_overload_against_guid_store_is_rejected",
    f"{IDENTITY}.session_level_guid_overload_against_string_store_is_rejected",
    f"{IDENTITY}.the_silently_ignored_mirror_case_leaves_the_stream_untouched_and_now_throws",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_the_wrong_type_of_id(marten_databases: MartenDatabases, identity: StreamIdentity) -> None:
    options = StoreOptions(
        schema=f"compacted_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=identity
    )
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        stream = session.events.start_stream(None, A(), B(), A())
        await session.save_changes()
        with pytest.raises(ConfigurationError):
            await session.events.compact_stream(Applying, str(stream) if isinstance(stream, UUID) else uuid4())
        await session.save_changes()
        assert [type(event.data) for event in await session.events.fetch_stream(stream)] == [A, B, A]


class _Seen(BaseModel):
    pass


class _Counter(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_seen(self, _: _Seen) -> None:
        self.count += 1


@pytest.mark.parametrize("last_known", [False, True])
async def test_the_aggregate_makes_its_events_known(marten_databases: MartenDatabases, *, last_known: bool) -> None:
    """A store that has seen neither the aggregate nor its events can build it."""
    conninfo = marten_databases.empty()
    options = StoreOptions(schema=f"unseen_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        stream = session.events.start_stream(None, _Seen(), _Seen())
        await session.save_changes()
        await session.events.compact_stream(_Counter, stream)
        session.events.append(stream, _Seen())
        await session.save_changes()
    async with DocumentStore(conninfo, options) as store, store.query_session() as session:
        build = session.events.aggregate_stream_to_last_known if last_known else session.events.aggregate_stream
        assert await build(_Counter, stream) == _Counter.model_validate({"id": stream, "count": 3})
