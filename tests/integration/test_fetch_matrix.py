"""Fetching a stream to change it or to read it, for each way to build the state, type of id, session and batch."""

import itertools
from collections.abc import Awaitable, Callable, Iterator
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    Event,
    EventStream,
    MultiStreamProjection,
    ProjectionLifecycle,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    StreamLockedError,
    TenancyStyle,
    applies,
)
from pymarten.errors import StreamId
from pymarten.session import DocumentSession
from tests.database import MartenDatabases

ASYNC = "fetching_async_aggregates_for_writing"
INLINE = "fetching_inline_aggregates_for_writing"
LIVE = "fetching_live_aggregates_for_writing"
WRITE = "write_to_aggregate"
TWICE = "fetching_an_async_aggregate_twice_in_one_session"
WRITING = (ASYNC, INLINE, LIVE)
IDS = ("Guid", "string")


def ports(*classes: str, names: str, without: tuple[str, ...] = ()) -> pytest.MarkDecorator:
    """Marks for `names` with each type of id in place of `{}`, except those that .NET does not have."""
    ids = IDS if "{}" in names else ("",)
    tests = [f"{cls}.{name.format(i)}" for cls in classes for name in names.split() for i in ids]
    return pytest.mark.baseline(*(f"EventSourcingTests.{test}" for test in dict.fromkeys(tests) if test not in without))


class Added(BaseModel):
    letter: str


class Tally(BaseModel, frozen=True):
    counts: dict[str, int] = {}
    version: int = 0

    def plus(self, letter: str) -> dict[str, int]:
        return {**self.counts, letter: self.counts.get(letter, 0) + 1}


class GuidTally(Tally, frozen=True):
    id: UUID

    @classmethod
    def evolve(cls, state: GuidTally | None, event: Event[Added]) -> GuidTally:
        state = state or cls(id=event.stream_id)  # type: ignore[arg-type]
        return state.model_copy(update={"counts": state.plus(event.data.letter)})


class StringTally(Tally, frozen=True):
    id: str

    @classmethod
    def evolve(cls, state: StringTally | None, event: Event[Added]) -> StringTally:
        state = state or cls(id=event.stream_id)  # type: ignore[arg-type]
        return state.model_copy(update={"counts": state.plus(event.data.letter)})


class MutableTally(BaseModel):
    """It changes itself, so using one instance twice would count events twice."""

    counts: dict[str, int] = {}
    version: int = 0

    @applies
    def add(self, event: Added) -> None:
        self.counts[event.letter] = self.counts.get(event.letter, 0) + 1


class MutableGuidTally(MutableTally):
    id: UUID


class MutableStringTally(MutableTally):
    id: str


type AnyTally = Tally | MutableTally


def letters(text: str) -> Iterator[Added]:
    return (Added(letter=letter) for letter in text)


class Setup:
    """A store with one way to build the state, and one way to fetch it."""

    def __init__(self, store: DocumentStore, lifecycle: str, kind: str, *, batched: bool, mutable: bool) -> None:
        self.store, self.lifecycle, self.kind, self.batched = store, lifecycle, kind, batched
        self.is_string = store.options.stream_identity is StreamIdentity.STRING
        self.model: type[AnyTally] = (
            (MutableStringTally if mutable else StringTally)
            if self.is_string
            else (MutableGuidTally if mutable else GuidTally)
        )

    def new_id(self) -> StreamId:
        return str(uuid4()) if self.is_string else uuid4()

    def session(
        self, *, tenant: str | None = None, options: SessionOptions | None = None
    ) -> AbstractAsyncContextManager[DocumentSession]:
        opened = self.store.identity_session if self.kind == "identity" else self.store.lightweight_session
        return opened(tenant=tenant, options=options)

    async def _run[T](self, session: DocumentSession, read: Awaitable[T]) -> T:
        if not self.batched:
            return await read
        # Something before and after, so that it is one of several.
        before, result, after = await session.batch(
            session.query(self.model).count(),
            read,
            session.query(self.model).count(),
        )
        assert before == after
        return result

    async def fetch(
        self, session: DocumentSession, stream_id: StreamId, version: int | None = None
    ) -> EventStream[AnyTally]:
        return await self._run(
            session, session.events.fetch_for_writing(self.model, stream_id, expected_version=version)
        )

    async def lock(self, session: DocumentSession, stream_id: StreamId) -> EventStream[AnyTally]:
        return await self._run(session, session.events.fetch_for_exclusive_writing(self.model, stream_id))

    async def latest(self, session: DocumentSession, stream_id: StreamId) -> AnyTally | None:
        return await self._run(session, session.events.fetch_latest(self.model, stream_id))

    async def start(self, text: str = "abbbcc", *, tenant: str | None = None) -> StreamId:
        stream_id = self.new_id()
        await self.append(stream_id, text, tenant=tenant)
        return stream_id

    async def append(self, stream_id: StreamId, text: str, *, tenant: str | None = None) -> None:
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream_id, *letters(text))
            await session.save_changes()

    async def catch_up(self) -> None:
        await self.store.projection_daemon().catch_up()

    def expected(self, stream_id: StreamId, text: str) -> AnyTally:
        counts = {letter: text.count(letter) for letter in dict.fromkeys(text)}
        return self.model(id=stream_id, counts=counts, version=len(text))  # type: ignore[call-arg]


type MakeSetup = Callable[..., Setup]


@pytest.fixture(
    params=itertools.product(StreamIdentity, ("live", "inline", "async"), ("lightweight", "identity"), (False, True)),
    ids=lambda p: f"{p[0].name.lower()}-{p[1]}-{p[2]}-{'batch' if p[3] else 'direct'}",
)
def make_setup(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> MakeSetup:
    identity, lifecycle, kind, batched = request.param

    def make(tenancy: TenancyStyle = TenancyStyle.SINGLE, *, mutable: bool = False) -> Setup:
        store = DocumentStore(
            marten_databases.empty(),
            StoreOptions(
                schema=f"fetch_{uuid4().hex}",
                auto_create=AutoCreate.CREATE_OR_UPDATE,
                stream_identity=identity,
                tenancy=tenancy,
            ),
        )
        setup = Setup(store, lifecycle, kind, batched=batched, mutable=mutable)
        if lifecycle == "live":
            store.projections.live_stream_aggregation(setup.model)
        else:
            store.projections.snapshot(setup.model, SnapshotLifecycle[lifecycle.upper()])
        return setup

    return make


@ports(
    *WRITING,
    names="fetch_new_stream_for_writing_{}_identifier fetch_new_stream_for_writing_{}_identifier_in_batch",
    without=(f"{INLINE}.fetch_new_stream_for_writing_Guid_identifier_in_batch",),
)
@pytest.mark.baseline(
    f"EventSourcingTests.{ASYNC}.fetch_new_stream_for_writing_Guid_identifier_exception_handling",
    f"EventSourcingTests.{INLINE}.fetch_new_stream_for_writing_Guid_identifier_exception_handling",
    f"EventSourcingTests.{INLINE}.fetch_new_stream_for_writing_Guid_identifier_exception_handling_in_batch",
    f"EventSourcingTests.{INLINE}.revision_is_updated_after_quick_appending_with_IRevisioned",
    f"EventSourcingTests.{INLINE}.revision_is_updated_after_quick_appending_with_IRevisioned_in_batch",
)
async def test_a_new_stream(make_setup: MakeSetup) -> None:
    setup = make_setup()
    async with setup.store, setup.session() as session:
        stream_id = setup.new_id()
        assert await setup.latest(session, stream_id) is None
        stream = await setup.fetch(session, stream_id)
        assert (stream.aggregate, stream.starting_version, stream.current_version) == (None, 0, 0)
        stream.append(*letters("a"))
        stream.append(*letters("bbbcc"))
        await session.save_changes()

        expected = setup.expected(stream_id, "abbbcc")
        assert await setup.latest(session, stream_id) == expected
        assert await session.events.aggregate_stream(setup.model, stream_id) == expected
        if setup.lifecycle == "inline":
            assert await session.load(setup.model, stream_id) == expected

        session.events.start_stream(stream_id, *letters("a"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()
        async with setup.session() as other:
            assert await setup.latest(other, stream_id) == expected


@ports(
    *WRITING,
    names="fetch_existing_stream_for_writing_{}_identifier fetch_existing_stream_for_writing_{}_identifier_in_batch"
    " fetch_existing_stream_for_writing_{}_identifier_with_expected_version"
    " fetch_existing_stream_for_writing_{}_identifier_with_expected_version_in_batch",
    without=(
        f"{LIVE}.fetch_existing_stream_for_writing_string_identifier_in_batch",
        f"{INLINE}.fetch_existing_stream_for_writing_string_identifier_with_expected_version_in_batch",
    ),
)
@pytest.mark.baseline(
    f"EventSourcingTests.{INLINE}.fetch_existing_stream_for_writing_Guid_identifier_with_expected_version_using_identity_map"
)
@pytest.mark.parametrize("version", [None, 6])
async def test_an_existing_stream(make_setup: MakeSetup, version: int | None) -> None:
    setup = make_setup()
    async with setup.store:
        stream_id = await setup.start()
        async with setup.session() as session:
            stream = await setup.fetch(session, stream_id, version)
            assert stream.aggregate == setup.expected(stream_id, "abbbcc")
            assert (stream.starting_version, stream.current_version) == (6, 6)
            stream.append(*letters("dd"))
            assert (stream.starting_version, stream.current_version) == (6, 8)
            await session.save_changes()
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, "abbbccdd")


@ports(
    *WRITING,
    names="fetch_existing_stream_for_writing_{}_identifier_with_expected_version_immediate_sad_path"
    " fetch_existing_stream_for_writing_{}_identifier_with_expected_version_sad_path_on_save_changes",
)
@ports(
    LIVE,
    names="fetch_existing_stream_for_writing_{}_identifier_with_expected_version_immediate_sad_path_in_batch"
    " fetch_existing_stream_for_writing_{}_identifier_with_expected_version_sad_path_on_save_changes_in_batch",
)
@pytest.mark.baseline(
    *(
        f"EventSourcingTests.{ASYNC}.fetch_existing_stream_for_writing_{name}"
        for name in (
            "Guid_identifier_with_expected_version_sad_path_on_save_changes_from_batch",
            "string_identifier_with_expected_version_immediate_sad_path_in_batch",
            "string_identifier_with_expected_version_sad_path_on_save_changes_in_batch",
        )
    ),
    *(
        f"EventSourcingTests.{INLINE}.fetch_existing_stream_for_writing_Guid_identifier_with_expected_version_{name}"
        for name in (
            "using_identity_map_immediate_sad_path",
            "using_identity_map_immediate_sad_path_in_batch",
            "using_identity_map_sad_path_on_save_changes",
        )
    ),
)
async def test_another_version_than_expected(make_setup: MakeSetup) -> None:
    setup = make_setup()
    async with setup.store:
        stream_id = await setup.start()
        async with setup.session() as session:
            for wrong in (5, 7):
                with pytest.raises(ConcurrencyError):
                    await setup.fetch(session, stream_id, wrong)
        async with setup.session() as session:
            stream = await setup.fetch(session, stream_id, 6)
            stream.append(*letters("e"))
            await setup.append(stream_id, "f")
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
        async with setup.session() as session:
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, "abbbccf")


@ports(
    *WRITING,
    names="fetch_existing_stream_exclusively_happy_path_for_writing_{}_identifier"
    " fetch_existing_stream_for_writing_{}_identifier_sad_path",
)
@pytest.mark.baseline(
    f"EventSourcingTests.{ASYNC}.fetch_existing_stream_exclusively_happy_path_for_writing_Guid_identifier_in_batch",
    f"EventSourcingTests.{ASYNC}.fetch_existing_stream_exclusively_happy_path_for_writing_string_identifier_in_batch",
    f"EventSourcingTests.{LIVE}.fetch_existing_stream_exclusively_happy_path_for_writing_Guid_identifier_in_batch",
)
async def test_an_exclusive_stream(make_setup: MakeSetup) -> None:
    setup = make_setup()
    async with setup.store:
        stream_id = await setup.start()
        async with setup.session() as session:
            stream = await setup.lock(session, stream_id)
            assert stream.aggregate == setup.expected(stream_id, "abbbcc")
            async with setup.session(options=SessionOptions(timeout=timedelta(seconds=1))) as blocked:
                with pytest.raises(StreamLockedError, match=str(stream_id)):
                    await setup.lock(blocked, stream_id)
                # The session can still be used.
                free = await setup.start("a")
                assert (await setup.lock(blocked, free)).aggregate == setup.expected(free, "a")
            stream.append(*letters("d"))
            await session.save_changes()
        async with setup.session() as session:
            assert (await setup.lock(session, stream_id)).aggregate == setup.expected(stream_id, "abbbccd")


@pytest.mark.baseline(
    *(f"EventSourcingTests.{ASYNC}.fetch_existing_stream_for_writing_{i}_identifier_multi_tenanted" for i in IDS),
    *(f"EventSourcingTests.{INLINE}.fetch_existing_stream_for_writing_{i}_identifier_multi_tenanted" for i in IDS),
)
async def test_the_same_id_for_two_tenants(make_setup: MakeSetup) -> None:
    setup = make_setup(tenancy=TenancyStyle.CONJOINED)
    async with setup.store:
        stream_id = await setup.start("aab", tenant="one")
        await setup.append(stream_id, "c", tenant="two")
        for tenant, text in (("one", "aab"), ("two", "c")):
            async with setup.session(tenant=tenant) as session:
                stream = await setup.fetch(session, stream_id)
                assert stream.aggregate == setup.expected(stream_id, text)
                stream.append(*letters("z"))
                await session.save_changes()
                assert await setup.latest(session, stream_id) == setup.expected(stream_id, f"{text}z")
        async with setup.session(tenant="three") as session:
            assert (await setup.fetch(session, stream_id)).aggregate is None


@ports(
    ASYNC,
    names="fetch_aggregate_that_is_completely_caught_up fetch_aggregate_that_is_completely_caught_up_in_batch"
    " fetch_aggregate_that_is_completely_caught_up_with_no_version_supplied"
    " fetch_aggregate_that_is_completely_caught_up_with_no_version_supplied_in_batch"
    " fetch_aggregate_that_is_completely_caught_up_use_exclusive_locks"
    " fetch_aggregate_that_is_in_progress fetch_aggregate_that_is_in_progress_in_batch"
    " override_the_optimistic_concurrency_on_projected_document"
    " override_the_optimistic_concurrency_on_projected_document_in_batch",
)
@pytest.mark.parametrize("how", ["version", "no version", "exclusive"])
async def test_a_snapshot_that_may_be_behind(make_setup: MakeSetup, how: str) -> None:
    setup = make_setup()

    async def fetch(session: DocumentSession, version: int) -> EventStream[AnyTally]:
        if how == "exclusive":
            return await setup.lock(session, stream_id)
        return await setup.fetch(session, stream_id, version if how == "version" else None)

    async with setup.store:
        stream_id = await setup.start()
        await setup.catch_up()
        async with setup.session() as session:
            # A session that knows the snapshot already must not take it for the current state later.
            await session.load(setup.model, stream_id)
            stream = await fetch(session, 6)
            assert (stream.aggregate, stream.current_version) == (setup.expected(stream_id, "abbbcc"), 6)
            stream.append(*letters("e"))
            await session.save_changes()

            await setup.append(stream_id, "abbb")
            stream = await fetch(session, 11)
            assert (stream.aggregate, stream.current_version) == (setup.expected(stream_id, "abbbcceabbb"), 11)
            await session.save_changes()
            await setup.catch_up()
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, "abbbcceabbb")


@ports(LIVE, names="fetch_new_stream_for_writing_twice_{}_identifier")
async def test_fetching_a_new_stream_twice(make_setup: MakeSetup) -> None:
    setup = make_setup()
    async with setup.store, setup.session() as session:
        stream_id = setup.new_id()
        await setup.fetch(session, stream_id)
        second = await setup.fetch(session, stream_id)
        assert second.current_version == 0
        session.events.append(stream_id, *letters("a"))
        second.append(*letters("b"))
        await session.save_changes()
        assert await setup.latest(session, stream_id) == setup.expected(stream_id, "ab")


@ports(LIVE, names="work_correctly_with_multiple_calls work_correctly_for_multiple_calls_with_identity_map")
async def test_the_last_fetch_says_which_version_is_expected(make_setup: MakeSetup) -> None:
    setup = make_setup()
    async with setup.store:
        stream_id = await setup.start("aaa")
        async with setup.session() as session:
            first = await setup.fetch(session, stream_id)
            assert first.aggregate == setup.expected(stream_id, "aaa")
            await setup.append(stream_id, "aa")
            second = await setup.fetch(session, stream_id)
            assert second.aggregate == setup.expected(stream_id, "aaaaa")
            session.events.append(stream_id, *letters("a"))
            await session.save_changes()
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, "aaaaaa")


@pytest.mark.parametrize("when", ["before", "after"])
async def test_a_decision_on_an_older_state_is_refused(make_setup: MakeSetup, when: str) -> None:
    setup = make_setup()
    async with setup.store:
        stream_id = await setup.start("aaa")
        async with setup.session() as session:
            first = await setup.fetch(session, stream_id)
            if when == "before":
                first.append(*letters("b"))
            await setup.append(stream_id, "aa")
            await setup.fetch(session, stream_id)
            if when == "after":
                first.append(*letters("b"))
            with pytest.raises(ConcurrencyError):
                await session.save_changes()


@pytest.mark.parametrize("cached", [False, True])
async def test_many_rounds_in_one_session(make_setup: MakeSetup, *, cached: bool) -> None:
    setup = make_setup()
    if cached:
        setup.store.events.cache_for_writing(setup.model)
    async with setup.store:
        stream_id, text = await setup.start("a"), "a"
        async with setup.session() as session:
            for number, letter in enumerate("bcdbcd"):
                if number == 2:
                    await setup.catch_up()
                stream = await setup.fetch(session, stream_id)
                assert stream.aggregate == setup.expected(stream_id, text)
                stream.append(*letters(letter))
                await session.save_changes()
                await setup.append(stream_id, "x")
                text += letter + "x"
                assert await setup.latest(session, stream_id) == setup.expected(stream_id, text)


@ports(
    LIVE,
    names="helpful_exception_when_id_type_is_mismatched_1 helpful_exception_when_id_type_is_mismatched_2",
)
async def test_the_wrong_type_of_id(make_setup: MakeSetup) -> None:
    setup = make_setup()
    wrong: Any = uuid4() if setup.is_string else "not a uuid"
    async with setup.store, setup.session() as session:
        for fetch in (setup.fetch, setup.lock, setup.latest):
            with pytest.raises(ConfigurationError, match="stream ids"):
                await fetch(session, wrong)


@pytest.mark.baseline(
    *(
        f"EventSourcingTests.{WRITE}.write_{how}_aggregate_happy_path_{sync}"
        for how in ("to_Guid", "to_string", "exclusively_to_string", "exclusive_to_Guid", "to_Guid_exclusively")
        for sync in ("sync", "async")
        if (how, sync) not in (("exclusive_to_Guid", "async"), ("to_Guid_exclusively", "sync"))
    ),
    *(
        f"EventSourcingTests.{WRITE}.write_to_{i}_aggregate_happy_path_{sync}_with_expected_version"
        for i in IDS
        for sync in ("sync", "async")
    ),
)
@pytest.mark.parametrize("how", ["version", "no version", "exclusive"])
async def test_write_to_aggregate(make_setup: MakeSetup, how: str) -> None:
    setup = make_setup()
    async with setup.store:
        stream_id = await setup.start()
        async with setup.session() as session:
            events = session.events
            async with (
                events.write_exclusively_to_aggregate(setup.model, stream_id)
                if how == "exclusive"
                else events.write_to_aggregate(setup.model, stream_id, expected_version=6 if how == "version" else None)
            ) as stream:
                assert (stream.aggregate, stream.current_version) == (setup.expected(stream_id, "abbbcc"), 6)
                stream.append(*letters("e"))
        async with setup.session() as session:
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, "abbbcce")


@ports(
    TWICE,
    names="fetch_latest_twice fetch_for_writing_twice fetch_for_writing_with_an_expected_version_twice"
    " fetch_for_exclusive_writing_twice batched_fetch_after_a_direct_one an_append_between_the_fetches_is_applied_once"
    " a_document_the_caller_loaded_first_is_not_changed_by_a_fetch"
    " a_snapshot_that_moves_between_the_fetches_is_read_again",
)
@pytest.mark.parametrize("mutable", [False, True])
async def test_each_event_counts_once_however_often_it_is_fetched(make_setup: MakeSetup, *, mutable: bool) -> None:
    setup = make_setup(mutable=mutable)
    async with setup.store:
        stream_id = await setup.start("aa")
        await setup.catch_up()
        await setup.append(stream_id, "aa")
        async with setup.session() as session:
            loaded = await session.load(setup.model, stream_id)
            before = loaded.model_copy(deep=True) if loaded else None
            four = setup.expected(stream_id, "aaaa")
            for batched in (False, setup.batched, setup.batched):
                setup.batched = batched
                assert await setup.latest(session, stream_id) == four
                assert (await setup.fetch(session, stream_id)).aggregate == four
                assert (await setup.fetch(session, stream_id, 4)).aggregate == four
                assert (await setup.lock(session, stream_id)).aggregate == four
            assert loaded == before
            await session.save_changes()

            for text in ("aaaaa", "aaaaaa"):
                await setup.append(stream_id, "a")
                assert await setup.latest(session, stream_id) == setup.expected(stream_id, text)
                assert (await setup.fetch(session, stream_id)).aggregate == setup.expected(stream_id, text)
                await setup.catch_up()
                assert await setup.latest(session, stream_id) == setup.expected(stream_id, text)


@pytest.mark.baseline(
    *(
        f"EventSourcingTests.fetch_latest_append_mode_matrix.{lifecycle}_aggregate_fetches_latest{ids}"
        for lifecycle in ("live", "inline", "async")
        for ids in ("", "_with_string_identifier")
        if lifecycle != "async" or not ids
    ),
    "EventSourcingTests.fetch_latest_append_mode_matrix.inline_aggregate_fetches_latest_after_appending_more_events",
    *(
        f"EventSourcingTests.fetch_latest_{cls}_aggregate.from_{name}"
        for cls, names in {
            "async": "no_current_activity_guid_centric no_current_activity_guid_centric_as_batch"
            " no_current_activity_string_centric no_current_activity_string_centric_from_batch"
            " after_fetch_for_writing_guid_centric_brand_new_1"
            " after_fetch_for_writing_guid_centric_brand_new_1_from_batch"
            " after_fetch_for_writing_guid_centric_brand_existing"
            " after_fetch_for_writing_guid_centric_brand_existing_from_batch"
            " after_fetch_for_writing_string_centric_brand_new"
            " after_fetch_for_writing_string_centric_brand_new_with_batch"
            " after_fetch_for_writing_string_centric_existing"
            " after_fetch_for_writing_string_centric_existing_with_batch",
            "live": "no_current_activity_guid_centric no_current_activity_guid_centric_in_batch"
            " no_current_activity_string_centric no_current_activity_string_centric_in_batch"
            " after_fetch_for_writing_guid_centric_brand_new_with_optimization"
            " after_fetch_for_writing_guid_centric_brand_existing_with_optimization"
            " after_fetch_for_writing_string_centric_brand_new"
            " after_fetch_for_writing_string_centric_existing",
            "inline": "no_current_activity_guid_centric no_current_activity_guid_centric_in_batch"
            " no_current_activity_string_centric no_current_activity_string_centric_in_batch"
            " after_fetch_for_writing_guid_centric_brand_new after_fetch_for_writing_guid_centric_brand_existing"
            " after_fetch_for_writing_string_centric_brand_new"
            " after_fetch_for_writing_string_centric_brand_new_in_batch"
            " after_fetch_for_writing_string_centric_existing"
            " after_fetch_for_writing_string_centric_existing_in_batch",
        }.items()
        for name in names.split()
    ),
    "EventSourcingTests.fetch_latest_async_aggregate.fetch_latest_immutable_aggregate_running_inline",
    "EventSourcingTests.fetch_latest_async_aggregate.fetch_latest_immutable_aggregate_running_inline_and_identity_map",
)
@pytest.mark.parametrize("mutable", [False, True])
@pytest.mark.parametrize("is_new", [False, True])
async def test_the_latest_state(make_setup: MakeSetup, *, is_new: bool, mutable: bool) -> None:
    setup = make_setup(mutable=mutable)
    async with setup.store:
        async with setup.session() as session:
            assert await setup.latest(session, setup.new_id()) is None
        text = "" if is_new else "abbccc"
        stream_id = setup.new_id() if is_new else await setup.start(text)
        async with setup.session() as session:
            if text:
                assert await setup.latest(session, stream_id) == setup.expected(stream_id, text)
            (await setup.fetch(session, stream_id)).append(*letters("dd"))
            await session.save_changes()
            # In this session, and in one that knows nothing yet
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, f"{text}dd")
            await setup.append(stream_id, "e")
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, f"{text}dde")
        async with setup.session() as session:
            assert await setup.latest(session, stream_id) == setup.expected(stream_id, f"{text}dde")


class Totals(BaseModel):
    id: str
    count: int = 0


class TotalsByLetter(MultiStreamProjection[Totals]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Added, lambda event: event.letter)

    def evolve(self, totals: Totals | None, identity: str, event: Event[Added]) -> Totals:
        return Totals(id=identity, count=(totals.count if totals else 0) + len(event.data.letter))


@ports(LIVE, names="warn_if_trying_to_fetch_multi_stream_projection")
async def test_documents_of_many_streams_have_no_stream_to_fetch(make_setup: MakeSetup) -> None:
    setup = make_setup()
    setup.store.projections.add(TotalsByLetter(), ProjectionLifecycle.ASYNC)
    async with setup.store, setup.session() as session:
        for read in (session.events.fetch_for_writing, session.events.fetch_latest):
            with pytest.raises(ConfigurationError, match="Totals"):
                await read(Totals, setup.new_id())
