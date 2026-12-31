"""Reading streams and aggregates again and again in one session. From ``EventSourcingTests``."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal, Self
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncCursor
from pydantic import BaseModel, Field, TypeAdapter

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from pymarten.events.registry import EventRegistry
from tests.database import MartenDatabases
from tests.loose import fields

type MakeStore = Callable[..., DocumentStore]


class Started(BaseModel):
    pass


class Bumped(BaseModel):
    note: str = ""


class Replaced(BaseModel):
    pass


class Mutable(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def bump(self, _: Bumped) -> None:
        self.count += 1

    @applies
    def replace(self, _: Replaced) -> Self:
        return type(self)(id=self.id, count=self.count)

    @applies
    def start(self, _: Started) -> None:
        pass


class Frozen(BaseModel, frozen=True):
    id: UUID
    count: int = 0

    @applies
    def bump(self, _: Bumped) -> Self:
        return self.model_copy(update={"count": self.count + 1})

    @applies
    def replace(self, _: Replaced) -> Self:
        return self.model_copy()

    @applies
    def start(self, _: Started) -> Self:
        return self


class Keyed(BaseModel):
    id: str
    count: int = 0

    @applies
    def bump(self, _: Bumped) -> None:
        self.count += 1


@pytest.fixture
def make_store(marten_databases: MartenDatabases) -> MakeStore:
    def make(**settings: Any) -> DocumentStore:  # noqa: ANN401
        options = StoreOptions(schema=f"reads_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, **settings)
        return DocumentStore(marten_databases.empty(), options)

    return make


def baseline(suite: str, names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"EventSourcingTests.{suite}.{name}" for name in names.split()))


@baseline(
    "reading_after_fetch_for_writing_in_the_same_session",
    """
    project_latest_applies_the_appended_event_once project_latest_answers_the_same_when_called_twice
    project_latest_after_fetch_latest_applies_the_appended_event_once
    committing_after_project_latest_leaves_the_aggregate_counted_once
    fetch_latest_answers_the_same_when_called_twice_after_the_commit
    fetch_latest_answers_the_same_twice_when_an_event_replaces_the_aggregate
    project_latest_applies_an_event_appended_after_the_commit
    fetch_latest_after_the_commit_returns_the_committed_aggregate
    """,
)
@pytest.mark.parametrize("aggregate", [Mutable, Frozen])
@pytest.mark.parametrize("lifecycle", [None, *SnapshotLifecycle])
@pytest.mark.parametrize("kind", ["lightweight", "identity", "dirty_tracked"])
async def test_every_event_counts_once(
    make_store: MakeStore, aggregate: type[Mutable | Frozen], lifecycle: SnapshotLifecycle | None, kind: str
) -> None:
    store = make_store()
    if lifecycle:
        store.projections.snapshot(aggregate, lifecycle)
    async with store:
        stream_id = uuid4()
        async with store.lightweight_session() as session:
            session.events.start_stream(stream_id, Started(), Bumped(), aggregate=aggregate)
            await session.save_changes()

        async def latest(session: Any) -> int:  # noqa: ANN401
            found = await session.events.fetch_latest(aggregate, stream_id)
            return int(found.count)

        async def projected(session: Any) -> int:  # noqa: ANN401
            found = await session.events.project_latest(aggregate, stream_id)
            return int(found.count)

        async with getattr(store, f"{kind}_session")() as session:
            stream = await session.events.fetch_for_writing(aggregate, stream_id)
            assert stream.aggregate.count == 1
            stream.append(Bumped(), Replaced())
            assert [await projected(session), await projected(session)] == [2, 2]
            await latest(session)
            assert await projected(session) == 2
            await session.save_changes()
            assert [await latest(session), await latest(session)] == [2, 2]
            session.events.append(stream_id, Bumped())
            assert [await projected(session), await projected(session)] == [3, 3]
            await session.save_changes()
            assert await latest(session) == 3
            again = await session.events.fetch_for_writing(aggregate, stream_id)
            assert again.aggregate.count == 3
        async with store.query_session() as query:
            assert await latest(query) == 3


@baseline(
    "empty_stream_identity_is_not_a_wildcard",
    """
    the_batched_fetch_of_the_empty_guid_reads_nothing_when_there_is_no_such_stream
    the_batched_fetch_of_an_empty_or_null_key_reads_nothing
    the_batched_fetch_latest_of_an_empty_or_null_key_does_not_fold_the_whole_store
    fetching_an_empty_or_null_key_for_writing_is_refused
    """,
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_an_empty_id_is_no_stream(make_store: MakeStore, identity: StreamIdentity) -> None:
    async with make_store(stream_identity=identity) as store, store.lightweight_session() as session:
        is_guid = identity is StreamIdentity.GUID
        aggregate, empty, used = (Mutable, UUID(int=0), uuid4()) if is_guid else (Keyed, "", "a")
        session.events.start_stream(used, Bumped())
        await session.save_changes()
        events = session.events
        assert await events.fetch_stream(empty) == []
        assert await events.fetch_stream_state(empty) is None
        assert await events.fetch_latest(aggregate, empty) is None
        assert await session.batch(events.fetch_stream(empty), events.fetch_latest(aggregate, empty)) == ([], None)
        for refused in (events.fetch_for_writing, events.fetch_for_exclusive_writing, events.compact_stream):
            with pytest.raises(ValueError, match="empty id"):
                await refused(aggregate, empty)
        with pytest.raises(ValueError, match="empty id"):
            events.append(empty, Bumped())


@pytest.mark.compliance(
    "EventDataMaskingCompliance.a_live_stream_is_still_masked_by_a_store_that_reads_archived_events",
    "EventDataMaskingCompliance.an_event_filter_can_name_the_archived_events_on_their_own",
    "EventDataMaskingCompliance.an_event_filter_can_still_rule_the_archived_events_out",
    "EventDataMaskingCompliance.the_mask_survives_unarchiving_the_stream",
)
@baseline(
    "masking_archived_events",
    """
    include_stream_by_guid_reaches_an_archived_stream include_stream_by_guid_with_a_filter_reaches_an_archived_stream
    include_events_reaches_an_archived_stream include_events_can_still_name_the_archived_events_on_its_own
    include_events_can_still_rule_the_archived_events_out a_live_stream_is_still_masked
    an_archived_stream_is_masked_under_archive_partitioning
    """,
)
@pytest.mark.parametrize("partitions", [False, True])
async def test_archived_events_are_masked(make_store: MakeStore, *, partitions: bool) -> None:
    e = fields(Event)
    store = make_store(partition_archived_streams=partitions, event_metadata=True)
    store.events.add_masking_rule(Bumped, lambda _: Bumped(note="***"))
    async with store, store.lightweight_session() as session:
        live, archived = uuid4(), uuid4()
        for stream_id in (live, archived):
            session.events.start_stream(stream_id, Bumped(note="a"), Started())
        await session.save_changes()
        session.events.archive_stream(archived)
        await session.save_changes()

        async def notes(stream_id: UUID) -> str:
            query = session.events.query_all_raw_events().include_archived().where(e.stream_id == stream_id)
            return next(event.data.note for event in await query.to_list() if isinstance(event.data, Bumped))

        assert await store.apply_event_data_masking(e.stream_id == archived, ~e.is_archived) == 0
        assert await store.apply_event_data_masking(e.is_archived) == 1
        assert [await notes(live), await notes(archived)] == ["a", "***"]
        assert await store.apply_event_data_masking(e.stream_id.in_([live, archived]), headers={"by": "me"}) == 2
        assert await notes(live) == "***"
        [event] = await session.events.query_all_raw_events().only_archived().where(e.version == 1).to_list()
        assert (event.is_archived, event.headers) == (True, {"by": "me"})
        assert await store.apply_event_data_masking(~e.is_archived) == 1
        session.events.unarchive_stream(archived)
        await session.save_changes()
        assert [event.data for event in await session.events.fetch_stream(archived)] == [Bumped(note="***"), Started()]


@pytest.mark.compliance(
    "EventDataMaskingCompliance.an_event_filter_can_name_one_subjects_archived_events",
    "EventDataMaskingCompliance.an_included_stream_with_a_filter_reaches_archived_events",
    "EventDataMaskingCompliance.an_included_string_stream_is_masked_after_it_is_archived",
    "EventDataMaskingCompliance.only_the_named_tenants_archived_stream_is_masked",
)
@baseline(
    "masking_archived_events",
    """
    include_stream_by_key_reaches_an_archived_stream include_stream_by_key_with_a_filter_reaches_an_archived_stream
    include_events_can_name_one_subjects_archived_events only_the_named_tenants_archived_stream_is_masked
    a_skipped_event_on_a_stream_is_masked naming_a_stream_with_the_wrong_identity_type_is_still_refused
    """,
)
@pytest.mark.parametrize("skipped", [False, True])
async def test_masking_streams_of_tenants(make_store: MakeStore, *, skipped: bool) -> None:
    e = fields(Event)
    store = make_store(stream_identity=StreamIdentity.STRING, tenancy=TenancyStyle.CONJOINED)
    store.events.add_masking_rule(Bumped, lambda _: Bumped(note="***"))
    async with store:
        for tenant in ("red", "blue"):
            async with store.lightweight_session(tenant=tenant) as session:
                for stream_id in ("a", "b"):
                    session.events.start_stream(stream_id, Bumped(note="secret"), Bumped(note="secret"))
                await session.save_changes()
                if skipped:
                    events = await session.events.query_all_raw_events().to_list()
                    await store.mark_events_as_skipped([event.sequence for event in events], tenant=tenant)
                else:
                    session.events.archive_stream("a")
                    session.events.archive_stream("b")
                    await session.save_changes()

        async def notes(tenant: str, stream_id: str) -> list[str]:
            async with store.query_session(tenant=tenant) as session:
                query = session.events.query_all_raw_events().include_archived().where(e.stream_id == stream_id)
                return [event.data.note for event in await query.to_list() if isinstance(event.data, Bumped)]

        assert await store.apply_event_data_masking(e.stream_id == "a", e.version == 1, tenant="red") == 1
        assert await notes("red", "a") == ["***", "secret"]
        assert await store.apply_event_data_masking(e.stream_id == "a", tenant="red") == 2
        assert await notes("red", "a") == ["***", "***"]
        assert [await notes("red", "b"), await notes("blue", "a")] == [["secret"] * 2] * 2
        with pytest.raises((ConfigurationError, TypeError)):
            await store.apply_event_data_masking(e.stream_id == uuid4(), tenant="red")


@baseline(
    "overriding_metadata",
    """
    capture_user_name_information override_timestamp_on_start override_timestamp_on_start_with_wrapper
    override_timestamp_on_append override_timestamp_on_append_with_wrapper override_event_id_on_start
    override_correlation_and_causation set_header_on_individual_events
    override_header_on_event_with_as_type_then_get_header_but_declared_as_object
    """,
)
@baseline(
    "flexible_event_metadata",
    """
    check_metadata_correlation_id_enabled check_search_with_correlation_id check_metadata_correlation_id_disabled
    check_metadata_causation_id_enabled check_search_with_causation_id check_metadata_causation_id_disabled
    check_user_defined_metadata_enabled check_user_defined_metadata_disabled check_user_defined_metadata_not_exists
    check_flexible_metadata_with_all_enabled enable_all_also_enables_the_user_name
    query_all_raw_events_with_headers_enabled check_writing_empty_headers_system_text_json
    """,
)
@pytest.mark.parametrize("recorded", [False, True])
async def test_metadata_of_events(make_store: MakeStore, *, recorded: bool) -> None:
    e = fields(Event)
    async with make_store(event_metadata=recorded) as store, store.lightweight_session() as session:
        session.metadata.correlation_id = "of the session"
        session.metadata.causation_id = "cause"
        session.metadata.last_modified_by = "somebody"
        long_ago, own_id = datetime(2020, 1, 2, tzinfo=UTC), uuid4()
        stream_id = session.events.start_stream(None, NewEvent(Started(), timestamp=long_ago, id=own_id))
        if not recorded:
            await session.save_changes()
            [event] = await session.events.fetch_stream(stream_id)
            assert (event.id, event.timestamp) == (own_id, long_ago)
            assert (event.correlation_id, event.causation_id, event.user_name, event.headers) == (None,) * 4
            return
        session.metadata.headers["source"] = "session"
        own: Literal["own"] = "own"
        new = NewEvent(Bumped(), correlation_id=own, causation_id=own, user_name=own, headers={"source": 5, "x": [1]})
        session.events.append(stream_id, Bumped(), new)
        await session.save_changes()
        session.metadata.headers.clear()
        session.events.append(stream_id, Bumped())
        await session.save_changes()
        first, second, third, fourth = await session.events.fetch_stream(stream_id)
        assert (first.id, first.timestamp) == (own_id, long_ago)
        assert second.timestamp > datetime.now(UTC) - timedelta(minutes=1)
        assert (second.correlation_id, second.causation_id, second.user_name) == (
            "of the session",
            "cause",
            "somebody",
        )
        assert second.headers == {"source": "session"}
        assert (third.correlation_id, third.causation_id, third.user_name) == (own, own, own)
        assert third.headers == {"source": 5, "x": [1]}
        assert not fourth.headers
        query = session.events.query_all_raw_events().order_by(e.version).select(e.version)
        assert await query.where(e.correlation_id == "of the session").to_list() == [1, 2, 4]
        assert await query.where(e.causation_id == own).to_list() == [3]
        assert await query.where(e.user_name == "somebody").to_list() == [1, 2, 4]


@baseline(
    "inline_snapshot_reads_when_starting_streams",
    """
    starting_a_stream_does_not_look_for_an_existing_snapshot
    appending_to_an_existing_stream_still_loads_its_snapshot
    a_start_and_an_append_in_one_commit_load_only_the_appended_snapshot
    starting_a_stream_with_an_existing_id_still_fails_and_leaves_the_snapshot_alone
    """,
)
@pytest.mark.parametrize("kind", ["lightweight", "identity", "dirty_tracked"])
async def test_only_existing_snapshots_are_read(
    make_store: MakeStore, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    store = make_store()
    store.projections.snapshot(Mutable, SnapshotLifecycle.INLINE)
    reads: list[str] = []
    execute = AsyncCursor.execute

    async def note(self: AsyncCursor[Any], query: Any, *args: Any, **options: Any) -> AsyncCursor[Any]:  # noqa: ANN401
        text = query if isinstance(query, str) else query.as_string(self) if hasattr(query, "as_string") else ""
        if text.lstrip().lower().startswith("select") and "mt_doc_mutable" in text:
            reads.append(text)
        return await execute(self, query, *args, **options)

    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        monkeypatch.setattr(AsyncCursor, "execute", note)

        async def save(started: UUID | None, appended: UUID | None) -> int:
            reads.clear()
            async with getattr(store, f"{kind}_session")() as session:
                if started:
                    session.events.start_stream(started, Started(), Bumped())
                if appended:
                    session.events.append(appended, Bumped())
                await session.save_changes()
            return len(reads)

        first, second = uuid4(), uuid4()
        assert await save(first, None) == 0
        assert await save(None, first) == 1
        assert await save(second, first) == 1
        with pytest.raises(StreamAlreadyExistsError):
            await save(second, None)
        async with store.query_session() as query:
            found = await query.load_many(Mutable, [first, second])
            assert {aggregate.id: aggregate.count for aggregate in found} == {first: 3, second: 1}


class Named(BaseModel):
    name: str


class Joined(Named):
    friends: list[str] = []


def hide_name(event: Named) -> None:
    event.name = "***"


def hide_friends(event: Joined) -> Joined:
    return event.model_copy(update={"friends": ["***"] * len(event.friends)})


@baseline(
    "removing_protected_information",
    """
    miss_on_masking match_exactly_on_event_type match_exactly_on_event_type_when_record apply_with_contra_variance
    every_matching_rule_runs_not_just_the_first every_matching_rule_runs_regardless_of_registration_order
    """,
)
@pytest.mark.parametrize("rules", [[(Named, hide_name), (Joined, hide_friends)]] * 2, ids=["base first", "base last"])
def test_every_rule_that_fits_hides_something(rules: list[Any], request: pytest.FixtureRequest) -> None:
    registry = EventRegistry()
    for event_type, rule in rules if "first" in request.node.name else reversed(rules):
        registry.add_masking_rule(event_type, rule)
    assert registry.mask(Bumped(note="open")) is None
    assert registry.mask(Named(name="Ann")) == Named(name="***")
    assert registry.mask(Joined(name="Ann", friends=["Bob", "Cid"])) == Joined(name="***", friends=["***", "***"])


@baseline(
    "removing_protected_information",
    """
    end_to_end_for_Guid_identified_stream_single_rule
    end_to_end_for_Guid_identified_stream_multiple_rules_and_single_stream
    end_to_end_for_Guid_identified_stream_multiple_rules_and_multiple_streams
    end_to_end_for_Guid_identified_stream_multiple_rules_and_through_filter
    end_to_end_for_string_identified_stream_multiple_rules_and_multiple_streams
    end_to_end_masking_by_guid_identified_stream_and_filter_within_stream
    end_to_end_masking_by_string_identified_stream_and_filter_within_stream
    """,
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_masked_events_keep_everything_else(make_store: MakeStore, identity: StreamIdentity) -> None:
    e = fields(Event)
    store = make_store(stream_identity=identity, event_metadata=True)
    store.events.add_masking_rule(Named, hide_name)
    store.events.add_masking_rule(Joined, hide_friends)
    async with store, store.lightweight_session() as session:
        first, second = (uuid4(), uuid4()) if identity is StreamIdentity.GUID else ("first", "second")
        session.metadata.headers["color"] = "blue"
        for stream_id in (first, second):
            session.events.start_stream(stream_id, Named(name="a"), Joined(name="b", friends=["c"]), Bumped(note="d"))
        await session.save_changes()

        async def stored(stream_id: UUID | str) -> list[tuple[BaseModel, Any]]:
            async with store.query_session() as query:
                return [(event.data, event.headers) for event in await query.events.fetch_stream(stream_id)]

        untouched = await stored(second)
        green = {"color": "green", "by": 1}
        named, _, bumped = untouched
        hidden = [(Named(name="***"), green), (Joined(name="***", friends=["***"]), green), bumped]

        only_second = [e.stream_id == first, e.version == 2]
        assert await store.apply_event_data_masking(*only_second, headers=green) == 1
        assert await stored(first) == [named, hidden[1], bumped]
        assert await store.apply_event_data_masking(e.stream_id == first, headers=green) == 2
        assert (await stored(first), await stored(second)) == (hidden, untouched)
        assert await store.apply_event_data_masking(e.type_name == "joined", headers=green) == 2
        assert await stored(second) == [named, hidden[1], bumped]
        assert await store.apply_event_data_masking(e.stream_id.in_([first, second]), headers=green) == 4
        assert (await stored(first), await stored(second)) == (hidden, hidden)


class Credited(BaseModel):
    kind: Literal["credited"] = "credited"
    amount: int


class Debited(BaseModel):
    kind: Literal["debited"] = "debited"
    amount: int


type AccountEvent = Annotated[Credited | Debited, Field(discriminator="kind")]


class Account(BaseModel):
    id: UUID
    balance: int = 0

    @applies
    def on_event(self, event: AccountEvent) -> None:
        match event:
            case Credited(amount=amount):
                self.balance += amount
            case Debited(amount=amount):
                self.balance -= amount


@pytest.mark.compliance(
    "EventAppendCompliance.an_apply_over_the_union_folds_live_and_inline",
    "EventAppendCompliance.registering_a_union_registers_its_cases",
)
@baseline(
    "union_event_tests",
    """
    an_appended_union_is_stored_as_its_case appending_to_an_existing_stream_unwraps_too
    live_aggregation_through_apply_of_the_union an_inline_snapshot_through_apply_of_the_union
    registering_a_union_registers_its_cases
    """,
)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.INLINE])
async def test_a_union_stands_for_its_event_types(make_store: MakeStore, lifecycle: SnapshotLifecycle | None) -> None:
    store = make_store()
    if lifecycle:
        store.projections.snapshot(Account, lifecycle)
    store.events.register(AccountEvent, Named | Joined)
    assert {store.events.type_for(name) for name in ("credited", "debited", "named", "joined")} == {
        Credited,
        Debited,
        Named,
        Joined,
    }
    with pytest.raises(ConfigurationError, match="not an event type"):
        store.events.register(Bumped | None)
    async with store, store.lightweight_session() as session:
        parsed: AccountEvent = TypeAdapter[AccountEvent](AccountEvent).validate_json('{"kind":"debited","amount":3}')
        stream_id = session.events.start_stream(None, Credited(amount=10))
        await session.save_changes()
        session.events.append(stream_id, parsed)
        await session.save_changes()
        events = await session.events.fetch_stream(stream_id)
        assert [(event.type_name, event.data) for event in events] == [
            ("credited", Credited(amount=10)),
            ("debited", Debited(amount=3)),
        ]
        account = await session.events.fetch_latest(Account, stream_id)
        assert account is not None
        assert account.balance == 7
