"""Reading streams and aggregates again and again in one session. From ``EventSourcingTests``."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Self
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
    fields,
)
from tests.database import MartenDatabases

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
