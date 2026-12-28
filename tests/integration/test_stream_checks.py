"""Versions that a save checks, what listeners learn about events, and ids of the wrong kind. From
``EventSourcingTests``."""

from collections.abc import AsyncIterator, Callable
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeSet,
    ConcurrencyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    SessionListener,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases

VERSIONS = "EventSourcingTests.assert_stream_version"
OBSERVED = "EventSourcingTests.event_append_observation"
IDENTITY = "EventSourcingTests.Bug_6462_fetch_stream_state_asserts_stream_identity"


class Added(BaseModel):
    amount: int = 1


class Account(BaseModel):
    id: UUID | str
    total: int = 0

    @applies
    def on_added(self, event: Added) -> None:
        self.total += event.amount


class Watcher(SessionListener):
    def __init__(self) -> None:
        self.seen: list[ChangeSet] = []

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self.seen.append(changes)


@pytest.fixture(params=StreamIdentity)
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"checks_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=request.param,
        tenancy=TenancyStyle.CONJOINED,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


def new_id(store: DocumentStore) -> UUID | str:
    return uuid4() if store.options.stream_identity is StreamIdentity.GUID else f"account/{uuid4()}"


@pytest.mark.baseline(
    f"{VERSIONS}.happy_path_version_matches_Guid_identifier",
    f"{VERSIONS}.happy_path_version_matches_string_identifier",
    f"{VERSIONS}.sad_path_version_mismatch_Guid_identifier",
    f"{VERSIONS}.sad_path_version_mismatch_string_identifier",
    f"{VERSIONS}.sad_path_stream_does_not_exist_Guid_identifier",
    f"{VERSIONS}.sad_path_stream_does_not_exist_string_identifier",
)
async def test_versions_without_new_events(store: DocumentStore) -> None:
    """A stream from which nothing followed is still checked if the decision depends on it."""
    stream = new_id(store)
    async with store.lightweight_session(tenant="a") as other, store.lightweight_session(tenant="a") as session:
        other.events.append(stream, Added(), Added())
        await other.save_changes()

        unchanged = await session.events.fetch_for_writing(Account, stream)
        unchanged.always_enforce_consistency = True
        await session.save_changes()

        stale = await session.events.fetch_for_writing(Account, stream)
        stale.always_enforce_consistency = True
        other.events.append(stream, Added())
        await other.save_changes()
        with pytest.raises(ConcurrencyError) as caught:
            await session.save_changes()
        for part in (str(stream), "2", "3"):
            assert part in str(caught.value)
        session.eject_all_pending_changes()

        gone = await session.events.fetch_for_writing(Account, stream)
        gone.always_enforce_consistency = True
        await store.clean.delete_all_event_data()
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@pytest.mark.baseline(
    f"{OBSERVED}.observer_receives_the_appended_events_with_metadata",
    f"{OBSERVED}.observer_carries_the_stream_key_for_string_identified_streams",
    f"{OBSERVED}.observer_carries_the_tenant_id_when_multi_tenanted",
    f"{OBSERVED}.observer_does_not_fire_when_no_events_are_appended",
)
async def test_listeners_learn_of_events(store: DocumentStore) -> None:
    watcher, stream = Watcher(), new_id(store)
    async with store.lightweight_session(tenant="acme", listeners=[watcher]) as session:
        await session.save_changes()
        assert watcher.seen == []
        session.events.append(stream, Added(amount=1), Added(amount=2))
        await session.save_changes()
        [changes] = watcher.seen
        assert [event.data for event in changes.events] == [Added(amount=1), Added(amount=2)]
        assert [(event.stream_id, event.version, event.tenant_id) for event in changes.events] == [
            (stream, 1, "acme"),
            (stream, 2, "acme"),
        ]
        assert [event.type_name for event in changes.events] == ["added"] * 2
        stored = await session.events.fetch_stream(stream)
        assert [(event.id, event.sequence, event.timestamp) for event in changes.events] == [
            (event.id, event.sequence, event.timestamp) for event in stored
        ]


@pytest.mark.baseline(
    f"{IDENTITY}.the_guid_overload_on_a_string_store_names_the_stream_identity_setting",
    f"{IDENTITY}.the_guid_overload_through_the_read_only_event_store_on_a_string_store_names_the_setting",
    f"{IDENTITY}.the_batched_guid_overload_on_a_string_store_names_the_stream_identity_setting",
    f"{IDENTITY}.the_string_overload_on_a_guid_store_names_the_stream_identity_setting",
    f"{IDENTITY}.the_string_overload_through_the_read_only_event_store_on_a_guid_store_names_the_setting",
    f"{IDENTITY}.the_batched_string_overload_on_a_guid_store_names_the_stream_identity_setting",
    f"{IDENTITY}.the_matching_overloads_still_find_their_streams",
    f"{IDENTITY}.the_guid_overloads_on_a_guid_store_still_find_their_streams",
)
async def test_ids_of_the_other_kind(store: DocumentStore) -> None:
    stream = new_id(store)
    wrong: UUID | str = uuid4() if isinstance(stream, str) else "account"
    async with store.lightweight_session(tenant="a") as session:
        session.events.append(stream, Added())
        await session.save_changes()
    async with store.query_session(tenant="a") as query:
        state = await query.events.fetch_stream_state(stream)
        [batched] = await query.batch(query.events.fetch_stream_state(stream))
        assert state is not None
        assert state == batched
        assert (state.id, state.version) == (stream, 1)
        reads: list[Callable[[], Any]] = [
            lambda: query.events.fetch_stream_state(wrong),
            lambda: query.batch(query.events.fetch_stream_state(wrong)),
        ]
        for read in reads:
            with pytest.raises(ConfigurationError, match="stream_identity"):
                await read()
