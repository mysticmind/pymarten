"""``project_latest_for_commit``: the state of an aggregate exactly as the save will leave it."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Self
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    NaturalKey,
    NewEvent,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    StreamVersionError,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

SUITE = "EventSourcingTests.project_latest_for_commit_tests"
PENDING = "EventSourcingTests.project_latest_tests"


def ports(*names: str, kinds: tuple[str, ...] = ("", "Live", "Async")) -> pytest.MarkDecorator:
    suites = [f"{key}{kind}FetchLatestCompliance" for key in ("", "StringKeyed") for kind in kinds]
    return pytest.mark.compliance(*(f"{suite}.project_latest_for_commit_{name}" for suite in suites for name in names))


class Label(RootModel[str], frozen=True):
    pass


class Started(BaseModel):
    origin: str


class Scanned(BaseModel):
    at: str


class _Shipment(BaseModel):
    """Copies the metadata of the last event."""

    label: Annotated[Label | None, NaturalKey()] = None
    scans: list[str] = []
    event_id: UUID | None = None
    event_version: int = 0
    changed: datetime | None = None
    changed_by: str | None = None
    correlation: str | None = None
    causation: str | None = None
    tenant: str | None = None
    headers: dict[str, Any] = {}

    @natural_key_source
    @staticmethod
    def label_of(event: Started) -> Label:
        return Label(event.origin)

    @classmethod
    def create(cls, event: Event[Started]) -> Self:
        shipment = cls.model_construct(id=event.stream_id, label=Label(event.data.origin), scans=[])
        shipment.track(event)
        return shipment

    @applies
    def scan(self, event: Event[Scanned]) -> None:
        self.scans.append(event.data.at)
        self.track(event)

    def track(self, event: Event[Any]) -> None:
        self.event_id, self.event_version = event.id, event.version
        self.changed, self.changed_by = event.timestamp, event.user_name
        self.correlation, self.causation = event.correlation_id, event.causation_id
        self.tenant, self.headers = event.tenant_id, dict(event.headers or {})


class Shipment(_Shipment):
    id: UUID


class KeyedShipment(_Shipment):
    id: str


class Clock:
    now = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=UTC)

    def __call__(self) -> datetime:
        self.now += timedelta(seconds=5)
        return self.now


class Depot:
    def __init__(self, store: DocumentStore) -> None:
        self.store = store
        self.by_guid = store.options.stream_identity is StreamIdentity.GUID
        self.tenant = "blue" if store.options.tenancy is TenancyStyle.CONJOINED else None
        self.model: type[Shipment | KeyedShipment] = Shipment if self.by_guid else KeyedShipment

    def new_id(self) -> StreamId:
        return uuid4() if self.by_guid else uuid4().hex

    def session(self) -> Any:  # noqa: ANN401
        return self.store.lightweight_session(tenant=self.tenant)

    async def started(self) -> StreamId:
        stream = self.new_id()
        async with self.session() as session:
            session.events.start_stream(stream, Started(origin=str(stream)), Scanned(at="York"))
            await session.save_changes()
        return stream

    async def scan(self, stream: StreamId, at: str) -> None:
        async with self.session() as session:
            session.events.append(stream, Scanned(at=at))
            await session.save_changes()

    async def assert_is_what_was_saved(self, returned: BaseModel | None, stream: StreamId) -> None:
        assert returned is not None
        async with self.session() as session:
            assert await session.events.aggregate_stream(self.model, stream) == returned
            assert await session.events.fetch_latest(self.model, stream) == returned


def stamp(session: DocumentSession, what: str) -> None:
    metadata = session.metadata
    metadata.last_modified_by, metadata.correlation_id = f"user-{what}", f"correlation-{what}"
    metadata.causation_id, metadata.headers["when"] = f"causation-{what}", what


@pytest.fixture(params=ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
def lifecycle(request: pytest.FixtureRequest) -> Any:  # noqa: ANN401
    return request.param


@pytest.fixture(params=[(StreamIdentity.GUID, TenancyStyle.SINGLE), (StreamIdentity.STRING, TenancyStyle.CONJOINED)])
async def depot(
    request: pytest.FixtureRequest, marten_databases: MartenDatabases, lifecycle: ProjectionLifecycle
) -> AsyncIterator[Depot]:
    identity, tenancy = request.param
    options = StoreOptions(
        stream_identity=identity,
        tenancy=tenancy,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        clock=Clock(),
        event_metadata=True,
    )
    async with DocumentStore(marten_databases.new(options), options) as store:
        found = Depot(store)
        if lifecycle is not ProjectionLifecycle.LIVE:
            store.projections.snapshot(found.model, SnapshotLifecycle[lifecycle.name])
        yield found


@ports("returns_the_aggregate_the_commit_writes", "keeps_the_values_the_call_assigned")
@pytest.mark.baseline(
    f"{SUITE}.returns_the_aggregate_the_commit_writes",
    f"{SUITE}.the_commit_keeps_the_values_the_call_assigned",
    f"{SUITE}.string_keyed_stream",
)
@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("is_new", [False, True])
async def test_it_is_what_the_save_leaves(depot: Depot, *, is_new: bool, cached: bool) -> None:
    if cached:
        depot.store.events.cache_for_writing(depot.model)
    stream = depot.new_id() if is_new else await depot.started()
    async with depot.session() as session:
        stamp(session, "call")
        if is_new:
            session.events.start_stream(stream, Started(origin="x"), Scanned(at="Leeds"))
        else:
            (await session.events.fetch_for_writing(depot.model, stream)).append(Scanned(at="Leeds"))
        returned = await session.events.project_latest_for_commit(depot.model, stream)
        # Whatever the save would say is different by now.
        stamp(session, "commit")
        await session.save_changes()
    assert returned.event_version == (2 if is_new else 3)
    assert (returned.changed_by, returned.correlation) == ("user-call", "correlation-call")
    assert (returned.causation, returned.headers) == ("causation-call", {"when": "call"})
    await depot.assert_is_what_was_saved(returned, stream)


@ports("equals_the_snapshot_the_daemon_builds", kinds=("Async",))
@pytest.mark.baseline(f"{SUITE}.async_snapshot_built_by_the_daemon_equals_the_returned_aggregate")
@pytest.mark.parametrize("before", [False, True])
async def test_it_is_what_the_daemon_stores(depot: Depot, lifecycle: ProjectionLifecycle, *, before: bool) -> None:
    if lifecycle is not ProjectionLifecycle.ASYNC:
        pytest.skip("needs a daemon")
    stream = await depot.started()
    daemon = depot.store.projection_daemon()
    if before:
        await daemon.catch_up()
    async with depot.session() as session:
        stamp(session, "call")
        (await session.events.fetch_for_writing(depot.model, stream)).append(Scanned(at="Leeds"))
        returned = await session.events.project_latest_for_commit(depot.model, stream)
        await session.save_changes()
        await daemon.catch_up()
        assert await session.load(depot.model, stream) == returned


@ports(
    "called_again_after_another_append_covers_the_new_event",
    "then_appending_without_moving_the_expected_version_still_commits",
)
@pytest.mark.baseline(
    f"{SUITE}.calling_again_after_another_append_covers_the_new_event",
    f"{SUITE}.appending_to_the_guarded_stream_after_the_call_still_commits",
)
async def test_calling_again(depot: Depot) -> None:
    stream = await depot.started()
    async with depot.session() as session:
        stamp(session, "first")
        found = await session.events.fetch_for_writing(depot.model, stream)
        found.append(Scanned(at="Leeds"))
        first = await session.events.project_latest_for_commit(depot.model, stream)
        assert await session.events.project_latest_for_commit(depot.model, stream) == first
        stamp(session, "second")
        found.append(Scanned(at="Hull"))
        second = await session.events.project_latest_for_commit(depot.model, stream)
        assert (first.scans, first.changed_by) == (["York", "Leeds"], "user-first")
        assert (second.scans, second.changed_by) == (["York", "Leeds", "Hull"], "user-second")
        found.append(Scanned(at="Goole"))
        await session.save_changes()
    async with depot.session() as session:
        events = await session.events.fetch_stream(stream)
        latest = await session.events.fetch_latest(depot.model, stream)
    assert (events[2].id, events[2].timestamp) == (first.event_id, first.changed)
    assert [event.user_name for event in events[2:]] == ["user-first", "user-second", "user-second"]
    assert (latest.scans[-1], latest.event_version) == ("Goole", 5)


@ports("leaves_session_metadata_unset_at_the_call_to_the_commit")
@pytest.mark.baseline(
    f"{SUITE}.session_metadata_unset_at_the_call_is_filled_at_commit",
    f"{SUITE}.metadata_set_on_a_pending_event_is_kept",
)
async def test_metadata_of_the_event_and_of_later(depot: Depot) -> None:
    own = datetime(1999, 12, 31, 23, 59, 59, 123457, tzinfo=UTC)
    stream = await depot.started()
    async with depot.session() as session:
        found = await session.events.fetch_for_writing(depot.model, stream)
        found.append(NewEvent(Scanned(at="Leeds"), timestamp=own, user_name="caller"))
        returned = await session.events.project_latest_for_commit(depot.model, stream)
        assert (returned.changed, returned.changed_by, returned.correlation) == (own, "caller", None)
        stamp(session, "commit")
        await session.save_changes()
    later = {"correlation": "correlation-commit", "causation": "causation-commit", "headers": {"when": "commit"}}
    await depot.assert_is_what_was_saved(returned.model_copy(update=later), stream)


@ports("without_pending_events_is_fetch_latest")
@pytest.mark.baseline(
    f"{SUITE}.without_pending_events_it_is_fetch_latest",
    f"{PENDING}.no_pending_events_behaves_like_fetch_latest",
    f"{PENDING}.returns_null_for_nonexistent_stream_with_no_pending_events",
)
async def test_without_pending_events(depot: Depot) -> None:
    stream = await depot.started()
    async with depot.session() as session:
        latest = await session.events.fetch_latest(depot.model, stream)
        assert latest is not None
        for project in session.events.project_latest, session.events.project_latest_for_commit:
            assert await project(depot.model, stream) == latest
            assert await project(depot.model, depot.new_id()) is None
        await session.events.fetch_for_writing(depot.model, stream)
        assert await session.events.project_latest_for_commit(depot.model, stream) == latest


@ports("refuses_a_stream_whose_version_is_not_known")
@pytest.mark.baseline(f"{SUITE}.refuses_without_touching_the_pending_events")
async def test_a_version_that_is_not_known(depot: Depot) -> None:
    stream = await depot.started()
    async with depot.session() as session:
        stamp(session, "call")
        session.events.append(stream, Scanned(at="Leeds"))
        with pytest.raises(ConfigurationError, match=r"fetch_for_writing\(\)"):
            await session.events.project_latest_for_commit(depot.model, stream)
        stamp(session, "commit")
        await session.save_changes()
        assert (await session.events.fetch_stream(stream))[-1].user_name == "user-commit"


@pytest.mark.baseline(f"{SUITE}.refuses_a_natural_key_without_touching_the_pending_events")
async def test_a_natural_key(depot: Depot) -> None:
    stream = await depot.started()
    async with depot.session() as session:
        stamp(session, "call")
        (await session.events.fetch_for_writing(depot.model, stream)).append(Scanned(at="Leeds"))
        with pytest.raises(ConfigurationError):
            await session.events.project_latest_for_commit(depot.model, Label(str(stream)))
        stamp(session, "commit")
        await session.save_changes()
        assert (await session.events.fetch_stream(stream))[-1].user_name == "user-commit"


@pytest.mark.baseline(f"{SUITE}.starting_a_stream_whose_id_already_exists")
async def test_an_id_that_is_in_use(depot: Depot) -> None:
    stream = await depot.started()
    async with depot.session() as session:
        session.events.start_stream(stream, Started(origin="x"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.events.project_latest_for_commit(depot.model, stream)
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()


@ports(
    "refuses_a_commit_whose_expected_version_changed_after_the_call",
    "is_forgotten_when_the_pending_changes_are_ejected",
)
@pytest.mark.baseline(
    f"{SUITE}.commit_refuses_a_stream_whose_expected_version_changed_after_the_call",
    f"{SUITE}.ejecting_the_pending_changes_forgets_the_call",
)
@pytest.mark.parametrize("fetch_again", [False, True])
async def test_another_save_comes_first(depot: Depot, *, fetch_again: bool) -> None:
    stream = await depot.started()
    async with depot.session() as session:
        (await session.events.fetch_for_writing(depot.model, stream)).append(Scanned(at="Leeds"))
        await session.events.project_latest_for_commit(depot.model, stream)
        await depot.scan(stream, "Elsewhere")
        if fetch_again:
            await session.events.fetch_for_writing(depot.model, stream)
        # What was returned is no longer true, so it is neither returned again nor saved.
        with pytest.raises(StreamVersionError):
            await session.events.project_latest_for_commit(depot.model, stream)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()

        session.eject_all_pending_changes()
        (await session.events.fetch_for_writing(depot.model, stream)).append(Scanned(at="Hull"))
        returned = await session.events.project_latest_for_commit(depot.model, stream)
        await session.save_changes()
    assert returned.scans == ["York", "Elsewhere", "Hull"]
    await depot.assert_is_what_was_saved(returned, stream)


@pytest.mark.baseline(f"{SUITE}.for_tenant_session_on_a_conjoined_store")
async def test_another_tenant_of_the_session(depot: Depot) -> None:
    if depot.tenant is None:
        pytest.skip("needs tenants")
    stream = await depot.started()
    async with depot.store.lightweight_session(tenant="green") as session:
        stamp(session, "call")
        blue = session.for_tenant("blue")
        (await blue.events.fetch_for_writing(depot.model, stream)).append(Scanned(at="Leeds"))
        returned = await blue.events.project_latest_for_commit(KeyedShipment, str(stream))
        stamp(session, "commit")
        await session.save_changes()
    assert returned is not None
    assert (returned.tenant, returned.changed_by) == ("blue", "user-call")
    await depot.assert_is_what_was_saved(returned, stream)


@pytest.mark.baseline(
    f"{PENDING}.live_projection_includes_pending_events",
    f"{PENDING}.inline_projection_includes_pending_events",
    f"{PENDING}.inline_projection_stores_document_on_project_latest",
    f"{PENDING}.live_projection_with_committed_and_pending_events",
)
async def test_project_latest(depot: Depot) -> None:
    stream = depot.new_id()
    async with depot.session() as session:
        session.events.start_stream(stream, Started(origin="x"), Scanned(at="York"))
        assert (await session.events.project_latest(depot.model, stream)).scans == ["York"]
        await session.save_changes()
    async with depot.session() as session:
        session.events.append(stream, Scanned(at="Leeds"), Scanned(at="Hull"))
        projected = await session.events.project_latest(depot.model, stream)
        assert projected.scans == ["York", "Leeds", "Hull"]
        await session.save_changes()
        assert (await session.events.fetch_latest(depot.model, stream)).scans == ["York", "Leeds", "Hull"]


async def test_what_is_not_recorded_is_not_projected(
    marten_databases: MartenDatabases, lifecycle: ProjectionLifecycle
) -> None:
    """An inline snapshot must not know more than one that is rebuilt."""
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.new(options), options) as store:
        depot = Depot(store)
        if lifecycle is not ProjectionLifecycle.LIVE:
            store.projections.snapshot(depot.model, SnapshotLifecycle[lifecycle.name])
        stream = depot.new_id()
        async with depot.session() as session:
            stamp(session, "call")
            event = NewEvent(Started(origin="x"), user_name="caller", headers={"own": 1})
            session.events.start_stream(stream, event)
            returned = await session.events.project_latest_for_commit(depot.model, stream)
            await session.save_changes()
        assert (returned.changed_by, returned.correlation, returned.causation) == (None, None, None)
        assert returned.headers == {}
        await depot.assert_is_what_was_saved(returned, stream)
