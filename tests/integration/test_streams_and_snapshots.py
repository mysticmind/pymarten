"""Streams of several tenants, tombstones, archiving, and snapshots of one stream. From ``EventSourcingTests``."""

from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    Archived,
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
TENANTS = f"{EVENTS}.event_tenancy_regressions"
TOMBSTONES = f"{EVENTS}.tombstoning_streams"
QUERIES = f"{EVENTS}.querying_event_data_with_linq"
INLINE = f"{EVENTS}.when_doing_inline_per_stream_aggregations_with_Guid_stream_identity"

type MakeStore = Callable[..., DocumentStore]


class Joined(BaseModel):
    name: str
    id: str = ""


class Slain(BaseModel):
    name: str


class Left(BaseModel):
    pass


class Party(BaseModel):
    id: UUID
    members: list[str] = []

    @applies
    def on_joined(self, event: Joined) -> None:
        self.members.append(event.name)

    def should_delete(self, _: Left) -> bool:
        return len(self.members) > 1


class Monsters(BaseModel):
    id: UUID
    names: list[str] = []

    @applies
    def on_slain(self, event: Slain) -> None:
        self.names.append(event.name)


class Member(BaseModel):
    id: str
    parties: int = 0


class Members(MultiStreamProjection[Member]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Joined, lambda event: event.name)

    @applies
    def on_joined(self, _: Joined, member: Member) -> None:
        member.parties += 1


@pytest.fixture
def make(marten_databases: MartenDatabases) -> MakeStore:
    conninfo = marten_databases.empty()

    def make_store(**options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {"schema": f"streams_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE}
        return DocumentStore(conninfo, StoreOptions(**settings | options))

    return make_store


@pytest.mark.baseline(
    f"{TENANTS}.append_by_guid_from_two_tenants_in_one_save_keeps_each_tenant_in_its_own_stream",
    f"{TENANTS}.append_by_string_from_two_tenants_in_one_save_keeps_each_tenant_in_its_own_stream",
    f"{TENANTS}.should_have_the_aggregate_type",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_one_id_for_two_tenants(make: MakeStore, identity: StreamIdentity) -> None:
    stream: UUID | str = uuid4() if identity is StreamIdentity.GUID else "party"
    async with (
        make(tenancy=TenancyStyle.CONJOINED, stream_identity=identity) as store,
        store.lightweight_session(tenant="green") as session,
    ):
        session.for_tenant("red").events.append(stream, Joined(name="r"))
        session.for_tenant("blue").events.start_stream(stream, Slain(name="b"), aggregate=Party)
        await session.save_changes()
        assert [each.data for each in await session.for_tenant("red").events.fetch_stream(stream)] == [Joined(name="r")]
        assert [each.data for each in await session.for_tenant("blue").events.fetch_stream(stream)] == [Slain(name="b")]
        assert await session.events.fetch_stream(stream) == []
        state = await session.for_tenant("blue").events.fetch_stream_state(stream)
        assert state is not None
        assert state.aggregate_type == "party"


@pytest.mark.baseline(f"{TENANTS}.when_projection_is_multi_stream_then_tenant_is_passed_to_projection_document")
@pytest.mark.parametrize("rebuilds", [False, True])
async def test_documents_of_the_tenant_of_the_events(make: MakeStore, *, rebuilds: bool) -> None:
    store = make(tenancy=TenancyStyle.CONJOINED)
    store.projections.add(Members(), ProjectionLifecycle.INLINE)
    async with store, store.lightweight_session(tenant="other") as session:
        for tenant in ("foo", "foo", "bar"):
            session.for_tenant(tenant).events.append(uuid4(), Joined(name="ann"))
            await session.save_changes()
        if rebuilds:
            await store.projection_daemon().rebuild(Members)
        for tenant, parties in (("foo", 2), ("bar", 1)):
            assert await session.for_tenant(tenant).load(Member, "ann") == Member(id="ann", parties=parties)
        assert await session.load(Member, "ann") is None


@pytest.mark.baseline(f"{TOMBSTONES}.tombstoning_leaves_projected_documents_alone", f"{TOMBSTONES}.sample_usage")
async def test_tombstones_leave_documents(make: MakeStore) -> None:
    store = make()
    store.projections.snapshot(Party, SnapshotLifecycle.INLINE)
    stream = uuid4()
    async with store, store.lightweight_session() as session:
        session.events.append(stream, Joined(name="a"))
        await session.save_changes()
        session.events.tombstone_stream(stream)
        await session.save_changes()
        assert await session.events.fetch_stream(stream) == []
        assert await session.events.fetch_stream_state(stream) is None
        assert await session.load(Party, stream) == Party(id=stream, members=["a"])


@pytest.mark.baseline(f"{TOMBSTONES}.tombstoning_with_the_wrong_identity_kind_is_refused")
@pytest.mark.parametrize(("identity", "wrong"), [(StreamIdentity.GUID, "text"), (StreamIdentity.STRING, uuid4())])
async def test_tombstones_for_the_wrong_kind_of_id(
    make: MakeStore, identity: StreamIdentity, wrong: UUID | str
) -> None:
    async with make(stream_identity=identity) as store, store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="stream_identity"):
            session.events.tombstone_stream(wrong)


@pytest.mark.baseline(
    f"{EVENTS}.inline_aggregation_by_stream_with_multiples.run_multiple_aggregates_async",
    f"{EVENTS}.inline_aggregation_by_stream_with_multiples.run_multiple_aggregates_sync",
    f"{EVENTS}.inline_aggregation_with_custom_projection_configuration.does_delete_document_upon_deleted_event",
    f"{INLINE}.explicitly_new_stream",
    f"{INLINE}.new_stream_but_not_marked_that_way",
    f"{INLINE}.adding_to_an_existing_stream",
    f"{INLINE}.maybe_delete_negative",
    f"{INLINE}.maybe_delete_positive",
)
async def test_several_snapshots_of_a_stream(make: MakeStore) -> None:
    store = make()
    store.projections.snapshot(Party, SnapshotLifecycle.INLINE)
    store.projections.snapshot(Monsters, SnapshotLifecycle.INLINE)
    one = uuid4()
    async with store, store.lightweight_session() as session:
        two = session.events.start_stream(None, Joined(name="x"), aggregate=Party)
        session.events.append(one, Joined(name="a"), Slain(name="Troll"), Left())
        await session.save_changes()
        assert await session.load(Party, one) == Party(id=one, members=["a"])  # Not deleted
        assert isinstance(two, UUID)
        assert await session.load(Party, two) == Party(id=two, members=["x"])
        session.events.append(one, Slain(name="Dragon"), Joined(name="b"))
        await session.save_changes()
        assert await session.load(Party, one) == Party(id=one, members=["a", "b"])
        assert await session.load(Monsters, one) == Monsters(id=one, names=["Troll", "Dragon"])
        session.events.append(one, Left())
        await session.save_changes()
        assert await session.load(Party, one) is None
        assert await session.load(Monsters, one) is not None


class Closing(SingleStreamProjection[Party]):
    def create(self, event: Joined) -> Party:
        return Party(id=UUID(int=0), members=[event.name])

    def should_delete(self, _: Left) -> bool:
        return True


@pytest.mark.baseline(
    f"{EVENTS}.archiving_events.capture_archived_event_with_inline_custom_projection_will_archive_the_stream",
    f"{EVENTS}.archiving_events.capture_archived_with_delete_event",
)
@pytest.mark.parametrize("deletes", [False, True])
async def test_archiving_by_an_event(make: MakeStore, *, deletes: bool) -> None:
    store = make()
    store.projections.add(Closing(), ProjectionLifecycle.INLINE)
    stream = uuid4()
    e = fields(Event)
    async with store, store.lightweight_session() as session:
        session.events.append(stream, Joined(name="a"))
        await session.save_changes()
        session.events.append(stream, *([Left()] if deletes else []), Archived(reason="Complete"))
        await session.save_changes()
        query = session.events.query_all_raw_events().include_archived().where(e.stream_id == stream)
        found = await query.to_list()
        assert len(found) == 3 if deletes else 2
        assert all(event.is_archived for event in found)
        assert (await session.load(Party, stream) is None) is deletes


@pytest.mark.baseline(
    f"{QUERIES}.can_query_against_event_metadata",
    f"{QUERIES}.querying_with_linq_against_events_and_event_has_id_property",
    f"{QUERIES}.will_not_blow_up_if_searching_for_events_before_event_store_is_warmed_up",
)
async def test_queries_for_events(make: MakeStore) -> None:
    e, j = fields(Event), fields(Joined)
    async with make(stream_identity=StreamIdentity.STRING) as store, store.lightweight_session() as session:
        assert not await session.events.query_raw_event_data_only(Joined).exists()
        session.events.append("a", Joined(name="a", id="its own"), Joined(name="b"))
        await session.save_changes()
        by_id = session.events.query_raw_event_data_only(Joined).where(j.id == "its own")
        assert await by_id.to_list() == [Joined(name="a", id="its own")]
        query = session.events.query_all_raw_events().where(e.sequence >= 1, e.type_name == "joined")
        found: list[Event[Any]] = await query.order_by(e.sequence.desc()).limit(1).to_list()
        assert [event.data for event in found] == [Joined(name="b")]
        assert "data ->>" not in (await query.to_command()).sql
