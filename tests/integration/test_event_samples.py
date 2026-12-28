"""Tags of aggregate ids, aggregates that refer to each other, and links between streams."""

from collections.abc import Sequence
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    EventGrouping,
    ForeignKey,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    QuerySession,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    applies,
)
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
DISCOVERY = f"{EVENTS}.auto_discover_tag_types_from_projections"
SAMPLES = f"{EVENTS}.dcb_documentation_samples"
APPENDING = f"{EVENTS}.appending_events_regressions"
AGGREGATION = f"{EVENTS}.aggregation_projection_regressions"
SHARED = f"{EVENTS}.aggregation_shared_store_regressions"
LINKS = f"{EVENTS}.Bug_4261_multistream_sample_coverage"


class TicketId(RootModel[UUID], frozen=True):
    pass


class StudentId(RootModel[UUID], frozen=True):
    pass


class CourseId(RootModel[UUID], frozen=True):
    pass


class Opened(BaseModel):
    title: str


class Resolved(BaseModel):
    pass


class Ticket(BaseModel):
    id: TicketId
    title: str = ""
    resolved: bool = False

    @applies
    def opened(self, event: Opened) -> None:
        self.title = event.title

    @applies
    def done(self, _: Resolved) -> None:
        self.resolved = True


class Named(BaseModel):
    id: UUID
    title: str = ""

    @applies
    def opened(self, event: Opened) -> None:
        self.title = event.title


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"samples_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def tag_tables(conninfo: str, store: DocumentStore) -> set[str]:
    with psycopg.connect(conninfo) as connection:
        rows = connection.execute(
            "select tablename from pg_tables where schemaname = %s and tablename like 'mt\\_event\\_tag\\_%%'",
            (store.options.schema,),
        )
        return {name for (name,) in rows}


@pytest.mark.baseline(
    f"{DISCOVERY}.auto_discovery_is_on_by_default",
    f"{DISCOVERY}.tag_type_is_auto_registered_from_single_stream_projection",
    f"{DISCOVERY}.auto_discovered_tag_type_works_for_querying",
    f"{DISCOVERY}.auto_discovered_tag_type_works_for_fetch_for_writing",
    f"{DISCOVERY}.primitive_identity_types_are_not_auto_registered",
)
async def test_the_id_of_an_aggregate_is_a_tag(conninfo: str) -> None:
    settings = options()
    assert settings.auto_discover_tag_types
    async with DocumentStore(conninfo, settings) as store:
        store.projections.snapshot(Ticket, SnapshotLifecycle.INLINE)
        store.projections.snapshot(Named, SnapshotLifecycle.INLINE)
        ticket = TicketId(uuid4())
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), NewEvent(Opened(title="Add feature"), tags=[ticket]))
            await session.save_changes()
            [found] = await session.events.query_by_tags(TagQuery(ticket))
            assert found.data == Opened(title="Add feature")
            boundary = await session.events.fetch_for_writing_by_tags(Ticket, TagQuery(ticket))
            assert boundary.aggregate is not None
            assert boundary.aggregate.title == "Add feature"
            assert len(boundary.events) == 1
        assert {name.replace("_", "") for name in tag_tables(conninfo, store)} >= {"mteventtagticketid"}
        assert not any("uuid" in name or "guid" in name for name in tag_tables(conninfo, store))


@pytest.mark.baseline(
    f"{DISCOVERY}.nothing_is_registered_or_built_when_auto_discovery_is_turned_off",
    f"{DISCOVERY}.explicit_registration_still_works_when_auto_discovery_is_turned_off",
    f"{DISCOVERY}.explicit_registration_takes_precedence_over_auto_discovery",
)
@pytest.mark.parametrize(("discover", "registered"), [(False, False), (False, True), (True, True)])
async def test_choosing_the_tags(conninfo: str, *, discover: bool, registered: bool) -> None:
    async with DocumentStore(conninfo, options(auto_discover_tag_types=discover)) as store:
        store.projections.snapshot(Ticket, SnapshotLifecycle.INLINE)
        if registered:
            store.events.register_tag(TicketId, "custom_ticket")
        async with store.lightweight_session() as session:
            session.events.start_stream(uuid4(), Opened(title="Fix bug"))
            await session.save_changes()
        assert tag_tables(conninfo, store) == ({"mt_event_tag_custom_ticket"} if registered else set())


class Enrolled(BaseModel):
    name: str


class Submitted(BaseModel):
    score: int


class Dropped(BaseModel):
    pass


class Enrollment(BaseModel):
    name: str = ""
    scores: list[int] = []
    active: bool = True

    @applies
    def enrolled(self, event: Enrolled) -> None:
        self.name = event.name

    @applies
    def submitted(self, event: Submitted) -> None:
        self.scores.append(event.score)

    @applies
    def dropped(self, _: Dropped) -> None:
        self.active = False


@pytest.mark.baseline(
    f"{SAMPLES}.can_query_events_by_single_tag",
    f"{SAMPLES}.can_query_events_by_multiple_tags_with_or",
    f"{SAMPLES}.can_query_events_by_tag_with_event_type_filter",
    f"{SAMPLES}.can_aggregate_events_by_tags",
    f"{SAMPLES}.can_fetch_for_writing_by_tags_happy_path",
    f"{SAMPLES}.fetch_for_writing_by_tags_detects_concurrency_violation",
    f"{SAMPLES}.events_exist_returns_true_when_matching_events_found",
    f"{EVENTS}.dcb_boundary_aggregate_default_stream_identity_tests"
    ".fetch_for_writing_by_tags_works_with_default_guid_stream_identity",
    f"{EVENTS}.dcb_boundary_aggregate_fetch_for_writing_tests"
    ".fetch_for_writing_by_tags_works_for_pure_boundary_aggregate",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_a_boundary_of_tags(conninfo: str, storage: TagStorage) -> None:
    student, course, other = StudentId(uuid4()), CourseId(uuid4()), StudentId(uuid4())
    async with DocumentStore(conninfo, options(tag_storage=storage)) as store:
        store.events.register_tag(StudentId)
        store.events.register_tag(CourseId)
        async with store.lightweight_session() as session:
            stream = uuid4()
            session.events.append(
                stream,
                NewEvent(Enrolled(name="Alice"), tags=[student, course]),
                NewEvent(Submitted(score=95), tags=[student, course]),
            )
            session.events.append(uuid4(), NewEvent(Enrolled(name="Bob"), tags=[other]))
            await session.save_changes()
            events = session.events
            assert len(await events.query_by_tags(TagQuery(student))) == 2
            assert len(await events.query_by_tags(TagQuery(student, other))) == 3
            only = TagQuery(student, types=[Enrolled])
            assert [event.data for event in await events.query_by_tags(only)] == [Enrolled(name="Alice")]
            assert await events.events_exist(TagQuery(course))
            assert not await events.events_exist(TagQuery(CourseId(uuid4())))
            assert await events.aggregate_by_tags(Enrollment, TagQuery(student)) == Enrollment(
                name="Alice", scores=[95]
            )

        async with store.lightweight_session() as first, store.lightweight_session() as second:
            boundary = await first.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student, course))
            assert boundary.aggregate == Enrollment(name="Alice", scores=[95])
            late = await second.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student, course))
            boundary.append(NewEvent(Submitted(score=80), tags=[student, course]))
            await first.save_changes()
            late.append(NewEvent(Submitted(score=1), tags=[student, course]))
            with pytest.raises(TagConcurrencyError):
                await second.save_changes()
        async with store.query_session() as query:
            built = await query.events.aggregate_by_tags(Enrollment, TagQuery(student))
            assert built == Enrollment(name="Alice", scores=[95, 80])


class Begun(BaseModel):
    user: str


class ItemAdded(BaseModel):
    import_id: str


class Removed(BaseModel):
    pass


class Import(BaseModel):
    id: str
    user: str = ""

    @classmethod
    def create(cls, event: Event[Begun]) -> Import:
        return cls(id=str(event.stream_id), user=event.data.user)

    def should_delete(self, _: Removed) -> bool:
        return True


class Item(BaseModel):
    id: str
    import_id: str

    @classmethod
    def create(cls, event: Event[ItemAdded]) -> Item:
        return cls(id=str(event.stream_id), import_id=event.data.import_id)

    def should_delete(self, _: Removed) -> bool:
        return True


@pytest.mark.baseline(
    f"{AGGREGATION}.should_be_able_to_create_and_delete_aggregates_with_foreign_keys",
    f"{AGGREGATION}.order_of_projection_configuration_should_not_matter",
)
@pytest.mark.parametrize("import_first", [True, False])
@pytest.mark.parametrize("composite", [False, True])
async def test_snapshots_that_refer_to_each_other(conninfo: str, *, composite: bool, import_first: bool) -> None:
    """What another one refers to is written before it, and deleted after it."""
    async with DocumentStore(conninfo, options(stream_identity=StreamIdentity.STRING)) as store:
        together = store.projections.composite("Both") if composite else None
        for model in (Import, Item) if import_first else (Item, Import):
            if together is not None:
                together.snapshot(model)
            else:
                store.projections.snapshot(model, SnapshotLifecycle.INLINE)
        store.documents.register(Item, foreign_keys=[ForeignKey("import_id", Import)])

        async def counts() -> tuple[int, int]:
            if composite:
                await store.projection_daemon().catch_up()
            async with store.query_session() as query:
                return await query.query(Import).count(), await query.query(Item).count()

        async with store.lightweight_session() as session:
            session.events.start_stream("import", Begun(user="ann"))
            session.events.start_stream("item", ItemAdded(import_id="import"))
            await session.save_changes()
        assert await counts() == (1, 1)
        async with store.lightweight_session() as session:
            session.events.append("item", Removed())
            session.events.append("import", Removed())
            await session.save_changes()
        assert await counts() == (0, 0)


class Added(BaseModel):
    pass


class Unrelated(BaseModel):
    pass


class Plain(BaseModel):
    id: str
    applied: int = 0

    @applies
    def added(self, _: Added) -> None:
        self.applied += 1


@pytest.mark.baseline(
    f"{SHARED}.projection_with_default_ctor_should_use_apply",
    f"{AGGREGATION}.projection_with_default_ctor_should_use_apply",
    f"{SHARED}.aggregate_correctly",
)
async def test_the_first_event_is_applied(conninfo: str) -> None:
    async with DocumentStore(conninfo, options(stream_identity=StreamIdentity.STRING)) as store:
        store.projections.snapshot(Plain, SnapshotLifecycle.ASYNC)
        async with store.lightweight_session() as session:
            session.events.append("one", Unrelated(), Added(), Added(), Added())
            await session.save_changes()
        await store.projection_daemon().catch_up()
        async with store.query_session() as query:
            assert await query.load(Plain, "one") == Plain(id="one", applied=3)
            assert await query.events.aggregate_stream(Plain, "one") == Plain(id="one", applied=3)


@pytest.mark.baseline(
    f"{APPENDING}.should_be_able_to_save_changes_when_stream_action_does_not_have_any_events",
    f"{APPENDING}.should_be_able_to_save_changes_when_no_stream_action_has_any_events",
)
@pytest.mark.parametrize("changed", [0, 1])
async def test_streams_that_get_no_events(conninfo: str, changed: int) -> None:
    async with DocumentStore(conninfo, options(stream_identity=StreamIdentity.STRING)) as store:
        store.projections.snapshot(Plain, SnapshotLifecycle.INLINE)
        async with store.lightweight_session() as session:
            for name in ("one", "two"):
                session.events.start_stream(name, Added())
            await session.save_changes()
        async with store.lightweight_session() as session:
            streams = [await session.events.fetch_for_writing(Plain, name) for name in ("one", "two")]
            for stream in streams[:changed]:
                stream.append(Added())
            await session.save_changes()
            assert [found.applied for found in await session.load_many(Plain, ["one", "two"])] == [1 + changed, 1]


class Registered(BaseModel):
    customer: str


class Linked(BaseModel):
    customer: str
    account: str


class LabelMade(BaseModel):
    account: str


class Link(BaseModel):
    id: str
    customer: str = ""

    @applies
    def linked(self, event: Linked) -> None:
        self.customer = event.customer


class Billing(BaseModel):
    id: str
    accounts: list[str] = []
    labels: int = 0


b = fields(Billing)


class ByAccount(MultiStreamProjection[Billing]):
    """A label only knows its account, so its customer has to be looked up."""

    def __init__(self, *, in_links: bool) -> None:
        super().__init__()
        self.identity(Registered, lambda event: event.customer)
        self.identity(Linked, lambda event: event.customer)
        self.custom_grouping(self._by_link if in_links else self._by_billing)

    async def _by_link(self, session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        for event in events:
            if isinstance(event.data, LabelMade) and (link := await session.load(Link, event.data.account)):
                grouping.add_event(link.customer, event)

    async def _by_billing(self, session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        for event in events:
            if isinstance(event.data, LabelMade):
                owner = await session.query(Billing).where(b.accounts.contains(event.data.account)).first()
                if owner is not None:
                    grouping.add_event(owner.id, event)

    @applies
    def linked(self, event: Linked, view: Billing) -> None:
        view.accounts.append(event.account)

    @applies
    def made(self, _: LabelMade, view: Billing) -> None:
        view.labels += 1


@pytest.mark.baseline(
    f"{LINKS}.pattern1_async_same_batch_link_and_usage_is_applied_correctly",
    f"{LINKS}.pattern1_async_usage_before_link_in_separate_batches_works",
    f"{LINKS}.pattern2_async_same_batch_loses_usage_event_known_limitation",
    f"{LINKS}.pattern2_async_link_in_earlier_batch_then_usage_works",
    f"{LINKS}.pattern4_async_same_batch_link_and_usage_works",
    f"{LINKS}.pattern4_async_link_in_earlier_batch_then_usage_works",
)
@pytest.mark.parametrize("in_links", [True, False])
@pytest.mark.parametrize("together", [True, False])
async def test_events_that_belong_to_somebody_by_a_link(conninfo: str, *, in_links: bool, together: bool) -> None:
    """An inline projection has the link in time. The projection itself only has it after the batch."""
    async with DocumentStore(conninfo, options(stream_identity=StreamIdentity.STRING)) as store:
        store.projections.snapshot(Link, SnapshotLifecycle.INLINE)
        store.projections.add(ByAccount(in_links=in_links), ProjectionLifecycle.ASYNC)
        daemon = store.projection_daemon()
        async with store.lightweight_session() as session:
            session.events.start_stream("alice", Registered(customer="alice"))
            session.events.start_stream("account", Linked(customer="alice", account="account"))
            await session.save_changes()
            if not together:
                await daemon.catch_up()
            session.events.append("account", LabelMade(account="account"))
            await session.save_changes()
        await daemon.catch_up()
        async with store.query_session() as query:
            found = await query.load(Billing, "alice")
        assert found == Billing(id="alice", accounts=["account"], labels=int(in_links or not together))
