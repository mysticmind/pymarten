"""Ports the inline parts of ``MultiStreamProjectionCompliance``, ``StringIdentitySingleStreamCompliance``,
``EventProjectionEnrichmentCompliance``, ``EventProjectionRegistrationCompliance`` and
``ProjectionValidationCompliance``.

The parts that need the async daemon are not written yet.
"""

import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventGrouping,
    EventProjection,
    Int64,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    projects,
)
from tests.database import MartenDatabases

MULTI = "MultiStreamProjectionCompliance"
STRING = "StringIdentitySingleStreamCompliance"
ENRICHMENT = "EventProjectionEnrichmentCompliance"
INLINE, ASYNC, LIVE = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC, ProjectionLifecycle.LIVE


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{suite}.{name}" for name in names))


@pytest.fixture
async def store(documents: DocumentStore) -> DocumentStore:
    return documents


@pytest.fixture
async def string_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"projections_{uuid4().hex}",
        stream_identity=StreamIdentity.STRING,
        auto_create=AutoCreate.CREATE_ONLY,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


async def append(store: DocumentStore, *events: BaseModel | NewEvent[Any], stream: UUID | str | None = None) -> None:
    async with store.lightweight_session() as session:
        if stream is None:
            session.events.start_stream(None, *events)
        else:
            session.events.append(stream, *events)
        await session.save_changes()


async def load[T: BaseModel](store: DocumentStore, model: type[T], document_id: UUID | str | int) -> T | None:
    async with store.query_session() as session:
        return await session.load(model, document_id)


# Multi-stream projections


class EmployeeEvent(BaseModel):
    department: str
    name: str


class EmployeeHired(EmployeeEvent):
    pass


class EmployeeDeparted(EmployeeEvent):
    pass


class DepartmentsAudited(BaseModel):
    departments: list[str]


class TeamMemberOnboarded(BaseModel):
    name: str


class TeamOnboarded(BaseModel):
    department: str
    members: list[TeamMemberOnboarded]


class Department(BaseModel):
    id: str
    head_count: int = 0
    names: list[str] = []
    audit_count: int = 0


class _Departments(MultiStreamProjection[Department]):
    @applies
    def on_hired(self, event: EmployeeHired, department: Department) -> None:
        department.head_count += 1
        department.names.append(event.name)

    @applies
    def on_departed(self, event: EmployeeDeparted, department: Department) -> None:
        department.head_count -= 1
        department.names.remove(event.name)

    @applies
    def on_audited(self, _: DepartmentsAudited, department: Department) -> None:
        department.audit_count += 1
        department.names.append("audit")


class DepartmentProjection(_Departments):
    def __init__(self) -> None:
        super().__init__()
        self.identity(EmployeeEvent, lambda event: event.department)
        self.identities(DepartmentsAudited, lambda event: event.departments)
        self.identity(TeamOnboarded, lambda event: event.department)
        self.fan_out(TeamOnboarded, lambda event: event.members)

    @applies
    def on_onboarded(self, event: TeamMemberOnboarded, department: Department) -> None:
        department.head_count += 1
        department.names.append(event.name)


@pytest.fixture
async def company(store: DocumentStore) -> DocumentStore:
    store.projections.add(DepartmentProjection(), INLINE)
    return store


@ports(
    MULTI,
    "events_from_separate_streams_land_on_one_aggregate",
    "events_within_one_stream_are_grouped_by_their_identity",
    "separate_identities_stay_independent",
    "an_event_can_update_an_aggregate_built_by_an_earlier_commit",
    "an_identity_that_no_event_names_has_no_aggregate",
)
async def test_events_are_grouped_by_identity(company: DocumentStore) -> None:
    await append(company, EmployeeHired(department="sales", name="Ada"))
    await append(
        company,
        EmployeeHired(department="sales", name="Grace"),
        EmployeeHired(department="support", name="Edsger"),
        EmployeeHired(department="sales", name="Barbara"),
    )
    await append(company, EmployeeDeparted(department="sales", name="Ada"))
    sales = await load(company, Department, "sales")
    assert sales == Department(id="sales", head_count=2, names=["Grace", "Barbara"])
    assert await load(company, Department, "support") == Department(id="support", head_count=1, names=["Edsger"])
    assert await load(company, Department, "never referenced") is None


@ports(MULTI, "one_event_reaches_every_identity_it_names")
async def test_one_event_can_reach_several_documents(company: DocumentStore) -> None:
    await append(company, DepartmentsAudited(departments=["finance", "legal"]))
    for name in ("finance", "legal"):
        department = await load(company, Department, name)
        assert department is not None
        assert department.audit_count == 1


@ports(
    MULTI,
    "a_fanned_out_event_applies_each_child_inside_its_parents_identity",
    "a_fanned_out_child_composes_with_ordinary_events_on_the_same_aggregate",
)
async def test_fanning_out(company: DocumentStore) -> None:
    ada, grace, edsger = (TeamMemberOnboarded(name=name) for name in ("Ada", "Grace", "Edsger"))
    await append(company, EmployeeHired(department="research", name="Barbara"))
    await append(
        company,
        TeamOnboarded(department="research", members=[ada, grace]),
        TeamOnboarded(department="design", members=[edsger]),
        EmployeeDeparted(department="research", name="Barbara"),
    )
    assert await load(company, Department, "research") == Department(
        id="research", head_count=2, names=["Ada", "Grace"]
    )
    assert await load(company, Department, "design") == Department(id="design", head_count=1, names=["Edsger"])


async def test_fanning_out_before_grouping(store: DocumentStore) -> None:
    class ByMember(_Departments):
        def __init__(self) -> None:
            super().__init__()
            self.fan_out(TeamOnboarded, lambda event: event.members, before_grouping=True)
            self.identity(TeamMemberOnboarded, lambda event: event.name)

        @applies
        def on_onboarded(self, _: TeamMemberOnboarded, department: Department) -> None:
            department.head_count += 1

    store.projections.add(ByMember(), INLINE)
    members = [TeamMemberOnboarded(name=name) for name in ("Ada", "Grace", "Ada")]
    await append(store, TeamOnboarded(department="research", members=members))
    departments = [await load(store, Department, name) for name in ("Ada", "Grace")]
    assert [department.head_count for department in departments if department] == [2, 1]


@ports(
    MULTI,
    "events_from_every_stream_fold_into_one_global_document",
    "the_events_of_one_save_fold_in_order_inline_and_on_a_rebuild",
)
async def test_one_global_document_in_order(store: DocumentStore) -> None:
    class Ledger(MultiStreamProjection[Department]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(EmployeeEvent, lambda _: "ledger")

        @applies
        def on_event(self, event: EmployeeHired | EmployeeDeparted, ledger: Department) -> None:
            ledger.names.append(("+" if isinstance(event, EmployeeHired) else "-") + event.name)

    store.projections.add(Ledger(), INLINE)
    first, second = uuid4(), uuid4()
    async with store.lightweight_session() as session:
        session.events.append(
            first, EmployeeHired(department="a", name="1"), EmployeeDeparted(department="b", name="2")
        )
        session.events.append(second, EmployeeHired(department="c", name="3"))
        await session.save_changes()
    await append(store, EmployeeDeparted(department="a", name="4"), stream=first)
    ledger = await load(store, Department, "ledger")
    assert ledger is not None
    assert ledger.names == ["+1", "-2", "+3", "-4"]


@ports(MULTI, "an_event_a_custom_grouping_made_up_folds_first_inline_and_on_a_rebuild")
async def test_custom_grouping(store: DocumentStore) -> None:
    class Audited(_Departments):
        def __init__(self) -> None:
            super().__init__()
            self.custom_grouping(self.by_alias)

        async def by_alias(self, session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
            for event in events:
                alias = await session.load(DepartmentAlias, event.data.department)
                assert alias is not None
                grouping.add_event(alias.target, event)
                grouping.add_event(alias.target, DepartmentsAudited(departments=[]))

    class DepartmentAlias(BaseModel):
        id: str
        target: str

    store.projections.add(Audited(), INLINE)
    async with store.lightweight_session() as session:
        # Documents of the same save can be read.
        session.store(DepartmentAlias(id="r&d", target="research"))
        session.events.start_stream(None, EmployeeHired(department="r&d", name="Ada"))
        await session.save_changes()
    department = await load(store, Department, "research")
    assert department is not None
    assert department.names == ["audit", "Ada"]


@ports(MULTI, "an_identity_can_be_read_off_the_event_envelope")
async def test_an_identity_from_metadata(store: DocumentStore) -> None:
    class ByDay(_Departments):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Event[EmployeeHired], lambda event: f"{event.timestamp:%Y-%m-%d}")

    store.projections.add(ByDay(), INLINE)
    for day in (1, 2, 2):
        hired = EmployeeHired(department="any", name="Ada")
        await append(store, NewEvent(hired, timestamp=datetime(2026, 12, day, 12, tzinfo=UTC)))
    days = [await load(store, Department, f"2026-12-0{day}") for day in (1, 2)]
    assert [day.head_count for day in days if day] == [1, 2]


async def test_an_identity_from_the_stream_and_events_without_a_document(string_store: DocumentStore) -> None:
    class ByStream(_Departments):
        def __init__(self) -> None:
            super().__init__()
            self.identity_from_stream(EmployeeHired)
            self.identity(EmployeeDeparted, lambda _: None)

    string_store.projections.add(ByStream(), INLINE)
    hired, departed = EmployeeHired(department="x", name="Ada"), EmployeeDeparted(department="x", name="Ada")
    await append(string_store, hired, departed, stream="sales")
    assert await load(string_store, Department, "sales") == Department(id="sales", head_count=1, names=["Ada"])
    assert await load(string_store, Department, "x") is None


async def test_numeric_ids_versions_and_deletion(store: DocumentStore) -> None:
    class Scored(BaseModel):
        player: int
        points: int

    class Score(BaseModel):
        id: Int64
        version: int = 0
        points: int = 0

    class Scores(MultiStreamProjection[Score]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Scored, lambda event: event.player)

        @applies
        def on_scored(self, event: Scored, score: Score) -> None:
            score.points += event.points

        def should_delete(self, event: Scored, score: Score) -> bool:
            return score.points + event.points < 0

    store.projections.add(Scores(), INLINE)
    await append(store, Scored(player=7, points=1), Scored(player=7, points=2))
    await append(store, Scored(player=7, points=3))
    assert await load(store, Score, 7) == Score(id=7, version=2, points=6)
    await append(store, Scored(player=7, points=-10))
    assert await load(store, Score, 7) is None


async def test_simultaneous_saves_do_not_overwrite_each_other(company: DocumentStore) -> None:
    """.NET warns about this for inline multi-stream projections. The streams differ, so their locks do not help."""
    await asyncio.gather(
        *(
            append(
                company,
                *(EmployeeHired(department=name, name=str(i)) for name in (("a", "b") if i % 2 else ("b", "a"))),
            )
            for i in range(30)
        )
    )
    departments = [await load(company, Department, name) for name in ("a", "b")]
    assert [department.head_count for department in departments if department] == [30, 30]


async def test_tenants_have_their_own_documents(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"projections_{uuid4().hex}", tenancy=TenancyStyle.CONJOINED, auto_create=AutoCreate.CREATE_ONLY
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.projections.add(DepartmentProjection(), INLINE)
        for tenant, count in (("acme", 1), ("globex", 2)):
            async with store.lightweight_session(tenant=tenant) as session:
                hires = [EmployeeHired(department="sales", name=str(i)) for i in range(count)]
                session.events.start_stream(None, *hires)
                await session.save_changes()
                department = await session.load(Department, "sales")
            assert department is not None
            assert department.head_count == count


async def test_a_document_of_many_streams_is_not_an_aggregate(company: DocumentStore) -> None:
    async with company.query_session() as session:
        with pytest.raises(ConfigurationError, match="many streams"):
            await session.events.fetch_latest(Department, uuid4())


# Single-stream projections


class QuestStarted(BaseModel):
    name: str


class MembersJoined(BaseModel):
    location: str
    members: list[str]


class MonsterSlain(BaseModel):
    name: str


class QuestEnded(BaseModel):
    pass


class QuestParty(BaseModel):
    id: str
    name: str
    members: list[str] = []
    location: str | None = None
    slain: list[str] = []


class QuestPartyProjection(SingleStreamProjection[QuestParty]):
    def create(self, event: Event[QuestStarted]) -> QuestParty:
        return QuestParty(id=str(event.stream_id), name=event.data.name)

    @applies
    def on_joined(self, event: MembersJoined, party: QuestParty) -> QuestParty:
        return party.model_copy(update={"members": [*party.members, *event.members], "location": event.location})

    @applies
    def on_slain(self, event: MonsterSlain, party: QuestParty) -> None:
        party.slain.append(event.name)

    def should_delete(self, _: QuestEnded) -> bool:
        return True


@ports(
    STRING,
    "custom_projection_creates_aggregate_on_start_stream",
    "custom_projection_applies_multiple_events",
    "custom_projection_updates_on_append",
    "custom_projection_should_delete_removes_aggregate",
    "multiple_string_keyed_streams_projected_independently",
)
@pytest.mark.parametrize("lifecycle", ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
async def test_a_projection_class(string_store: DocumentStore, lifecycle: ProjectionLifecycle) -> None:
    string_store.projections.add(QuestPartyProjection(), lifecycle)

    async def party(key: str) -> QuestParty | None:
        async with string_store.query_session() as session:
            latest = await session.events.fetch_latest(QuestParty, key)
            assert await session.events.aggregate_stream(QuestParty, key) == latest
            if lifecycle is INLINE:
                assert await session.load(QuestParty, key) == latest
        return latest

    await append(string_store, QuestStarted(name="Ring"), stream="one")
    await append(
        string_store, QuestStarted(name="Other"), MembersJoined(location="Shire", members=["Frodo"]), stream="two"
    )
    await append(string_store, MonsterSlain(name="Balrog"), stream="two")
    assert await party("one") == QuestParty(id="one", name="Ring")
    assert await party("two") == QuestParty(
        id="two", name="Other", members=["Frodo"], location="Shire", slain=["Balrog"]
    )
    await append(string_store, QuestEnded(), stream="two")
    assert await party("two") is None


# Event projections


class TaskAssigned(BaseModel):
    task_id: UUID
    user_id: UUID
    user_name: str | None = None


class TaskDropped(BaseModel):
    task_id: UUID


class TaskSummary(BaseModel):
    id: UUID
    user_name: str | None


class AuditRecord(BaseModel):
    id: UUID
    event_type: str
    sequence: int


class User(BaseModel):
    id: UUID
    name: str


class Tasks(EventProjection):
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]]) -> None:
        self.calls.append("enrich")
        assigned = [event.data for event in events if isinstance(event.data, TaskAssigned)]
        users = {user.id: user for user in await session.load_many(User, {data.user_id for data in assigned})}
        for data in assigned:
            data.user_name = users[data.user_id].name

    @projects
    def assigned(self, event: TaskAssigned) -> TaskSummary:
        self.calls.append("assigned")
        return TaskSummary(id=event.task_id, user_name=event.user_name)

    @projects
    async def dropped(self, event: TaskDropped, session: DocumentSession) -> None:
        self.calls.append("dropped")
        assert await session.load(TaskSummary, event.task_id) is not None
        session.delete(TaskSummary, event.task_id)

    @projects
    def audit(self, event: Event[Any]) -> AuditRecord | None:
        if event.version == 1:
            return None
        return AuditRecord(id=event.id, event_type=event.type_name, sequence=event.sequence)


@ports(
    ENRICHMENT,
    "enrichment_sets_data_before_apply_inline",
    "enrichment_can_read_documents_from_the_store",
    "enrichment_is_called_before_apply",
)
@pytest.mark.compliance("EventProjectionRegistrationCompliance.unregistered_document_type_is_persisted_end_to_end")
async def test_an_event_projection(store: DocumentStore) -> None:
    projection = Tasks()
    store.projections.add(projection, INLINE)
    user, task, stream_id = User(id=uuid4(), name="Alice"), uuid4(), uuid4()
    async with store.lightweight_session() as session:
        session.store(user)
        await session.save_changes()

    assigned = TaskAssigned(task_id=task, user_id=user.id)
    await append(store, assigned, stream=stream_id)
    assert projection.calls == ["enrich", "assigned"]
    assert await load(store, TaskSummary, task) == TaskSummary(id=task, user_name="Alice")
    assert assigned.user_name is None

    await append(store, TaskDropped(task_id=task), stream=stream_id)
    assert await load(store, TaskSummary, task) is None
    async with store.query_session() as session:
        events = await session.events.fetch_stream(stream_id)
        [record] = await session.query(AuditRecord).to_list()
    assert events[0].data.user_name is None  # enrichment is not stored
    assert record == AuditRecord(id=events[1].id, event_type="task_dropped", sequence=events[1].sequence)


async def test_numeric_ids_do_not_need_a_second_pooled_connection(store: DocumentStore) -> None:
    """More saves at once than the pool has connections, each holding one while it asks for an id."""

    class Row(BaseModel):
        id: int = 0

    class Rows(EventProjection):
        @projects
        def dropped(self, _: TaskDropped) -> Row:
            return Row()

    store.projections.add(Rows(), INLINE)
    async with asyncio.timeout(20):
        await asyncio.gather(*(append(store, TaskDropped(task_id=uuid4())) for _ in range(20)))
    async with store.query_session() as session:
        assert await session.query(Row).count() == 20


@pytest.mark.parametrize("action", ["save", "append"])
async def test_what_a_projection_cannot_do(store: DocumentStore, action: str) -> None:
    class Greedy(EventProjection):
        @projects
        async def dropped(self, event: TaskDropped, session: DocumentSession) -> None:
            if action == "save":
                await session.save_changes()
            session.events.append(uuid4(), event)

    store.projections.add(Greedy(), INLINE)
    stream_id = uuid4()
    with pytest.raises(ConfigurationError, match="cannot"):
        await append(store, TaskDropped(task_id=uuid4()), stream=stream_id)
    async with store.query_session() as session:
        assert await session.events.fetch_stream_state(stream_id) is None


# Registration


@pytest.mark.compliance("ProjectionValidationCompliance.two_projections_with_one_name_are_refused")
async def test_registration(store: DocumentStore) -> None:
    store.projections.add(Tasks(), INLINE)
    with pytest.raises(ConfigurationError, match="already a projection called 'Tasks'"):
        store.projections.add(Tasks(), INLINE)

    class NoType(SingleStreamProjection):  # type: ignore[type-arg]
        pass

    class Nothing(EventProjection):
        pass

    class NoDocument(SingleStreamProjection[TaskSummary]):
        @applies
        def on_dropped(self, event: TaskDropped) -> None: ...

    class Summaries(SingleStreamProjection[TaskSummary]):
        @applies
        def on_dropped(self, _: TaskDropped, summary: TaskSummary) -> None: ...

    class Others(Summaries):
        pass

    for projection, lifecycle, message in (
        (NoType(), INLINE, "must name its document type"),
        (Nothing(), INLINE, "does nothing"),
        (NoDocument(), INLINE, "and then the TaskSummary"),
        (QuestPartyProjection(), INLINE, "must be a UUID"),
        (DepartmentProjection(), LIVE, "cannot be live"),
        (Tasks(), ASYNC, "no daemon"),
    ):
        with pytest.raises(ConfigurationError, match=message):
            store.projections.add(projection, lifecycle)
    store.projections.add(Others(), INLINE)
    with pytest.raises(ConfigurationError, match="already has a projection"):
        store.projections.add(Summaries(), INLINE)
    with pytest.raises(ConfigurationError, match="no create or @applies"):
        store.projections.snapshot(User, SnapshotLifecycle.INLINE)
