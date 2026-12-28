"""Scenarios to test projections with. Ports ``ProjectionScenarioCompliance``."""

import re
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    EventProjection,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    projects,
)
from pymarten.testing import ProjectionScenario
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "ProjectionScenario"
OPTIONS = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)


class QuestStarted(BaseModel):
    name: str


class MemberJoined(BaseModel):
    name: str


class QuestEnded(BaseModel):
    pass


class _Quest(BaseModel):
    name: str = ""
    members: list[str] = []
    ended: bool = False

    @applies
    def start(self, event: QuestStarted) -> None:
        self.name = event.name

    @applies
    def join(self, event: MemberJoined) -> None:
        if event.name == "Sauron":
            raise ValueError("not him")
        self.members.append(event.name)

    @applies
    def end(self, _: QuestEnded) -> None:
        self.ended = True


class Quest(_Quest):
    id: UUID


class QuestByKey(_Quest):
    id: str


class Bystander(BaseModel):
    id: UUID
    note: str


@pytest.fixture(params=list(SnapshotLifecycle), ids=lambda lifecycle: lifecycle.name.lower())
async def quests(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.new(OPTIONS), OPTIONS) as store:
        store.projections.snapshot(Quest, request.param)
        yield store


@ports(
    SUITE,
    "a_scenario_asserts_against_the_projected_document",
    "steps_run_in_order_with_assertions_seeing_only_what_preceded_them",
    "document_should_not_exist_passes_when_nothing_was_projected",
    "append_accepts_an_enumerable_of_events",
    "an_async_projection_gets_a_daemon_for_the_duration_of_the_run",
)
async def test_events_are_applied_at_once(quests: DocumentStore) -> None:
    async with ProjectionScenario(quests) as scenario:
        stream = uuid4()
        assert await scenario.start_stream(stream, QuestStarted(name="Ring"), MemberJoined(name="Frodo")) == stream
        assert await scenario.load(Quest, stream) == Quest(id=stream, name="Ring", members=["Frodo"])
        await scenario.append(stream, *[MemberJoined(name="Sam"), QuestEnded()])
        assert await scenario.load(Quest, stream) == Quest(id=stream, name="Ring", members=["Frodo", "Sam"], ended=True)
        assert await scenario.load(Quest, uuid4()) is None


@ports(
    SUITE,
    "start_stream_hands_back_the_generated_stream_id",
    "the_append_events_lambda_runs_arbitrary_event_operations",
    "the_general_assertion_hook_gets_a_usable_query_session",
    "a_trailing_append_with_no_assertion_after_it_is_still_committed",
    "an_arrange_only_scenario_actually_writes",
)
@pytest.mark.baseline(
    "DaemonTests.projection_scenario_quality_tests.start_stream_returns_the_generated_stream_id",
    "DaemonTests.scenario_trailing_action_tests.trailing_append_is_committed",
    "DaemonTests.scenario_trailing_action_tests.arrange_only_scenario_actually_writes",
)
async def test_other_ways_to_save_and_look(quests: DocumentStore) -> None:
    async with ProjectionScenario(quests) as scenario:
        generated = await scenario.start_stream(None, QuestStarted(name="First"))
        async with scenario.session() as session:
            second = session.events.start_stream(None, QuestStarted(name="Second"))
            session.events.append(generated, MemberJoined(name="Frodo"))
        async with scenario.query_session() as session:
            assert {quest.name for quest in await session.query(Quest).to_list()} == {"First", "Second"}
        await scenario.append(second, QuestEnded())
    async with quests.query_session() as session:
        assert [event.data for event in await session.events.fetch_stream(second)] == [
            QuestStarted(name="Second"),
            QuestEnded(),
        ]
        assert len(await session.events.fetch_stream(generated)) == 2


@ports(
    SUITE,
    "a_second_scenario_starts_from_a_clean_slate",
    "the_teardown_leaves_unrelated_documents_alone",
    "opting_out_of_the_teardown_retains_prior_events_and_documents",
)
@pytest.mark.baseline(
    "DaemonTests.projection_scenario_quality_tests.opting_out_of_deleting_existing_data_retains_prior_events_and_documents",
)
async def test_what_is_deleted_first(quests: DocumentStore) -> None:
    stream, bystander = uuid4(), Bystander(id=uuid4(), note="keep me")
    async with quests.lightweight_session() as session:
        session.store(bystander)
        await session.save_changes()
    for _ in range(2):
        async with ProjectionScenario(quests) as scenario:
            assert await scenario.load(Quest, stream) is None
            await scenario.start_stream(stream, QuestStarted(name="Ring"), MemberJoined(name="Frodo"))
            assert await scenario.load(Quest, stream) == Quest(id=stream, name="Ring", members=["Frodo"])
    async with ProjectionScenario(quests, delete_existing_data=False) as scenario:
        await scenario.append(stream, MemberJoined(name="Sam"))
        assert await scenario.load(Quest, stream) == Quest(id=stream, name="Ring", members=["Frodo", "Sam"])
        assert await scenario.load(Bystander, bystander.id) == bystander


@ports(SUITE, "a_failed_action_stops_the_run_and_skips_the_remaining_steps")
@pytest.mark.baseline(
    "DaemonTests.projection_scenario_quality_tests.a_failed_action_stops_the_scenario_and_skips_the_remaining_steps",
)
async def test_failures(quests: DocumentStore) -> None:
    async with ProjectionScenario(quests) as scenario:
        with pytest.raises(ValueError, match="not him"):
            await scenario.start_stream(None, MemberJoined(name="Sauron"))
    with pytest.raises(ConfigurationError, match=re.escape("`async with`")):
        await scenario.append(uuid4(), QuestEnded())


@ports(SUITE, "a_string_key_flows_through_the_object_id_load_dispatch")
async def test_strings_and_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
        tenancy=TenancyStyle.CONJOINED,
    )
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.snapshot(QuestByKey, SnapshotLifecycle.ASYNC)
        async with ProjectionScenario(store, tenant="shire") as scenario:
            await scenario.start_stream("quest/1", QuestStarted(name="Ring"))
            assert await scenario.load(QuestByKey, "quest/1") == QuestByKey(id="quest/1", name="Ring")
            assert await scenario.load(QuestByKey, "quest/2") is None


class UserCreated(BaseModel):
    user_id: UUID
    name: str


class UserDeleted(BaseModel):
    user_id: UUID


class User(BaseModel):
    id: UUID
    name: str


class Users(EventProjection):
    @projects
    def on_created(self, event: UserCreated, session: DocumentSession) -> None:
        session.store(User(id=event.user_id, name=event.name))

    @projects
    def on_deleted(self, event: UserDeleted, session: DocumentSession) -> None:
        session.delete(User, event.user_id)


USERS = "DaemonTests.event_projection_scenario_tests"


@pytest.mark.baseline(
    f"{USERS}.happy_path_test_with_inline_projection",
    f"{USERS}.happy_path_test_with_inline_projection_multi_tenanted",
    f"{USERS}.happy_path_test_with_inline_projection_async",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_documents_that_events_create_and_delete(
    marten_databases: MartenDatabases, lifecycle: ProjectionLifecycle, tenancy: TenancyStyle
) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy)
    is_conjoined = tenancy is TenancyStyle.CONJOINED
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.add(Users(), lifecycle)
        async with ProjectionScenario(store, tenant="purple" if is_conjoined else None) as scenario:
            users = [User(id=uuid4(), name=name) for name in ("Kareem", "Magic", "James")]
            for user in users:
                await scenario.append(uuid4(), UserCreated(user_id=user.id, name=user.name))
            assert [await scenario.load(User, user.id) for user in users] == users
            await scenario.append(uuid4(), UserDeleted(user_id=users[1].id))
            assert [await scenario.load(User, user.id) for user in users] == [users[0], None, users[2]]
        if is_conjoined:
            async with store.query_session(tenant="green") as session:
                assert await session.query(User).to_list() == []
