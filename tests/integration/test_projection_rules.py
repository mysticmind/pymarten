"""How projections are declared, what they refuse, and what they result in."""

from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any, Self, override
from uuid import UUID, uuid4

import pytest
from psycopg.sql import Identifier
from pydantic import BaseModel, Field
from sqlalchemy import Column, MetaData, String, Table, Uuid

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    FlatTableProjection,
    NewEvent,
    NewStream,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    fields,
    projects,
)
from tests.database import MartenDatabases

INLINE, LIVE = ProjectionLifecycle.INLINE, ProjectionLifecycle.LIVE
LIVE_TESTS, RULES, EVENTS, FLAT, BULK = (
    f"EventSourcingTests.{name}"
    for name in (
        "when_doing_live_aggregations",
        "aggregation_projection_validation_rules",
        "EventProjectionTests",
        "FlatTableProjectionTests",
        "BulkEventAppendTests",
    )
)


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str


class UserStarted(BaseModel):
    user_id: UUID


class UserUpdated(BaseModel):
    user_id: UUID


class Created(BaseModel):
    a: int
    b: int


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class Usage(BaseModel):
    id: UUID | None = None
    created: str | None = None
    updated_by: str | None = None
    event_id: UUID | None = None
    a: int = 0
    b: int = 0


async def user(session: QuerySession, user_id: UUID) -> str:
    found = await session.load(User, user_id)
    assert found is not None
    return found.name


class Plain(SingleStreamProjection[Usage]):
    def create(self, event: Created) -> Usage:
        return Usage(a=event.a, b=event.b)

    @applies
    def on_a(self, _: A, usage: Usage) -> None:
        usage.a += 1

    @applies
    def on_b(self, _: B, usage: Usage) -> Usage:
        return usage.model_copy(update={"b": usage.b + 1})


class WithMetadata(SingleStreamProjection[Usage]):
    def create(self, event: Event[Created]) -> Usage:
        assert isinstance(event.stream_id, UUID)
        return Usage(id=event.stream_id, a=event.data.a)

    @applies
    def on_a(self, event: Event[A], usage: Usage) -> None:
        usage.event_id = event.id


class LookingUp(SingleStreamProjection[Usage]):
    """Needs other documents for some events."""

    @override
    async def evolve_async(
        self, snapshot: Usage | None, identity: UUID, session: QuerySession, event: Event[Any], /
    ) -> Usage | None:
        usage = snapshot or Usage()
        match event.data:
            case UserStarted(user_id=user_id):
                return Usage(created=await user(session, user_id))
            case UserUpdated(user_id=user_id):
                usage.updated_by = await user(session, user_id)
            case Created(a=a, b=b):
                usage = Usage(a=a, b=b)
            case A():
                usage.a += 1
            case B():
                usage.b += 1
        return usage


async def live(
    databases: MartenDatabases,
    projection: SingleStreamProjection[Usage],
    *events: BaseModel,
    users: Sequence[User] = (),
) -> tuple[Usage, Sequence[Event[Any]]]:
    async with DocumentStore(
        databases.empty(), StoreOptions(schema=f"rules_{uuid4().hex}", auto_create=AutoCreate.ALL)
    ) as store:
        store.projections.add(projection, LIVE)
        store.events.register(UserStarted, UserUpdated, Created, A, B)
        async with store.lightweight_session() as session:
            session.store(*users)
            stream = session.events.start_stream(None, *events)
            await session.save_changes()
            usage = await session.events.aggregate_stream(Usage, stream)
            assert usage is not None
            assert usage.id == stream
            return usage, await session.events.fetch_stream(stream)


@pytest.mark.baseline(
    f"{LIVE_TESTS}.sync_apply_and_default_create",
    f"{LIVE_TESTS}.sync_apply_and_specific_create",
    f"{LIVE_TESTS}.using_event_metadata",
)
async def test_live_aggregates(marten_databases: MartenDatabases) -> None:
    usage, _ = await live(marten_databases, Plain(), A(), B(), B())
    assert (usage.a, usage.b) == (1, 2)
    usage, _ = await live(marten_databases, Plain(), Created(a=2, b=3), B(), A(), B())
    assert (usage.a, usage.b) == (3, 5)
    usage, events = await live(marten_databases, WithMetadata(), Created(a=2, b=3), A())
    assert usage.event_id == events[1].id


@pytest.mark.baseline(
    f"{LIVE_TESTS}.async_create_and_apply_with_session",
    f"{LIVE_TESTS}.using_sync_value_task_with_otherwise_async_create",
    f"{LIVE_TESTS}.async_create_and_sync_apply",
    f"{LIVE_TESTS}.sync_create_and_async_apply",
)
async def test_live_aggregates_that_look_something_up(marten_databases: MartenDatabases) -> None:
    creator, updater = User(name="Creator"), User(name="Updater")
    started, updated = UserStarted(user_id=creator.id), UserUpdated(user_id=updater.id)

    async def built(*events: BaseModel) -> tuple[str | None, str | None, int, int]:
        usage, _ = await live(marten_databases, LookingUp(), *events, users=[creator, updater])
        return usage.created, usage.updated_by, usage.a, usage.b

    assert await built(started, updated) == ("Creator", "Updater", 0, 0)
    assert await built(A(), A(), A()) == (None, None, 3, 0)
    assert await built(started, B(), A(), B()) == ("Creator", None, 1, 2)
    assert await built(Created(a=2, b=3), updated, B(), A()) == (None, "Updater", 3, 4)


# What is refused


class NotAnEvent:
    pass


class WrongParameter(SingleStreamProjection[Usage]):
    @applies
    def on_a(self, _: A, session: DocumentSession) -> None:
        pass


class TwoParameters(SingleStreamProjection[Usage]):
    @applies
    def on_a(self, _: A, usage: Usage, session: DocumentSession) -> None:
        pass


class NoEvent(SingleStreamProjection[Usage]):
    @applies
    def on_nothing(self) -> None:
        pass


class NoAnnotation(SingleStreamProjection[Usage]):
    @applies
    def on_a(self, event, usage: Usage) -> None:  # type: ignore[no-untyped-def]  # noqa: ANN001
        pass


class WrongResult(SingleStreamProjection[Usage]):
    @applies
    def on_a(self, _: A, usage: Usage) -> str:
        return f"{usage}"


class WrongCreate(SingleStreamProjection[Usage]):
    def create(self, _: A) -> User:
        return User(name="")


class WrongDecision(SingleStreamProjection[Usage]):
    def create(self, _: A) -> Usage:
        return Usage()

    def should_delete(self, _: B) -> Usage:
        return Usage()


class NotAsync(SingleStreamProjection[Usage]):
    @applies
    async def on_a(self, _: A, usage: Usage) -> None:
        pass


class Nothing(SingleStreamProjection[Usage]):
    pass


class Swapped(SingleStreamProjection[Usage]):
    async def evolve_async(  # type: ignore[override]
        self,
        usage: Usage | None,
        identity: UUID,  # noqa: ARG002
        event: Event[Any],  # noqa: ARG002
        session: QuerySession,  # noqa: ARG002
        /,
    ) -> Usage | None:
        return usage


class NoEvents(EventProjection):
    pass


@pytest.mark.baseline(
    f"{RULES}.find_invalid_argument_type",
    f"{RULES}.missing_event_altogether",
    f"{RULES}.invalid_return_type",
    f"{RULES}.validation_errors_on_empty_aggregation",
    f"{EVENTS}.empty_projection_throws_validation_error",
)
@pytest.mark.parametrize(
    ("projection", "problem"),
    [
        (WrongParameter, "WrongParameter.on_a receives the Usage after the event, not .*DocumentSession"),
        (TwoParameters, "must take one event, with a type annotation, and then the Usage"),
        (NoEvent, "must take one event"),
        (NoAnnotation, "must take one event, with a type annotation"),
        (WrongResult, "WrongResult.on_a must return the Usage or nothing, not str"),
        (WrongCreate, "WrongCreate.create must return the Usage or nothing, not .*User"),
        (WrongDecision, "WrongDecision.should_delete must return a bool"),
        (NotAsync, "NotAsync.on_a cannot be async: use evolve_async"),
        (Swapped, "Swapped.evolve_async takes the session where the event should be"),
        (Nothing, "Nothing builds nothing"),
        (NoEvents, "NoEvents does nothing"),
    ],
)
def test_mistakes(projection: Callable[[], Any], problem: str) -> None:
    with pytest.raises(ConfigurationError, match=problem):
        DocumentStore("").projections.add(projection(), INLINE)


class Base(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_a(self, _: A) -> Self:
        return self.model_copy(update={"count": self.count + 1})

    @applies
    def on_b(self, _: B) -> Base:
        return self


class Derived(Base):
    pass


class Generic[T: BaseModel](SingleStreamProjection[T]):
    @applies
    def on_a(self, _: A, aggregate: T) -> T | None:
        return aggregate


class Usages(Generic[Usage]):
    pass


@pytest.mark.baseline(
    f"{RULES}.happy_path_validation_for_aggregation", f"{RULES}.marten_can_guess_the_event_based_on_what_is_left"
)
def test_what_is_allowed() -> None:
    store = DocumentStore("")
    for model in (Base, Derived):
        store.projections.snapshot(model, SnapshotLifecycle.INLINE)
    store.projections.add(Usages(), INLINE)


async def test_a_result_without_a_type(marten_databases: MartenDatabases) -> None:
    """It would be lost."""

    class Forgetful(SingleStreamProjection[Usage]):
        @applies
        def on_a(self, _: A, usage: Usage):  # type: ignore[no-untyped-def]  # noqa: ANN202
            return usage.model_copy(update={"a": 1})

    with pytest.raises(ConfigurationError, match="needs a return type"):
        await live(marten_databases, Forgetful(), A())


@pytest.mark.baseline(f"{RULES}.aggregate_id_is_wrong_type_1", f"{RULES}.aggregate_id_is_wrong_type_2")
@pytest.mark.parametrize("identity", StreamIdentity)
def test_ids_that_do_not_fit(identity: StreamIdentity) -> None:
    class Named(Base):
        id: str  # type: ignore[assignment]

    wrong = Named if identity is StreamIdentity.GUID else Derived
    store = DocumentStore("", StoreOptions(stream_identity=identity))
    with pytest.raises(ConfigurationError, match=f"{wrong.__name__}.id"):
        store.projections.snapshot(wrong, SnapshotLifecycle.ASYNC)


# Projections of single events


class NewUser(BaseModel):
    name: str


class UserGone(BaseModel):
    name: str


class Calling(EventProjection):
    @projects
    def on_new(self, event: NewUser, session: DocumentSession) -> None:
        session.store(User(name=event.name))

    @projects
    def on_gone(self, event: UserGone, session: DocumentSession) -> None:
        session.delete_where(User, fields(User).name == event.name)


class Returning(Calling):
    @projects
    def on_new(self, event: NewUser) -> User:  # type: ignore[override]
        return User(name=event.name)


class SeeingMetadata(Calling):
    @projects
    def on_new(self, event: Event[NewUser]) -> User:  # type: ignore[override]
        assert event.stream_id
        return User(name=event.data.name)


class Deciding(EventProjection):
    """One method for all events."""

    @projects
    def on_event(self, event: Event[NewUser | UserGone], session: DocumentSession) -> None:
        match event.data:
            case NewUser(name=name):
                session.store(User(name=name))
            case UserGone(name=name):
                session.delete_where(User, fields(User).name == name)


@pytest.mark.baseline(
    f"{EVENTS}.documents_created_by_event_projection_should_be_registered_as_document_types",
    f"{EVENTS}.use_simple_synchronous_project_methods",
    f"{EVENTS}.use_simple_synchronous_project_methods_with_inline_lambdas",
    f"{EVENTS}.synchronous_create_method",
    f"{EVENTS}.using_explicit_apply_method",
    f"{EVENTS}.use_event_metadata",
    f"{EVENTS}.use_event_metadata_with_string_stream_identity",
    f"{EVENTS}.synchronous_with_transform_method",
)
@pytest.mark.parametrize("projection", [Calling, Returning, SeeingMetadata, Deciding])
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_single_events(
    marten_databases: MartenDatabases, projection: Callable[[], EventProjection], identity: StreamIdentity
) -> None:
    options = StoreOptions(
        schema=f"single_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=identity
    )
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        store.projections.add(projection(), INLINE)
        if projection is not Deciding:
            # The table is made with all others, if the projection says what it returns.
            assert (User in store.documents.models) == (projection is not Calling)
        stream = session.events.start_stream(None, NewUser(name="one"), NewUser(name="two"))
        await session.save_changes()
        names = session.query(User).order_by(fields(User).name).select(fields(User).name)
        assert await names.to_list() == ["one", "two"]
        session.events.append(stream, UserGone(name="one"))
        await session.save_changes()
        assert await names.to_list() == ["two"]


# Tables


def boxes(schema: str | None = None) -> FlatTableProjection:
    class Boxes(FlatTableProjection):
        table = Table("boxes", MetaData(schema=schema), Column("id", Uuid, primary_key=True), Column("name", String))

    projection = Boxes()
    projection.project(NewUser).map("name")
    projection.delete(UserGone)
    return projection


@pytest.mark.baseline(
    f"{FLAT}.happy_path_validation_with_Guid_stream_identity",
    f"{FLAT}.use_explicit_schema_name_1",
    f"{FLAT}.use_explicit_schema_name_2",
    f"{FLAT}.use_schema_from_document_store_options",
    f"{FLAT}.use_schema_from_event_graph",
)
async def test_schemas_of_tables(marten_databases: MartenDatabases) -> None:
    ours, special = (f"{name}_{uuid4().hex}" for name in ("ours", "special"))
    options = StoreOptions(schema=ours, event_schema=f"{ours}_events", auto_create=AutoCreate.CREATE_OR_UPDATE)
    # The schema of the events is one like any other.
    for chosen in (None, special, f"{ours}_events"):
        async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
            store.projections.add(boxes(chosen), INLINE)
            stream = session.events.start_stream(None, NewUser(name="one"))
            await session.save_changes()
            where = Identifier(chosen or ours, "boxes")
            assert await session.query_rows(str, t"select id::text from {where:i}") == [str(stream)]


@pytest.mark.baseline(
    f"{FLAT}.validation_fails_with_no_event_handlers",
    f"{FLAT}.validation_fails_with_no_primary_key",
    f"{FLAT}.validation_fails_with_multi_column_primary_key",
)
def test_tables_that_cannot_be_used() -> None:
    def table(*columns: Column[Any]) -> type[FlatTableProjection]:
        return type("Wrong", (FlatTableProjection,), {"table": Table("wrong", MetaData(), *columns)})

    with pytest.raises(ConfigurationError, match="one column as its primary key"):
        table(Column("id", Uuid))()
    with pytest.raises(ConfigurationError, match="one column as its primary key"):
        table(Column("id", Uuid, primary_key=True), Column("name", String, primary_key=True))()
    empty = table(Column("id", Uuid, primary_key=True))()
    with pytest.raises(ConfigurationError, match="nothing to do"):
        DocumentStore("").projections.add(empty, INLINE)


# Many streams at once


@pytest.mark.baseline(
    f"{BULK}.string_identity_with_all_metadata",
    f"{BULK}.conjoined_tenancy_with_all_metadata",
    f"{BULK}.archived_partitioning_with_guid_identity",
    f"{BULK}.archived_partitioning_with_string_identity",
    f"{BULK}.archived_partitioning_with_conjoined_tenancy",
    f"{BULK}.archived_partitioning_with_conjoined_tenancy_and_string_identity",
    f"{BULK}.high_water_mark_updated",
    f"{BULK}.full_combination_all_options_enabled",
)
@pytest.mark.parametrize("partitions", [False, True])
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_bulk_inserts_with_all_options(
    marten_databases: MartenDatabases, identity: StreamIdentity, tenancy: TenancyStyle, *, partitions: bool
) -> None:
    options = StoreOptions(
        stream_identity=identity,
        tenancy=tenancy,
        partition_archived_streams=partitions,
        event_metadata=True,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
    )
    tenant = "acme" if tenancy is TenancyStyle.CONJOINED else None

    def event(number: int) -> NewEvent[NewUser]:
        return NewEvent(
            NewUser(name=f"{number}"),
            correlation_id=f"corr-{number}",
            causation_id=f"cause-{number}",
            user_name=f"user-{number}",
            headers={"number": number},
            timestamp=datetime(2026, 1, 1, number, tzinfo=UTC),
        )

    ids = [uuid4() if identity is StreamIdentity.GUID else f"stream-{n}" for n in range(10)]
    async with (
        DocumentStore(marten_databases.new(None), options) as store,
        store.query_session(tenant=tenant) as session,
    ):
        streams = [NewStream(id=stream, events=[event(n) for n in range(3)]) for stream in ids]
        assert await store.bulk_insert_streams(streams, tenant=tenant) == 30
        stats = await store.fetch_event_store_statistics()
        assert (stats.stream_count, stats.event_count, stats.event_sequence_number) == (10, 30, 30)
        loaded = await session.events.fetch_stream(ids[4])
        assert [event.version for event in loaded] == [1, 2, 3]
        assert {event.tenant_id for event in loaded} == {tenant or "*DEFAULT*"}
        assert [(e.correlation_id, e.causation_id, e.user_name, e.headers) for e in loaded] == [
            (f"corr-{n}", f"cause-{n}", f"user-{n}", {"number": n}) for n in range(3)
        ]
        assert len(await session.events.query_all_raw_events().to_list()) == 30


# Aggregates with less usual methods


class Usual(BaseModel):
    id: UUID | str = ""
    user_name: str | None = None
    a: int = 0
    b: int = 0

    @classmethod
    def create(cls, _: B) -> Self:
        return cls(b=1)

    @applies
    def on_a(self, _: A) -> Usual:
        return Usual(a=self.a + 1, b=self.b, user_name=self.user_name)


@pytest.mark.baseline(
    "EventSourcingTests.stream_aggregation.create_with_event_constructor",
    "EventSourcingTests.stream_aggregation.use_immutable_apply",
    "EventSourcingTests.stream_aggregation.stream_id_is_set",
    "EventSourcingTests.stream_aggregation.stream_id_is_set_as_string",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_aggregates_that_are_replaced(marten_databases: MartenDatabases, identity: StreamIdentity) -> None:
    options = StoreOptions(
        schema=f"replaced_{uuid4().hex}", stream_identity=identity, auto_create=AutoCreate.CREATE_OR_UPDATE
    )
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        stream = session.events.start_stream(None, B())
        await session.save_changes()
        assert await session.events.aggregate_stream(Usual, stream) == Usual(id=stream, b=1)
        session.events.append(stream, A(), A())
        await session.save_changes()
        assert await session.events.aggregate_stream(Usual, stream) == Usual(id=stream, a=2, b=1)
