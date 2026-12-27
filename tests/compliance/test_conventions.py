"""Ports ``AggregationConventionCompliance``: which method of an aggregate takes an event, whenever it is built.

The details are in ``tests/unit/test_aggregation.py``.
"""

from collections.abc import AsyncIterator, Sequence
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, ProjectionLifecycle, SnapshotLifecycle, StoreOptions, applies
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "AggregationConvention"


class Created(BaseModel):
    name: str


class Changed(BaseModel):
    pass


class Added(Changed):
    pass


class Moved(Changed):
    pass


class Deleted(BaseModel):
    pass


class Unrelated(BaseModel):
    pass


class WithCreate(BaseModel):
    id: UUID | None = None
    name: str
    version: int = 0
    added: int = 0
    changed: int = 0

    @classmethod
    def create(cls, event: Created) -> WithCreate:
        return cls(name=event.name)

    @applies
    def on_created(self, _: Created) -> None:
        self.name += "!"

    @applies
    def on_added(self, _: Added) -> None:
        self.added += 1

    @applies
    def on_changed(self, _: Changed) -> None:
        self.changed += 1

    def should_delete(self, _: Deleted) -> bool:
        return True


class WithDefaults(BaseModel):
    id: UUID
    version: int = 0
    names: list[str] = []

    @applies
    def on_created(self, event: Created) -> None:
        self.names.append(event.name)


@pytest.fixture(params=ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
def lifecycle(request: pytest.FixtureRequest) -> ProjectionLifecycle:
    found: ProjectionLifecycle = request.param
    return found


@pytest.fixture
async def store(marten_databases: MartenDatabases, lifecycle: ProjectionLifecycle) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    is_async = lifecycle is ProjectionLifecycle.ASYNC
    conninfo = marten_databases.new(options) if is_async else marten_databases.for_options(options)
    async with DocumentStore(conninfo, options) as store:
        if lifecycle is not ProjectionLifecycle.LIVE:
            store.projections.snapshot(WithCreate, SnapshotLifecycle[lifecycle.name])
            store.projections.snapshot(WithDefaults, SnapshotLifecycle[lifecycle.name])
        yield store


@ports(
    SUITE,
    "create_handles_the_first_event_and_apply_only_the_rest",
    "create_wins_over_the_default_constructor_on_its_own_event",
    "an_unhandled_first_event_leaves_create_for_the_event_it_takes",
    "without_create_the_default_constructor_starts_and_apply_handles_every_event",
    "an_event_constructor_creates_the_aggregate_beside_should_delete",
    "should_delete_still_deletes_beside_an_event_constructor",
    "apply_methods_resolve_events_through_their_base_types",
    "an_apply_on_an_interface_handles_events_no_closer_apply_takes",
    "the_version_member_is_stamped_with_the_stream_version",
    "events_the_aggregate_does_not_handle_are_ignored_wherever_they_fall",
)
@pytest.mark.parametrize(
    ("events", "expected"),
    [
        ([Created(name="a"), Created(name="b")], WithCreate(name="a!", version=2)),
        ([Unrelated(), Created(name="a")], WithCreate(name="a", version=2)),
        ([Created(name="a"), Unrelated(), Added()], WithCreate(name="a", version=3, added=1)),
        ([Created(name="a"), Added(), Moved(), Changed()], WithCreate(name="a", version=4, added=1, changed=2)),
        ([Created(name="a"), Deleted()], None),
        ([Created(name="a"), Deleted(), Created(name="b")], WithCreate(name="b", version=3)),
        ([Created(name="a"), Unrelated(), Created(name="b")], WithDefaults(id=uuid4(), version=3, names=["a", "b"])),
    ],
)
async def test_conventions(
    store: DocumentStore,
    lifecycle: ProjectionLifecycle,
    events: Sequence[BaseModel],
    expected: Any,  # noqa: ANN401
) -> None:
    model = WithCreate if expected is None else type(expected)
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, *events)
        await session.save_changes()
    if lifecycle is ProjectionLifecycle.ASYNC:
        await store.projection_daemon().catch_up()
    async with store.query_session() as session:
        if lifecycle is ProjectionLifecycle.LIVE:
            found = await session.events.aggregate_stream(model, stream_id)
        else:
            found = await session.load(model, stream_id)
    assert found == (expected and expected.model_copy(update={"id": stream_id}))
