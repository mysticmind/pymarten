"""Ports the live half of ``AggregationConventionCompliance``, which needs no database."""

from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, ConfigDict

from pymarten import DEFAULT_TENANT, ConfigurationError, Event, QuerySession, applies
from pymarten.events.aggregation import Aggregator
from pymarten.naming import type_alias

SUITE = "AggregationConventionCompliance"
STREAM = uuid4()


def stream(*data: BaseModel) -> list[Event[Any]]:
    return [
        Event(
            id=uuid4(),
            sequence=version,
            version=version,
            stream_id=STREAM,
            type_name=type_alias(type(event).__name__),
            data=event,
            timestamp=datetime.now(UTC),
            tenant_id=DEFAULT_TENANT,
        )
        for version, event in enumerate(data, 1)
    ]


async def fold[T: BaseModel](aggregator: Aggregator[T], events: list[Event[Any]]) -> T | None:
    # These aggregates look nothing up, so they need no session.
    return await aggregator.fold(cast("QuerySession", None), events)


class Incremented(BaseModel):
    pass


class Unrelated(BaseModel):
    pass


class CounterWithCreate(BaseModel):
    model_config = ConfigDict(frozen=True)
    id: UUID
    created: int
    applied: int = 0

    @classmethod
    def create(cls, event: Event[Incremented]) -> CounterWithCreate:
        assert isinstance(event.stream_id, UUID)
        return cls(id=event.stream_id, created=1)

    @applies
    def on_incremented(self, _: Incremented) -> CounterWithCreate:
        return self.model_copy(update={"applied": self.applied + 1})


class CounterWithDefaults(BaseModel):
    id: UUID
    applied: int = 0

    @applies
    def on_incremented(self, _: Incremented) -> None:
        self.applied += 1


@pytest.mark.compliance(
    f"{SUITE}.create_handles_the_first_event_and_apply_only_the_rest",
    f"{SUITE}.create_wins_over_the_default_constructor_on_its_own_event",
    f"{SUITE}.an_unhandled_first_event_leaves_create_for_the_event_it_takes",
)
@pytest.mark.parametrize("before", [[], [Unrelated()]], ids=["first", "after-an-unhandled-event"])
async def test_create_takes_its_event_and_apply_the_rest(before: list[BaseModel]) -> None:
    events = stream(*before, Incremented(), Incremented(), Incremented())
    assert await fold(Aggregator(CounterWithCreate), events) == CounterWithCreate(id=STREAM, created=1, applied=2)


@pytest.mark.compliance(f"{SUITE}.without_create_the_default_constructor_starts_and_apply_handles_every_event")
async def test_without_create_the_defaults_start_the_aggregate() -> None:
    events = stream(Incremented(), Incremented(), Incremented())
    assert await fold(Aggregator(CounterWithDefaults), events) == CounterWithDefaults(id=STREAM, applied=3)


class ThingCreated(BaseModel):
    name: str


class ThingDeleted(BaseModel):
    pass


class Thing(BaseModel):
    id: UUID | None = None
    name: str
    version: int = 0

    @classmethod
    def create(cls, event: ThingCreated) -> Thing:
        return cls(name=event.name)

    def should_delete(self, _: ThingDeleted) -> bool:
        return True


@pytest.mark.compliance(
    f"{SUITE}.should_delete_still_deletes_beside_an_event_constructor",
    f"{SUITE}.an_event_constructor_creates_the_aggregate_beside_should_delete",
)
async def test_should_delete_and_creating_again() -> None:
    aggregator = Aggregator(Thing)
    assert await fold(aggregator, stream(ThingCreated(name="a"))) == Thing(id=STREAM, name="a", version=1)
    assert await fold(aggregator, stream(ThingCreated(name="a"), ThingDeleted())) is None
    again = await fold(aggregator, stream(ThingCreated(name="a"), ThingDeleted(), ThingCreated(name="b")))
    assert again == Thing(id=STREAM, name="b", version=3)


@pytest.mark.compliance(f"{SUITE}.the_version_member_is_stamped_with_the_stream_version")
@pytest.mark.compliance(f"{SUITE}.events_the_aggregate_does_not_handle_are_ignored_wherever_they_fall")
async def test_unhandled_events_only_move_the_version() -> None:
    assert await fold(Aggregator(Thing), stream(Unrelated(), ThingCreated(name="a"), Unrelated())) == Thing(
        id=STREAM, name="a", version=3
    )


class SomethingChanged(BaseModel):
    pass


class SomethingAdded(SomethingChanged):
    pass


class SomethingMoved(SomethingChanged):
    pass


class Something(BaseModel):
    id: UUID
    added: int = 0
    changed: int = 0
    other: int = 0

    @applies
    def on_added(self, _: SomethingAdded) -> None:
        self.added += 1

    @applies
    def on_changed(self, _: SomethingChanged) -> None:
        self.changed += 1

    @applies
    def on_anything_else(self, _: Event[Any]) -> None:
        self.other += 1


@pytest.mark.compliance(
    f"{SUITE}.apply_methods_resolve_events_through_their_base_types",
    f"{SUITE}.an_apply_on_an_interface_handles_events_no_closer_apply_takes",
)
async def test_the_closest_base_class_handles_an_event() -> None:
    events = stream(SomethingAdded(), SomethingMoved(), SomethingChanged(), Unrelated())
    assert await fold(Aggregator(Something), events) == Something(id=STREAM, added=1, changed=2, other=1)


class Either(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_either(self, _: Incremented | Event[Unrelated]) -> None:
        self.count += 1


async def test_one_method_can_take_several_events() -> None:
    assert await fold(Aggregator(Either), stream(Incremented(), Unrelated())) == Either(id=STREAM, count=2)


async def test_a_first_event_that_cannot_start_the_aggregate_is_an_error() -> None:
    class Strict(BaseModel):
        id: UUID
        name: str

        @applies
        def on_incremented(self, _: Incremented) -> None: ...

    with pytest.raises(ConfigurationError, match="cannot start from 'incremented'"):
        await fold(Aggregator(Strict), stream(Incremented()))


def test_a_model_without_event_methods_is_not_an_aggregate() -> None:
    with pytest.raises(ConfigurationError, match="cannot be built from events"):
        Aggregator(Unrelated)
