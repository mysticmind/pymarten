"""Watching how an aggregate changes with each event, to find out why it is as it is."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from pymarten.events.model import Event

if TYPE_CHECKING:
    from pymarten.events.projections import AggregateSource
    from pymarten.session import QuerySession


@dataclass(frozen=True, slots=True)
class AggregateStep[T: BaseModel]:
    """What one event did to an aggregate."""

    event: Event[Any]
    before: T | None
    after: T | None
    """`None` if the event deleted the aggregate, or if there is none yet."""
    error: Exception | None = None
    """Why the event could not be applied. The next one then continues from the state before it."""


async def step_through[T: BaseModel](
    session: QuerySession,
    source: AggregateSource[T],
    identity: object,
    events: Sequence[Event[Any]],
    start: T | None = None,
    *,
    enriched: bool = False,
) -> list[AggregateStep[T]]:
    aggregator = source.aggregator
    if not enriched:
        await aggregator.enrich(session, events)
    steps: list[AggregateStep[T]] = []
    state = _copy(start)
    for event in events:
        try:
            # What applies the event may change the aggregate that it gets.
            outcome = await aggregator.decide(session, identity, [event], _copy(state), enriched=True)
        except Exception as error:
            steps.append(AggregateStep(event, state, state, error))
            continue
        after = outcome.aggregate
        if source.grouping is None:
            after = aggregator.at_version(after, event.version)
        steps.append(AggregateStep(event, state, after))
        state = after
    return steps


def _copy[T: BaseModel](aggregate: T | None) -> T | None:
    return aggregate.model_copy(deep=True) if aggregate is not None else None
