"""The decider pattern: two pure functions, one that decides on events and one that builds the state from them::

    type OrderEvent = OrderPlaced | OrderShipped


    class Order(BaseModel, frozen=True):
        id: UUID
        carrier: str | None = None

        @classmethod
        def evolve(cls, order: Order | None, event: Event[OrderEvent]) -> Order | None:
            match event.data:
                case OrderPlaced():
                    return cls(id=event.stream_id)
                case OrderShipped(carrier=carrier) if order:
                    return order.model_copy(update={"carrier": carrier})
            return order


    def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None:
        if order is None:
            raise OrderNotFound(command.order_id)
        return OrderShipped(carrier=command.carrier) if order.carrier is None else None


    await store.decide(Order, command.order_id, ship, command)

Neither needs a database, so both are easy to test. And because deciding changes nothing, it can be repeated when others
have changed the stream in the meantime.
"""

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from typing import Any

from pydantic import BaseModel

from pymarten.errors import ConcurrencyError, ConfigurationError
from pymarten.events.model import NewEvent

type Decision = BaseModel | NewEvent[Any] | Iterable[BaseModel | NewEvent[Any]] | None
"""What was decided: one event, several, or none."""

type Decide[C, S] = Callable[[C, S | None], Decision]
"""Decides which events follow from a command. The state is `None` if there are no events yet.

To refuse the command, raise an error of your own.
"""

_DELAYS = (0.01, 0.03, 0.1, 0.3)


def events_of[C, S](decide: Decide[C, S], command: C, state: S | None) -> list[BaseModel | NewEvent[Any]]:
    """The events that a decider decides on."""
    decision: object = decide(command, state)
    if decision is None:
        return []
    if isinstance(decision, BaseModel | NewEvent):
        return [decision]
    name = getattr(decide, "__qualname__", repr(decide))
    if isinstance(decision, Awaitable):
        if asyncio.iscoroutine(decision):
            decision.close()
        raise ConfigurationError(f"{name} must not be async; look things up before, and add them to the command")
    if not isinstance(decision, Iterable) or isinstance(decision, str | bytes):
        raise ConfigurationError(f"{name} must return events or None, not {decision!r}")
    events = list(decision)
    for event in events:
        if not isinstance(event, BaseModel | NewEvent):
            raise ConfigurationError(f"{name} must return events or None, not a list with {event!r}")
    return events


async def repeat[R](attempt: Callable[[], Awaitable[R]], retries: int) -> R:
    """Decide again, on the new state, if someone else was faster."""
    for number in range(retries):
        try:
            return await attempt()
        except ConcurrencyError:
            await asyncio.sleep(_DELAYS[min(number, len(_DELAYS) - 1)])
    return await attempt()
