"""Aggregates that are built by one method for all events, instead of one for each type of event."""

import inspect
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from enum import Enum, auto
from types import NoneType
from typing import TYPE_CHECKING, Any, get_args, get_type_hints

from pydantic import BaseModel

from pymarten.errors import ConfigurationError
from pymarten.events.model import Event, blame, label
from pymarten.events.signatures import event_options

if TYPE_CHECKING:
    from pymarten.session import QuerySession


class ActionType(Enum):
    """What `determine_action` wants to happen to the document."""

    STORE = auto()
    """Store it. If it is soft-deleted, this brings it back."""
    NOTHING = auto()
    """Leave what is stored as it is."""
    DELETE = auto()
    """Delete it, or only mark it as deleted if its type has soft deletes."""
    HARD_DELETE = auto()
    """Delete it for good, even if its type has soft deletes."""
    STORE_THEN_SOFT_DELETE = auto()
    """Store its last state, and then mark it as deleted. Only for types with soft deletes."""
    UNDELETE_AND_STORE = auto()
    """Bring it back, and store it. Only for types with soft deletes."""


@dataclass(frozen=True, slots=True)
class Outcome[T]:
    """What became of an aggregate."""

    aggregate: T | None
    action: ActionType = ActionType.STORE


type Annotate = Callable[[Any, Event[Any]], Any]


@dataclass(frozen=True, slots=True)
class ExplicitCode:
    """The one method that builds an aggregate."""

    name: str
    call: Callable[..., Any]
    """Takes the aggregate, its id, a session, and an event or all of them."""
    handled: tuple[type, ...]
    takes_all: bool
    """Whether it takes all events at once and decides what happens to the document."""
    of_model: bool = False
    """Whether it is a method of the aggregate itself."""
    from_nothing: bool = False
    """Whether it also makes the first state, from `None`."""
    annotate: Annotate | None = None
    """What to do with the aggregate after each event."""

    def handles(self, event: Event[Any]) -> bool:
        return isinstance(event.data, self.handled)

    async def __call__(
        self,
        aggregate: Any,  # noqa: ANN401
        identity: object,
        session: QuerySession,
        events: Sequence[Event[Any]],
    ) -> Outcome[Any]:
        own = [event for event in events if self.handles(event)]
        if self.takes_all:
            if not own:
                return Outcome(aggregate, ActionType.NOTHING)
            aggregate, action = await self._run(aggregate, identity, session, own, own[-1])
            if action in (ActionType.DELETE, ActionType.HARD_DELETE):
                aggregate = None
            if aggregate is not None and self.annotate:
                for event in own:
                    aggregate = self.annotate(aggregate, event)
            return Outcome(aggregate, action)
        for event in own:
            aggregate = await self._run(aggregate, identity, session, event, event)
            if aggregate is not None and self.annotate:
                aggregate = self.annotate(aggregate, event)
        return Outcome(aggregate)

    async def _run(
        self, aggregate: object, identity: object, session: QuerySession, argument: object, last: Event[Any]
    ) -> Any:  # noqa: ANN401
        try:
            result = self.call(aggregate, identity, session, argument)
            return await result if isinstance(result, Awaitable) else result
        except Exception as error:
            what = f"the events up to {label(last)}" if self.takes_all else label(last)
            blame(error, last, f"{self.name} took {what} for {identity}")
            raise


def _hint(function: Callable[..., Any], count: int, position: int, where: str, usage: str) -> Any:  # noqa: ANN401
    names = [name for name in function.__code__.co_varnames[: function.__code__.co_argcount] if name != "self"]
    hints = get_type_hints(function)
    if len(names) != count or names[position] not in hints:
        raise ConfigurationError(f"{where} must be {usage}, with a type annotation for what it takes")
    return hints[names[position]]


def _handled(annotation: Any, where: str) -> tuple[tuple[type, ...], bool]:  # noqa: ANN401
    from pymarten.session import QuerySession

    options = event_options(annotation, where)
    if any(issubclass(event_type, QuerySession) for event_type, _ in options):
        raise ConfigurationError(f"{where} takes the session where the event should be, so swap them")
    if len(wants := {wants_metadata for _, wants_metadata in options}) > 1:
        raise ConfigurationError(f"{where} must take Event[...] for all types of events, or for none")
    return tuple(event_type for event_type, _ in options), wants.pop()


def code_of_model(owner: type[BaseModel]) -> ExplicitCode | None:
    """The method `evolve` or `evolve_async` of a model that builds itself."""
    found = [name for name in ("evolve", "evolve_async") if callable(getattr(owner, name, None))]
    if not found:
        return None
    if len(found) > 1:
        raise ConfigurationError(f"{owner.__name__} must have either evolve or evolve_async, not both")
    [name] = found
    method, where = getattr(owner, name), f"{owner.__name__}.{name}"
    if not inspect.isfunction(inspect.getattr_static(owner, name)):
        return _pure_code(owner, name, where)
    if name == "evolve":
        handled, wants_metadata = _handled(_hint(method, 1, 0, where, "evolve(self, event)"), where)
    else:
        usage = "evolve_async(self, event, session)"
        handled, wants_metadata = _handled(_hint(method, 2, 0, where, usage), where)

    async def call(aggregate: BaseModel, _: object, session: QuerySession, event: Event[Any]) -> object:
        argument = event if wants_metadata else event.data
        result = method(aggregate, argument) if name == "evolve" else await method(aggregate, argument, session)
        # A method that returns nothing has changed the aggregate itself.
        return result if result is not None or returns else aggregate

    returns = get_type_hints(method).get("return") not in (None, type(None))
    return ExplicitCode(where, call, handled, takes_all=False, of_model=True)


def _pure_code(owner: type[BaseModel], name: str, where: str) -> ExplicitCode:
    """A class method or static method that makes the next state from the last one, which is `None` at first."""
    method = getattr(owner, name)
    function = getattr(method, "__func__", method)
    parameters = list(inspect.signature(method).parameters)
    hints = get_type_hints(function)
    if name != "evolve" or len(parameters) != 2 or parameters[1] not in hints:
        raise ConfigurationError(f"{where} must be evolve(cls, state, event), with a type annotation for the event")
    if hints.get("return", NoneType) is NoneType:
        raise ConfigurationError(f"{where} must return the next state, and say so with a type annotation")
    handled, wants_metadata = _handled(hints[parameters[1]], where)

    def call(state: object, _: object, __: QuerySession, event: Event[Any]) -> object:
        return method(state, event if wants_metadata else event.data)

    return ExplicitCode(where, call, handled, takes_all=False, of_model=True, from_nothing=True)


def code_of_projection(projection: object, base: type, annotate: Annotate | None = None) -> ExplicitCode | None:
    """The method of a projection that overrides one of those that do nothing."""
    owner = type(projection)
    names = ("evolve", "evolve_async", "determine_action", "determine_action_async")
    found = [name for name in names if getattr(owner, name) is not getattr(base, name)]
    if not found:
        return None
    if len(found) > 1:
        raise ConfigurationError(f"{owner.__name__} must override only one of {' and '.join(found)}")
    [name] = found
    method, where = getattr(projection, name), f"{owner.__name__}.{name}"
    has_session, takes_all = name.endswith("_async"), name.startswith("determine")
    parameters = ["self", "snapshot", "identity", *["session"][:has_session], "events" if takes_all else "event"]
    usage = f"{name}({', '.join(parameters)})"
    annotation = _hint(getattr(owner, name), 3 + has_session, 2 + has_session, where, usage)
    if takes_all:
        annotation = next(iter(get_args(annotation)), Any)
    handled, wants_metadata = _handled(annotation, where)

    def call(aggregate: object, identity: object, session: QuerySession, argument: Any) -> object:  # noqa: ANN401
        if not wants_metadata:
            argument = [event.data for event in argument] if takes_all else argument.data
        return method(aggregate, identity, session, argument) if has_session else method(aggregate, identity, argument)

    return ExplicitCode(where, call, handled, takes_all, annotate=annotate)
