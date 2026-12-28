"""Reads from the signature of a method which events it wants."""

import inspect
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from types import NoneType, UnionType
from typing import Annotated, Any, TypeAliasType, Union, get_args, get_origin, get_type_hints

from pymarten.errors import ConfigurationError
from pymarten.events.model import Event


def members_of_union(annotation: Any) -> Iterator[Any]:  # noqa: ANN401
    """Every type in a union, which can have a name, or an annotation such as a discriminator for Pydantic."""
    if isinstance(annotation, TypeAliasType):
        yield from members_of_union(annotation.__value__)
    elif get_origin(annotation) is Annotated:
        yield from members_of_union(annotation.__origin__)
    elif get_origin(annotation) in (Union, UnionType):
        for option in get_args(annotation):
            yield from members_of_union(option)
    else:
        yield annotation


def event_options(annotation: Any, where: str) -> list[tuple[type, bool]]:  # noqa: ANN401
    """Every event type an annotation stands for, as in ``OrderPlaced | OrderShipped``. See `event_option`."""
    result = []
    for option in members_of_union(annotation):
        # Event[OrderPlaced | OrderShipped] is the same as Event[OrderPlaced] | Event[OrderShipped].
        inner = get_args(option) if get_origin(option) is Event else ()
        for part in members_of_union(inner[0]) if inner else [option]:
            event_type, wants_metadata = event_option(part)
            if not isinstance(event_type, type):
                raise ConfigurationError(f"{where} has an event parameter of type {part}, which is not a class")
            result.append((event_type, wants_metadata or bool(inner)))
    return result


def event_option(annotation: Any) -> tuple[Any, bool]:  # noqa: ANN401
    """The event type an annotation stands for, and whether it asks for the metadata too: ``Event[OrderPlaced]``."""
    wants_metadata = annotation is Event or get_origin(annotation) is Event
    event_type = next(iter(get_args(annotation)), Any) if wants_metadata else annotation
    return object if event_type is Any else event_type, wants_metadata


@dataclass(frozen=True, slots=True)
class Signature:
    """What a method that receives events takes and returns."""

    event_types: list[tuple[type, bool]]
    extra: int
    """How many parameters follow the event."""
    extra_types: tuple[Any, ...]
    """Their annotations, `Any` if there is none."""
    returns: Any
    where: str
    """Which method this is, for messages."""
    is_async: bool


def signature_of(
    function: Callable[..., Any], owner: type, extra: tuple[int, ...] = (0,), then: str = "", *, bound: bool = True
) -> Signature:
    """Read the signature of a method whose first parameter is an event, after `self` or `cls` if it is bound."""
    where = f"{owner.__name__}.{function.__name__}"
    parameters = list(inspect.signature(function).parameters)[1 if bound else 0 :]
    hints = get_type_hints(function)
    if len(parameters) - 1 not in extra or parameters[0] not in hints:
        raise ConfigurationError(f"{where} must take one event, with a type annotation{then}")
    return Signature(
        event_types=event_options(hints[parameters[0]], where),
        extra=len(parameters) - 1,
        extra_types=tuple(hints.get(name, Any) for name in parameters[1:]),
        returns=hints.get("return", NoneType),
        where=where,
        is_async=inspect.iscoroutinefunction(function),
    )
