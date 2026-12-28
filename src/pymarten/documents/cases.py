"""How the stored JSON of a union tells which of its types it holds, as in Marten.

There is nothing in the JSON for this, except what the models have themselves. So models are told apart by the value of
a `Literal` field, or by the fields that only some of them have, and other types by their kind of JSON.
"""

from collections.abc import Iterator
from datetime import date, time, timedelta
from decimal import Decimal
from enum import Enum
from types import UnionType
from typing import Any, Literal, Union, get_args, get_origin
from uuid import UUID

from pydantic import BaseModel

from pymarten.documents.mapping import unwrap
from pymarten.errors import ConfigurationError
from pymarten.options import EnumStorage
from pymarten.serialization import JsonSerializer

_KINDS: tuple[tuple[str, tuple[type, ...]], ...] = (
    ("object", (BaseModel, dict)),
    ("array", (list, tuple, set, frozenset)),
    ("boolean", (bool,)),
    ("number", (int, float, Decimal)),
    ("string", (str, UUID, date, time, timedelta)),
)


def cases_of(union: Any) -> list[Any]:  # noqa: ANN401
    """The types in a union, without `None`."""
    found: list[Any] = []
    for option in get_args(union):
        case, _ = unwrap(option)
        found += cases_of(case) if get_origin(case) in (Union, UnionType) else [case]
    return [case for case in found if case is not type(None)]


def is_case(union: Any, case: Any, json: str, serializer: JsonSerializer) -> str:  # noqa: ANN401
    """The condition that this JSON holds one of the types of a union."""
    kind = _kind(case, serializer)
    tests = [f"jsonb_typeof({json}) = '{kind}'"]
    others = [other for other in cases_of(union) if other != case and _kind(other, serializer) == kind]
    for other in others:
        if not (_is_model(case) and _is_model(other)):
            raise ConfigurationError(f"{_label(case)} and {_label(other)} are both stored as a JSON {kind}")
        test = _difference(case, other, json, serializer)
        if test not in tests:
            tests.append(test)
    return " AND ".join(tests)


def _difference(case: type[BaseModel], other: type[BaseModel], json: str, serializer: JsonSerializer) -> str:
    own, others = _names(case, serializer), _names(other, serializer)
    for name, field in own.items():
        values = _literals(case, field)
        if values and name in others and (known := _literals(other, others[name])) and not values & known:
            listed = ", ".join(_quoted(value) for value in sorted(values))
            return f"{json} ->> {_quoted(name)} IN ({listed})"
    # A row may be from before a field was added to this type, so what it lacks says more than what it has.
    if missing := sorted(others.keys() - own.keys()):
        return f"NOT jsonb_exists({json}, {_quoted(missing[0])})"
    if extra := sorted(own.keys() - others.keys()):
        return f"jsonb_exists({json}, {_quoted(extra[0])})"
    raise ConfigurationError(
        f"{case.__name__} and {other.__name__} have the same fields, so the JSON does not tell which one it is; give"
        " both a field with a Literal type"
    )


def _names(model: type[BaseModel], serializer: JsonSerializer) -> dict[str, str]:
    return {serializer.name_of(model, field): field for field in model.model_fields}


def _literals(model: type[BaseModel], field: str) -> set[str]:
    """The texts that a field with a `Literal` type can have in the JSON."""
    annotation, _ = unwrap(model.model_fields[field].annotation)
    values = set(_flat(annotation)) if get_origin(annotation) is Literal else set()
    return set(map(str, values)) if all(type(value) in (str, int) for value in values) else set()


def _flat(literal: Any) -> Iterator[Any]:  # noqa: ANN401
    yield from get_args(literal)


def _is_model(case: Any) -> bool:  # noqa: ANN401
    return isinstance(case, type) and issubclass(case, BaseModel)


def _kind(case: Any, serializer: JsonSerializer) -> str:  # noqa: ANN401
    if get_origin(case) is Literal:
        [python_type, *more] = {type(value) for value in get_args(case)}
        if more:
            raise ConfigurationError(f"{_label(case)} has several kinds of values")
        case = python_type
    python_type = get_origin(case) or case
    if isinstance(python_type, type):
        if issubclass(python_type, Enum):
            return "string" if serializer.enums is EnumStorage.STRING else "number"
        for kind, types in _KINDS:
            if issubclass(python_type, types):
                return kind
    raise ConfigurationError(f"cannot tell how {_label(case)} is stored")


def _label(case: Any) -> str:  # noqa: ANN401
    return getattr(case, "__name__", str(case)) if get_origin(case) is None else str(case)


def _quoted(text: str) -> str:
    escaped = text.replace("'", "''")
    return f"'{escaped}'"
