"""Pages that start after the last result of the page before, which stay fast however many there are."""

import base64
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Self

import sqlalchemy as sa
from sqlalchemy.sql import operators

from pymarten.documents.expressions import Field, Predicate
from pymarten.errors import ConfigurationError, SerializationError
from pymarten.serialization import JsonSerializer

_VERSION = "v1:"


@dataclass(frozen=True, slots=True)
class CursorPage[T]:
    """Some results, and where to go on."""

    items: list[T]
    next_cursor: str | None
    """Give this to `page_after` for the next page. It is `None` if there are no more results."""


@dataclass(frozen=True, slots=True)
class _Key:
    value: sa.ColumnElement[Any]
    descending: bool

    @classmethod
    def of(cls, order: sa.ColumnElement[Any]) -> Self:
        descending = False
        while isinstance(order, sa.UnaryExpression) and order.modifier is not None:
            if order.modifier in (operators.nulls_first_op, operators.nulls_last_op):
                raise ConfigurationError("page_after() cannot be used with nulls_first() or nulls_last()")
            descending = order.modifier is operators.desc_op
            order = order.element
        return cls(order, descending)

    def at(self, value: object) -> Predicate:
        return self.value.is_(None) if value is None else self.value == value

    def after(self, value: object) -> Predicate:
        """What comes after this value. PostgreSQL puts nulls last, or first in a descending order."""
        if value is None:
            return self.value.is_not(None) if self.descending else sa.false()
        return self.value < value if self.descending else sa.or_(self.value > value, self.value.is_(None))


class SeekOrder:
    """The order of a query, which can be continued after any of its results."""

    def __init__(self, order: Sequence[sa.ColumnElement[Any]], id_field: str) -> None:
        self._keys = [_Key.of(each) for each in order]
        last = self._keys[-1].value if self._keys else None
        if not isinstance(last, Field) or [step.key for step in last.path] != [id_field]:
            raise ConfigurationError(
                f"page_after() needs an order that ends with {id_field}, so that no two documents have the same place"
            )

    @property
    def columns(self) -> list[sa.ColumnElement[Any]]:
        return [key.value for key in self._keys]

    def parts_after(self, values: Sequence[object]) -> list[Predicate]:
        """Conditions for what comes next, one after the other. PostgreSQL finds the start of each with an index."""
        rest: list[sa.ColumnElement[bool]] = []
        for i, key in enumerate(self._keys):
            before = [other.at(value) for other, value in zip(self._keys[:i], values, strict=False)]
            rest.append(sa.and_(*before, key.after(values[i])))
        first, value = self._keys[0], values[0]
        if len(self._keys) == 1:
            return [first.value < value if first.descending else first.value > value]
        if value is None:
            nulls = sa.and_(first.value.is_(None), sa.or_(*rest[1:]))
            return [nulls, first.value.is_not(None)] if first.descending else [nulls]
        near = sa.and_(first.value <= value if first.descending else first.value >= value, sa.or_(*rest))
        return [near] if first.descending else [near, first.value.is_(None)]

    def write(self, values: Sequence[object], serializer: JsonSerializer) -> str:
        """The cursor for the place of a result, as .NET writes it too."""
        return _VERSION + base64.b64encode(serializer.dumps(list(values)).encode()).decode()

    def read(self, cursor: str, serializer: JsonSerializer) -> list[object]:
        """Cursors come from clients, so this trusts nothing."""
        wrong = ValueError("this cursor is not from a query with this order")
        if not cursor.startswith(_VERSION):
            raise wrong
        try:
            values = json.loads(base64.b64decode(cursor.removeprefix(_VERSION), validate=True))
        except ValueError as error:
            raise wrong from error
        if not isinstance(values, list) or len(values) != len(self._keys) or values[-1] is None:
            raise wrong
        try:
            return [
                None if value is None else serializer.load_value(_type_of(key.value), json.dumps(value))
                for key, value in zip(self._keys, values, strict=True)
            ]
        except SerializationError as error:
            raise wrong from error


def _type_of(value: sa.ColumnElement[Any]) -> Any:  # noqa: ANN401
    if isinstance(value, Field):
        return value.declared
    try:
        return value.type.python_type
    except NotImplementedError as error:
        raise ConfigurationError(f"page_after() cannot tell the type of {value}; use sqlalchemy.cast()") from error
