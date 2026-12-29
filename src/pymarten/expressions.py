"""What queries are made of: the fields of models, and functions for them.

Type checkers and editors take ``c = fields(Customer)`` for a `Customer`, so that they know its fields. They also take
``c.name`` for its `str`. For what a field can do and a `str` cannot, there are `desc`, `asc` and `not_`, as in
SQLAlchemy, and `col` for the rest, as in SQLModel::

    c = fields(Customer)
    session.query(Customer).where(c.age >= 18, col(c.city).in_(["Paris", "Berlin"])).order_by(desc(c.name))
"""

import re
from collections.abc import Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from datetime import date, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Any, cast, overload
from uuid import UUID

import sqlalchemy as sa
from pydantic import BaseModel

from pymarten.documents.expressions import DOCUMENT, EACH, Criterion, Entries, Fields, Items, checked
from pymarten.errors import ConfigurationError
from pymarten.events.expressions import RECORDS
from pymarten.events.model import Event, StreamState

if TYPE_CHECKING:
    from pymarten.documents.expressions import DatePart, NgramMatch

    class Value[T](sa.SQLColumnExpression[T]):
        """What type checkers take a `Field` for. SQLAlchemy's `ColumnElement` has any attribute for them."""

        def ngram_search(self, text: str) -> NgramMatch: ...

    class MomentValue[T](Value[T]):
        """What type checkers take a `Moment` for."""

        year: DatePart
        month: DatePart
        day: DatePart
        hour: DatePart
        minute: DatePart
        second: DatePart


type _Simple = str | bytes | int | float | Decimal | UUID | Enum | timedelta


def fields[M: BaseModel | Event[Any] | StreamState](model: type[M], *, alias: str | None = None) -> M:
    """The fields of a document or event type, or of `Event` or `StreamState`, for use in queries.

    With an `alias`, they are those of a document type that is joined under this name.

    The result is not really such an object, but has the same fields. So editors can suggest them.
    """
    if model in RECORDS:
        if alias is not None:
            raise ConfigurationError("events and streams cannot be joined, so they need no alias")
        return cast("M", RECORDS[model])
    if alias is not None:
        _check_alias(alias)
    document = cast("type[BaseModel]", model)
    return cast("M", Fields(alias or DOCUMENT, document, (), document))


# `None` fits all of these, and a `str` is a sequence too. The first one that fits counts.
@overload
def col[M: BaseModel](field: M | None) -> Any: ...  # noqa: ANN401
@overload
def col[T: date | time](field: T | None) -> MomentValue[T]: ...  # type: ignore[overload-overlap]
@overload
def col[T: _Simple](field: T | None) -> Value[T]: ...  # type: ignore[overload-overlap]
@overload
def col[K, V](field: Mapping[K, V] | None) -> Entries[K, V]: ...  # type: ignore[overload-overlap]
@overload
def col[T](field: Sequence[T] | AbstractSet[T] | None) -> Items[T]: ...
@overload
def col(field: object) -> Any: ...  # noqa: ANN401
def col(field: object) -> Any:
    """The same field, for editors and type checkers that should know what a query can do with it::

    col(c.city).in_(["Paris", "Berlin"])
    col(c.address).city == "Paris"  # when `address` can be `None`
    col(c.payment).is_type(Card)
    """
    return field


def asc(field: object) -> sa.ColumnElement[Any]:
    """Sort by this from the lowest to the highest. That is the default."""
    return cast("sa.ColumnElement[Any]", col(field).asc())


def desc(field: object) -> sa.ColumnElement[Any]:
    """Sort by this from the highest to the lowest::

    session.query(Customer).order_by(desc(c.joined))
    """
    return cast("sa.ColumnElement[Any]", col(field).desc())


def not_(condition: Criterion) -> sa.ColumnElement[bool]:
    """The opposite of a condition, like ``~``, which type checkers do not like for a field that is a `bool`."""
    return cast("sa.ColumnElement[bool]", ~checked([condition])[0])


def each[T](items: Iterable[T] | None, *, alias: str | None = None) -> T:
    """Stands for each item of a list in a document, once a query joins it::

        line = each(o.lines)
        session.query(Order).join(line).select(o.id, line.product, line.quantity)

    To join a list twice, give one of them an alias.
    """
    if not isinstance(items, Items):
        raise ConfigurationError("each() needs a list in a document, such as fields(Order).lines")
    if alias is not None:
        _check_alias(alias)
    return cast("T", items.each(alias))


def _check_alias(alias: str) -> None:
    ours = re.fullmatch(rf"d\d*|i|i_.*|{EACH}.*", alias)
    if ours or not re.fullmatch(r"[a-z][a-z0-9_]*", alias):
        raise ConfigurationError(f"{alias!r} cannot be an alias; use a longer name in lower-case letters")
