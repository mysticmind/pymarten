"""Changes to parts of stored documents, made in the database by the functions of .NET Marten."""

import json
import operator
from collections.abc import Callable, Sequence
from enum import Enum
from typing import Any, Self, get_args, get_origin

import sqlalchemy as sa
from pydantic import TypeAdapter
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql import operators
from sqlalchemy.sql.elements import BooleanClauseList, False_, Grouping, Null, True_

from pymarten.documents.expressions import (
    DOCUMENT,
    Cases,
    Criterion,
    DictionaryKey,
    Entries,
    Field,
    Fields,
    Items,
    annotation_of,
    checked,
    item_of,
    whole,
)
from pymarten.documents.mapping import DocumentMapping, plain
from pymarten.errors import ConfigurationError
from pymarten.serialization import JsonSerializer

type Part = Any
"""A part of a document: something from `fields()`, or the name of a stored JSON property, with dots for nested ones."""

_COMPARISONS: dict[Any, str] = {
    operator.eq: "==",
    operator.ne: "!=",
    operator.lt: "<",
    operator.le: "<=",
    operator.gt: ">",
    operator.ge: ">=",
}
_LOSES_NULL = {"increment", "increment_float"}
"""For these, .NET loses the document if there is a null."""
_SEPARATOR = "\x1f"
"""Between the names of a path of which one has a dot, as in .NET."""


class Patch[T]:
    """Changes to parts of documents, which are made in this order when the session is saved::

    session.patch(Order, order_id).set(o.status, "sent").increment(o.count).append(o.tags, "express")

    If a list or a dictionary is missing, it is created. If the object around a field is missing, the field is not set.
    """

    def __init__(self, mapping: DocumentMapping[Any], serializer: JsonSerializer) -> None:
        self._mapping = mapping
        self._serializer = serializer
        self._steps: list[dict[str, Any]] = []

    def __bool__(self) -> bool:
        """Whether there is anything to change."""
        return bool(self._steps)

    def set(self, part: Part, value: object) -> Self:
        """Give a field another value. A name can also be that of a property that is not stored yet."""
        if isinstance(part, Field | Fields | Items | Entries | Cases) and value is not None:
            value = _valid(part.declared if isinstance(part, Field) else annotation_of(part), value)
        return self._add("set", part, value=value)

    def increment(self, part: Part, by: Any = 1) -> Self:  # noqa: ANN401
        """Add to a number. One that is missing or `None` counts as 0."""
        if not isinstance(part, str):
            if not isinstance(part, Field) or part.annotation is bool or issubclass(part.annotation, Enum | str):
                raise ConfigurationError("only a number can be incremented")
            by = _valid(part.annotation, plain(by))
        return self._add("increment" if isinstance(by, int) else "increment_float", part, increment=by)

    def append(self, part: Part, value: object, *, key: DictionaryKey | None = None) -> Self:
        """Add an item to the end of a list, or with a key, to a dictionary. That replaces the item with this key."""
        if key is not None:
            return self._add("append_key_value", part, key_value={key: self._item(part, value)})
        return self._add("append", part, value=self._item(part, value))

    def append_if_not_exists(
        self,
        part: Part,
        value: object,
        *,
        key: DictionaryKey | None = None,
        where: Callable[[Any], Criterion] | None = None,
    ) -> Self:
        """Like `append`, unless an item is there: the same one, or one with this key, or one that meets a condition."""
        if key is not None:
            if where is not None:
                raise ConfigurationError("give either a key or a condition")
            return self._add("append_key_value_if_not_exists", part, key_value={key: self._item(part, value)})
        return self._add("append_if_not_exists", part, value=self._item(part, value), **self._condition(part, where))

    def insert(self, part: Part, value: object, index: int | None = None) -> Self:
        """Put an item into a list, at a position that starts at 0. Without one, it becomes the last item."""
        return self._add("insert", part, value=self._item(part, value), **_position(index))

    def insert_if_not_exists(
        self,
        part: Part,
        value: object,
        index: int | None = None,
        *,
        where: Callable[[Any], Criterion] | None = None,
    ) -> Self:
        """Like `insert`, unless the same item is in the list, or one that meets a condition."""
        condition = self._condition(part, where)
        return self._add("insert_if_not_exists", part, value=self._item(part, value), **_position(index), **condition)

    def remove(self, part: Part, value: object, *, every: bool = False) -> Self:
        """Take the first item that equals this one out of a list, or every such item."""
        return self._add("remove", part, value=self._item(part, value), action=int(every))

    def remove_where(self, part: Part, condition: Callable[[Any], Criterion], *, every: bool = False) -> Self:
        """Take the first item that meets a condition out of a list, or every such item::

        patch.remove_where(o.lines, lambda line: line.quantity == 0, every=True)
        """
        return self._add("remove", part, **self._condition(part, condition), action=int(every))

    def remove_key(self, part: Part, key: DictionaryKey) -> Self:
        """Take an item out of a dictionary."""
        return self._add("remove_key", part, key=self._serializer.key_text(key))

    def rename(self, old_name: str, part: Part) -> Self:
        """Move what is stored under an old property name, next to a field, to that field."""
        *parents, name = self._path(part)
        self._steps.append({"type": "rename", **_address([*parents, old_name]), "to": name})
        return self

    def duplicate(self, part: Part, *targets: Part) -> Self:
        """Copy the value of a field to others."""
        if not targets:
            raise ConfigurationError("give at least one field to copy to")
        paths = [self._path(target) for target in targets]
        if dotted := next((names for names in paths if any("." in name for name in names)), None):
            raise ConfigurationError(f"{dotted} has a dot in a key, so Marten's functions cannot copy to it")
        return self._add("duplicate", part, targets=[".".join(names) for names in paths])

    def delete(self, part: Part) -> Self:
        """Remove a property from the stored JSON."""
        return self._add("delete", part)

    def expression(self, schema: str) -> sa.ColumnElement[Any]:
        """The changed JSON of a document."""
        function = getattr(sa.func, schema).mt_jsonb_patch
        # Not a column of the table, because that would add the table to each inner query.
        value: sa.ColumnElement[Any] = sa.literal_column(f"{DOCUMENT}.data", JSONB())
        steps: list[dict[str, Any]] = []

        def changed(before: sa.ColumnElement[Any]) -> sa.ColumnElement[Any]:
            text = sa.literal(self._serializer.dumps(steps), sa.Text())
            result: sa.ColumnElement[Any] = function(before, sa.cast(text, JSONB()), type_=JSONB())
            return result

        for number, step in enumerate(self._steps):
            if step["type"] in _LOSES_NULL:
                if steps:
                    value, steps = changed(value), []
                # What is missing counts as 0.
                names = step["path_segments"].split(_SEPARATOR) if "path_segments" in step else step["path"].split(".")
                path = sa.cast(sa.literal(names, sa.ARRAY(sa.Text())), sa.ARRAY(sa.Text()))
                before = sa.select(value.label("value")).subquery(f"null_{number}")
                is_null = before.c.value.op("#>")(path) == sa.literal_column("'null'::jsonb")
                without = before.c.value.op("#-")(path)
                value = sa.select(sa.case((is_null, without), else_=before.c.value)).scalar_subquery()
            steps.append(step)
        return changed(value) if steps else value

    def _add(self, kind: str, part: Part, **details: object) -> Self:
        self._steps.append({"type": kind, **_address(self._path(part)), **details})
        return self

    def _path(self, part: Part) -> list[str]:
        if isinstance(part, str):
            names = part.split(".")
        elif isinstance(part, Field | Fields | Items | Entries | Cases):
            field = part if isinstance(part, Field) else whole(part)
            if not isinstance(field, Field):
                raise ConfigurationError("patch a dictionary, or the value of one key, but not its keys or values")
            if not field.path:
                raise ConfigurationError("name a part of the document, not all of it")
            owner = field.path[0].model
            if owner is None or not self._mapping.has_fields_of(owner):
                known = self._mapping.model.__name__
                raise ConfigurationError(f"a patch for {known} cannot use a field of {owner and owner.__name__}")
            if any(step.union is not None for step in field.path):
                raise ConfigurationError("replace a value that has one of several types as a whole")
            names = [str(step.stored(self._serializer)) for step in field.path]
        else:
            raise ConfigurationError(f"{part!r} is not a part of a document; use fields() or the name of a property")
        if names == [self._serializer.name_of(self._mapping.model, self._mapping.id_field)]:
            raise ConfigurationError(f"the id of a {self._mapping.model.__name__} cannot be changed")
        binary = self._mapping.binary_field
        if binary and names[0] == self._serializer.name_of(self._mapping.model, binary):
            raise ConfigurationError(f"{binary} is not in the JSON, so a patch cannot change it")
        return names

    def _item(self, part: Part, value: object) -> object:
        if isinstance(part, Items | Entries) and value is not None:
            return _valid(get_args(part.annotation)[-1], value)
        if isinstance(part, Field | Fields):
            raise ConfigurationError("only lists and dictionaries have items")
        return value

    def _condition(self, part: Part, where: Callable[[Any], Criterion] | None) -> dict[str, str]:
        if where is None:
            return {}
        if not isinstance(part, Items):
            raise ConfigurationError("a condition needs a list from fields()")
        return {"expression": f"$ ? ({_json_path(checked([where(item_of(part))])[0], self._serializer)})"}


def _address(names: Sequence[str]) -> dict[str, str]:
    address = {"path": ".".join(names)}
    if any("." in name for name in names):
        # Otherwise, Marten's functions would take each part of a key such as "north.east" for a name of its own.
        address["path_segments"] = _SEPARATOR.join(names)
    return address


def _position(index: int | None) -> dict[str, int]:
    return {} if index is None else {"index": index}


def _valid(annotation: Any, value: object) -> object:  # noqa: ANN401
    """The value as the model would take it. This fails if the model could not read it later."""
    if get_origin(annotation) is None and isinstance(annotation, type) and type(value) is annotation:
        return value
    return TypeAdapter(annotation).validate_python(value)


def _json_path(condition: object, serializer: JsonSerializer) -> str:
    """The condition in the path language of PostgreSQL, in which ``@`` is an item of the list."""

    def write(part: object) -> str:
        match part:
            case Grouping():
                return write(part.element)
            case BooleanClauseList():
                joint = " && " if part.operator is operators.and_ else " || "
                return joint.join(f"({write(clause)})" for clause in part.clauses)
            case sa.UnaryExpression(operator=operators.inv):
                return f"!({write(part.element)})"
            case Field() if part.annotation is bool:
                return f"{operand(part)} == true"
            case sa.BinaryExpression(operator=operators.is_):
                return f"{operand(part.left)} == {operand(part.right)}"
            case sa.BinaryExpression(operator=operators.is_not):
                return f"!({operand(part.left)} == {operand(part.right)})"
            case sa.BinaryExpression() if part.operator in _COMPARISONS:
                return f"{operand(part.left)} {_COMPARISONS[part.operator]} {operand(part.right)}"
            case _:
                raise ConfigurationError("a condition on items can only compare fields, and combine comparisons")

    def operand(part: object) -> str:
        match part:
            case Field():
                keys = (step.stored(serializer) for step in part.path)
                return "@" + "".join(
                    f"[{key}]" if isinstance(key, int) else f".{json.dumps(key, ensure_ascii=False)}" for key in keys
                )
            case sa.BindParameter():
                return serializer.dumps(part.value)
            case Null():
                return "null"
            case True_():
                return "true"
            case False_():
                return "false"
            case _:
                raise ConfigurationError("a condition on items can only compare fields with values")

    return write(condition)
