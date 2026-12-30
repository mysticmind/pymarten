"""Rebuilds a flat table within the database, without reading the events into Python.

The result has to be what applying every event gives. So the database first checks that each value in the JSON has
exactly the form that its field is written in. If one has not, or a projection does something that only Python can, the
events are applied one by one as usual.
"""

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from types import NoneType, UnionType
from typing import Annotated, Any, LiteralString, NewType, TypeAliasType, Union, get_args, get_origin
from uuid import UUID

import psycopg
import sqlalchemy as sa
from psycopg import AsyncConnection, sql
from pydantic import BaseModel, RootModel
from pydantic.fields import FieldInfo

from pymarten.errors import SerializationError
from pymarten.events.context import EventStoreContext
from pymarten.events.flat_tables import (
    Change,
    Fixed,
    FlatTableProjection,
    RowChanges,
    RowDeletion,
    adds_exactly,
    adds_rows,
    as_identifier,
    as_sent,
    in_type_of,
)
from pymarten.events.model import SyntheticEvent
from pymarten.events.tags import EventTag
from pymarten.serialization import JsonSerializer

logger = logging.getLogger(__name__)

_HARMLESS = {
    "alias_generator",
    "arbitrary_types_allowed",
    "extra",
    "frozen",
    "ignored_types",
    "json_schema_extra",
    "populate_by_name",
    "protected_namespaces",
    "serialize_by_alias",
    "title",
    "use_attribute_docstrings",
    "validate_by_alias",
    "validate_by_name",
}
"""Settings of a model that do not change a value as it is read."""

_NUMBER, _STRING = "number", "string"
_WHOLE: LiteralString = r"^-?\d{1,18}$"
_GUID: LiteralString = "^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$"
_DAY: LiteralString = r"^(?!0000)\d{4}-\d\d-\d\d$"
_MOMENT: LiteralString = (
    r"^(?!0000)\d{4}-\d\d-\d\dT([01]\d|2[0-3]):[0-5]\d:[0-5]\d(\.\d+)?"
    r"(Z|[+-](0\d|1[0-3]):[0-5]\d)$"
)

_FORMS: dict[type, tuple[str, LiteralString | None, LiteralString]] = {
    str: (_STRING, None, "{text}"),
    int: (_NUMBER, _WHOLE, "({text})::bigint"),
    bool: ("boolean", None, "({text})::boolean"),
    float: (_NUMBER, None, "({text})::double precision"),
    Decimal: (_NUMBER, None, "({text})::numeric"),
    UUID: (_STRING, _GUID, "({text})::uuid"),
    date: (_STRING, _DAY, "({text})::date"),
    # Pydantic drops what is beyond microseconds, and PostgreSQL would round it.
    datetime: (_STRING, _MOMENT, r"regexp_replace({text}, '(\.\d{{6}})\d+', '\1')::timestamptz"),
}
"""For each type, that of the JSON, what its text must look like, and how to read it."""

_REBUILD = """
with source as (
    select {key} as k, e.seq_id as seq, e.type as kind{values} from {events} e where {chosen}
), kept as (
    select * from (
        select *, max(seq) filter (where kind = any(%(deletes)s)) over (partition by k) as gone from source
    ) s where gone is null or seq > gone
), present as (
    select * from (
        select *, min(seq) filter (where kind = any(%(creates)s)) over (partition by k) as made from kept
    ) s where seq >= made
), known as (
    select *{lasts} from present
)
insert into {table} ({columns}) select k, {results} from known group by k
"""
_CHOSEN = """e.seq_id > %(after)s and e.seq_id <= %(up_to)s and e.type = any(%(types)s)
    and (%(archived)s or not e.is_archived) and not e.is_skipped{filter}"""


class _OnlyInPythonError(Exception):
    """The database cannot do this. Tells why."""


@dataclass(slots=True)
class _Column:
    """What the types of events do to a column, by their names."""

    sets: dict[str, sql.Composable]
    adds: dict[str, sql.Composable]
    starts: dict[str, sql.Composable]
    """What is added by the event that adds the row, if that is something else."""


async def rebuild_within_database(
    context: EventStoreContext,
    connection: AsyncConnection[Any],
    projection: FlatTableProjection,
    *,
    after: int,
    up_to: int,
) -> bool:
    """Fill the empty table from the events. Returns whether that was possible. If not, the table is still empty."""
    try:
        statements = _Statements(context, projection)
        async with connection.transaction():
            await statements.run(connection, after, up_to)
    except _OnlyInPythonError as reason:
        logger.info("%s is rebuilt from events that are read into Python, because %s", projection.name, reason)
    except (psycopg.DataError, psycopg.IntegrityError, psycopg.errors.QueryCanceled) as error:
        # If this is about an event, applying them one by one tells which one.
        logger.warning("%s could not be rebuilt within the database: %s", projection.name, error)
    else:
        return True
    return False


class _Statements:
    def __init__(self, context: EventStoreContext, projection: FlatTableProjection) -> None:
        self._context = context
        self._projection = projection
        self._checks: list[sql.Composable] = []
        self._check_projection()
        table = projection.table
        [key] = table.primary_key
        self._columns = {column.name: _Column({}, {}, {}) for column in table.columns if column is not key}
        self._keys: dict[str, sql.Composable] = {}
        self._creates: list[str] = []
        self._deletes: list[str] = []
        for handler in projection.handlers:
            name = self._name_of(handler.event_type)
            self._keys[name] = in_type_of(key, self._key_of(name, handler))
            if isinstance(handler, RowDeletion):
                self._deletes.append(name)
                continue
            if adds_rows(handler, table):
                self._creates.append(name)
            self._read(name, handler, table)

    def _check_projection(self) -> None:
        projection, table = self._projection, self._projection.table
        if projection.event_by_event:
            raise _OnlyInPythonError("event_by_event is set")
        if type(projection).apply is not FlatTableProjection.apply:
            raise _OnlyInPythonError("it has a method apply of its own")
        if any(not isinstance(each, sa.PrimaryKeyConstraint) for each in table.constraints) or any(
            index.unique for index in table.indexes
        ):
            raise _OnlyInPythonError(f"table {table.name} has constraints, which every event has to keep")

    def _name_of(self, event_type: type[BaseModel]) -> str:
        registry, title = self._context.registry, event_type.__name__
        if issubclass(event_type, SyntheticEvent):
            raise _OnlyInPythonError(f"{title} is not stored")
        name = registry.alias_for(event_type)
        if registry.sharing(event_type):
            raise _OnlyInPythonError(f"other events have the same name as {title}")
        if any(registry.upcaster_for(each) for each in (name, *registry.aliases_of((event_type,)))):
            raise _OnlyInPythonError(f"{title} is read from events of another form")
        if registry.binary_serializer_for(event_type) is not None:
            raise _OnlyInPythonError(f"{title} is not stored as JSON")
        return name

    def _key_of(self, name: str, handler: RowChanges[Any] | RowDeletion[Any]) -> sql.Composable:
        if handler.key_source is None:
            return sql.SQL("e.stream_id")
        if not isinstance(handler.key_source, str):
            raise _OnlyInPythonError(f"a function finds the key for {handler.event_type.__name__}")
        return self._field(name, handler.event_type, handler.key_source, required=True)

    def _read(self, name: str, handler: RowChanges[Any], table: sa.Table) -> None:
        for title, assignment in handler.assignments.items():
            column, plan = table.columns[title], self._columns[title]
            value: sql.Composable
            if isinstance(assignment.source, str):
                value = self._field(name, handler.event_type, assignment.source)
            elif isinstance(assignment.source, Fixed):
                value = _literal(as_sent(assignment.source.value, self._context.serializer))
            elif assignment.read is None:
                value = sql.SQL("1")
            else:
                raise _OnlyInPythonError(f"a function finds the value of {title}")
            value = in_type_of(column, value)
            if assignment.change is Change.SET:
                plan.sets[name] = value
                continue
            if not adds_exactly(column):
                raise _OnlyInPythonError(f"{title} is rounded whenever something is added to it")
            plan.adds[name] = value if assignment.change is Change.INCREMENT else sql.SQL("-{}").format(value)
            if assignment.change is Change.DECREMENT and assignment.read is None:
                plan.starts[name] = sql.SQL("0")

    # Values in the JSON

    def _field(self, name: str, event_type: type[BaseModel], field: str, *, required: bool = False) -> sql.Composable:
        """Reads a field, and lets the database check that it is read as Pydantic does."""
        _check_model(event_type)
        title, serializer = f"{event_type.__name__}.{field}", self._context.serializer
        info = event_type.model_fields[field]
        base, optional = _type_of(title, info)
        stored = serializer.name_of(event_type, field)
        item, text = _item("->", stored), _item("->>", stored)
        good, value = _form_of(title, base, item, text, serializer)
        if optional and not required:
            good = sql.SQL("({} or jsonb_typeof({}) = 'null')").format(good, item)
        if not info.is_required() and not required:
            if info.default_factory is not None:
                raise _OnlyInPythonError(f"a function finds the default of {title}")
            there = _there(stored)
            good = sql.SQL("({} or not {})").format(good, there)
            value = sql.SQL("case when {} then {} else {} end").format(
                there, value, _literal(as_sent(info.default, serializer))
            )
        if stored != field:
            # This is accepted when an event is read, although nobody writes it.
            good = sql.SQL("({} and not {})").format(good, _there(field))
        self._checks.append(sql.SQL("(e.type <> {} or coalesce({}, false))").format(_literal(name), good))
        return value

    # Statements

    async def run(self, connection: AsyncConnection[Any], after: int, up_to: int) -> None:
        context, projection = self._context, self._projection
        only, stream_type = context.only_streams_of(projection.stream_type)
        chosen = sql.SQL(_CHOSEN).format(filter=only)
        events = context.table("mt_events")
        values = {
            "after": after,
            "up_to": up_to,
            "types": list(self._keys),
            "archived": projection.include_archived_events,
            "creates": self._creates,
            "deletes": self._deletes,
            **stream_type,
        }
        good = sql.SQL(" and ").join([sql.SQL("e.bdata is null"), *self._checks])
        check = sql.SQL("select e.seq_id from {} e where {} and not ({}) limit 1").format(events, chosen, good)
        if (row := await (await connection.execute(check, values)).fetchone()) is not None:
            raise _OnlyInPythonError(f"event {row[0]} has a value in another form than its field is written in")
        if self._creates:
            await connection.execute(self._rebuild(events, chosen), values)

    def _rebuild(self, events: sql.Composable, chosen: sql.Composable) -> sql.Composed:
        table = self._projection.table
        [key] = table.primary_key
        values, lasts, results = [], [], []
        for index, (title, plan) in enumerate(self._columns.items()):
            column = table.columns[title]
            setting, adding = (_literal(list(each)) for each in (plan.sets, plan.adds))
            names = {each: sql.Identifier(f"{each}{index}") for each in ("s", "a", "b", "l")}
            base: sql.Composable = in_type_of(column, sql.SQL("0"))
            if plan.sets:
                values.append(sql.SQL(", {} as {}").format(_by_type(plan.sets), names["s"]))
                lasts.append(
                    sql.SQL(", max(seq) filter (where kind = any({})) over (partition by k) as {}").format(
                        setting, names["l"]
                    )
                )
                found = sql.SQL("(array_agg({s}) filter (where seq = {l}))[1]").format(**names)
                base = (
                    sql.SQL("case when max({}) is null then {} else {} end").format(names["l"], base, found)
                    if plan.adds
                    else found
                )
            if not plan.adds:
                results.append(base)
                continue
            values.append(sql.SQL(", {} as {}").format(_by_type(plan.adds), names["a"]))
            amount: sql.Composable = names["a"]
            if plan.starts:
                amount = sql.SQL("case when seq = made and kind = any({}) then 0 else {} end").format(
                    _literal(list(plan.starts)), amount
                )
            counts = sql.SQL("kind = any({})").format(adding)
            if plan.sets:
                counts = sql.SQL("{} and seq > coalesce({}, 0)").format(counts, names["l"])
            results.append(
                sql.SQL(
                    "case when bool_or({amount} is null) filter (where {counts}) then null"
                    " else {base} + coalesce(sum({amount}) filter (where {counts}), 0) end"
                ).format(amount=amount, counts=counts, base=base)
            )
        return sql.SQL(_REBUILD).format(
            key=_by_type(self._keys),
            values=sql.SQL("").join(values),
            events=events,
            chosen=chosen,
            lasts=sql.SQL("").join(lasts),
            table=as_identifier(table.schema or self._context.options.schema, table.name),
            columns=sql.SQL(", ").join(as_identifier(name) for name in (key.name, *self._columns)),
            results=sql.SQL(", ").join(results),
        )


def _by_type(values: dict[str, sql.Composable]) -> sql.Composable:
    """What each type of events has, or null."""
    cases = [sql.SQL(" when {} then {}").format(_literal(name), value) for name, value in values.items()]
    return sql.SQL("case e.type{} end").format(sql.SQL("").join(cases))


def _item(operator: LiteralString, name: str) -> sql.Composed:
    return sql.SQL("(e.data " + operator + " {})").format(_literal(name))


def _there(name: str) -> sql.Composed:
    return sql.SQL("e.data ? {}").format(_literal(name))


def _literal(value: object) -> sql.Composable:
    """A value in a statement with parameters, where percent signs have to be doubled."""
    text = sql.Literal(value).as_string(None).replace("%", "%%")
    if isinstance(value, float):
        text = f"'{value!r}'::double precision"  # Otherwise, PostgreSQL takes it for an exact number.
    return sql.SQL(text)


# What Pydantic does with the values


def _check_model(model: type[BaseModel]) -> None:
    """Refuse a model that can change its values, or that reads them in a way of its own."""
    decorators, usual = model.__pydantic_decorators__, RootModel if issubclass(model, RootModel) else BaseModel
    if (
        decorators.validators
        or decorators.field_validators
        or decorators.root_validators
        or decorators.model_validators
        or any(getattr(model, name) is not getattr(usual, name) for name in ("__init__", "__new__", "model_post_init"))
        or any(
            getattr(model, name).__func__ is not getattr(usual, name).__func__
            for name in ("model_validate", "__get_pydantic_core_schema__")
        )
    ):
        raise _OnlyInPythonError(f"{model.__name__} has validators")
    if settings := model.model_config.keys() - _HARMLESS:
        raise _OnlyInPythonError(f"{model.__name__} has the settings {', '.join(sorted(settings))}")


def _type_of(title: str, info: FieldInfo) -> tuple[type, bool]:
    """The type of a field without what it is annotated with, and whether it can be `None`."""
    optional, annotation = False, info.annotation
    _check_annotations(title, info.metadata)
    while True:
        origin = get_origin(annotation)
        if isinstance(annotation, TypeAliasType):
            annotation = annotation.__value__
        elif isinstance(annotation, NewType):
            annotation = annotation.__supertype__
        elif origin is Annotated:
            _check_annotations(title, get_args(annotation)[1:])
            annotation = get_args(annotation)[0]
        elif origin in (Union, UnionType):
            others = [each for each in get_args(annotation) if each is not NoneType]
            if len(others) != 1:
                raise _OnlyInPythonError(f"{title} can have several types")
            optional, annotation = True, others[0]
        elif isinstance(annotation, type) and issubclass(annotation, RootModel):
            _check_model(annotation)
            root = annotation.model_fields["root"]
            _check_annotations(title, root.metadata)
            annotation = root.annotation
        elif isinstance(annotation, type):
            return annotation, optional
        else:
            raise _OnlyInPythonError(f"{title} is no simple value")


def _check_annotations(title: str, annotations: Iterable[object]) -> None:
    for each in annotations:
        # Limits only refuse values, and those are not stored.
        if type(each).__module__ != "annotated_types" and not isinstance(each, EventTag):
            raise _OnlyInPythonError(f"{title} is annotated with {type(each).__name__}")


def _form_of(
    title: str, base: type, item: sql.Composable, text: sql.Composable, serializer: JsonSerializer
) -> tuple[sql.Composable, sql.Composable]:
    """Whether a value in the JSON has the usual form, and how to read it then."""
    if issubclass(base, Enum):
        try:
            forms = {serializer.enum_value(member): serializer.enum_in_column(member) for member in reversed(base)}
        except SerializationError as error:
            raise _OnlyInPythonError(str(error)) from error
        kind = _STRING if all(isinstance(each, str) for each in forms) else _NUMBER
        good = sql.SQL("jsonb_typeof({}) = {} and {} = any({})").format(
            item, _literal(kind), text, _literal([str(each) for each in forms])
        )
        cases = [sql.SQL(" when {} then {}").format(_literal(str(k)), _literal(v)) for k, v in forms.items()]
        return good, sql.SQL("case {}{} end").format(text, sql.SQL("").join(cases))
    if base not in _FORMS:
        raise _OnlyInPythonError(f"{title} is a {base.__name__}")
    kind, pattern, reading = _FORMS[base]
    good = sql.SQL("jsonb_typeof({}) = {}").format(item, _literal(kind))
    if pattern is not None:
        good = sql.SQL("{} and {} ~ {}").format(good, text, _literal(pattern))
    return good, sql.SQL(reading).format(text=text)
