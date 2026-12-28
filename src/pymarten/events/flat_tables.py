"""Projections that write to an ordinary table, for reports in SQL."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum, auto
from itertools import groupby
from typing import TYPE_CHECKING, Any, LiteralString, Self, override

import sqlalchemy as sa
from psycopg import AsyncConnection, sql
from pydantic import BaseModel
from sqlalchemy.dialects import postgresql

from pymarten.documents.mapping import plain
from pymarten.errors import ConfigurationError
from pymarten.events.base import Projection
from pymarten.events.model import Event, SyntheticEvent
from pymarten.events.signatures import event_option
from pymarten.options import StoreOptions
from pymarten.partitioning import Hypertable
from pymarten.serialization import JsonSerializer

if TYPE_CHECKING:
    from pymarten.session import ProjectionSession

type Source[E] = str | Callable[[E], object]
"""Where a value comes from: the name of a field, or a function of the event."""


class _Change(Enum):
    SET = auto()
    INCREMENT = auto()
    DECREMENT = auto()


@dataclass(frozen=True, slots=True)
class _Assignment:
    change: _Change
    read: Callable[[Event[Any]], object] | None
    """Finds the value. Without this, the column changes by one."""


class Handler[E]:
    """What events of one type do."""

    def __init__(self, event_type: type[E], key: Source[E] | None) -> None:
        self.event_type, self._wants_metadata = event_option(event_type)
        name = getattr(self.event_type, "__name__", str(self.event_type))
        # As in .NET, there are no rules for base classes.
        if not (isinstance(self.event_type, type) and issubclass(self.event_type, BaseModel)) or (
            self.event_type is BaseModel
        ):
            raise ConfigurationError(f"{name} is not an event type")
        if key is None and issubclass(self.event_type, SyntheticEvent):
            raise ConfigurationError(f"{name} belongs to no stream, so it needs a key")
        self.key: Callable[[Event[Any]], object] = (lambda event: event.stream_id) if key is None else self.reader(key)

    def reader(self, source: Source[E]) -> Callable[[Event[Any]], object]:
        if isinstance(source, str):
            if source not in self.event_type.model_fields:
                raise ConfigurationError(f"{self.event_type.__name__} has no field {source}")
            return lambda event: getattr(event.data, source)
        if self._wants_metadata:
            return source  # type: ignore[return-value]
        return lambda event: source(event.data)


class RowDeletion[E](Handler[E]):
    """Deletes the row."""


class RowChanges[E](Handler[E]):
    """Decides what events of one type do to their row. The methods can be chained."""

    def __init__(self, table: sa.Table, event_type: type[E], key: Source[E] | None) -> None:
        super().__init__(event_type, key)
        self._table = table
        self.json_columns = {column.name for column in table.columns if isinstance(column.type, sa.JSON)}
        self.assignments: dict[str, _Assignment] = {}

    def map(self, column: str, source: Source[E] | None = None) -> Self:
        """Set a column from the event: from the field of the same name, unless there is a source."""
        self._check(column)
        return self._assign(column, _Change.SET, self.reader(column if source is None else source))

    def set(self, column: str, value: object) -> Self:
        """Set a column to a fixed value."""
        return self._assign(column, _Change.SET, lambda _: value)

    def increment(self, column: str, by: Source[E] | None = None) -> Self:
        """Add one to a column, or a value from the event."""
        return self._assign(column, _Change.INCREMENT, None if by is None else self.reader(by))

    def decrement(self, column: str, by: Source[E] | None = None) -> Self:
        """Subtract one from a column, or a value from the event.

        As in .NET, an event that adds the row starts the column at zero if it subtracts one, but at the negative value
        if it subtracts a value.
        """
        return self._assign(column, _Change.DECREMENT, None if by is None else self.reader(by))

    def _assign(self, column: str, change: _Change, read: Callable[[Event[Any]], object] | None) -> Self:
        self._check(column)
        self.assignments[column] = _Assignment(change, read)
        return self

    def _check(self, column: str) -> None:
        known = {each.name: each for each in self._table.columns}
        if column not in known:
            raise ConfigurationError(f"table {self._table.name} has no column {column}")
        if known[column].primary_key:
            raise ConfigurationError(f"{column} is the key of table {self._table.name}; use the key parameter")
        if column in self.assignments:
            raise ConfigurationError(f"{self.event_type.__name__} already changes column {column}")


class TableProjection(Projection):
    """Writes to a table that is not one of documents."""

    table: sa.Table
    hypertable: Hypertable | None = None
    """Lets TimescaleDB split the table by time. The time has to be the only key."""

    def prepare(self, options: StoreOptions) -> None:
        """Make the table fit the store, and find mistakes that show when everything is declared."""
        raise NotImplementedError

    @property
    def event_types(self) -> list[type]:
        raise NotImplementedError

    def teardown_documents(self) -> list[type[BaseModel]]:
        return []

    def location(self, schema: str) -> sql.Identifier:
        """The table, given the schema of the store."""
        return sql.Identifier(self.table.schema or schema, self.table.name)

    async def apply(
        self,
        session: ProjectionSession,
        connection: AsyncConnection[Any],
        events: Sequence[Event[Any]],
        serializer: JsonSerializer,
        schema: str,
    ) -> None:
        """Apply events in order, in the transaction of the caller."""
        raise NotImplementedError


class FlatTableProjection(TableProjection):
    """Keeps one row for each stream, or for each value of a key, in a table with columns of your choice::

        class ImportHistory(FlatTableProjection):
            table = Table(
                "import_history",
                MetaData(),
                Column("id", Uuid, primary_key=True),
                Column("customer", String),
                Column("records", Integer),
                Column("status", String),
            )

            def __init__(self) -> None:
                super().__init__()
                self.project(ImportStarted).map("customer").set("records", 0).set("status", "started")
                self.project(ImportProgress).increment("records", by="count").set("status", "working")
                self.delete(ImportFailed)

    Only an event that changes all columns can add a row. Others do nothing if there is none. This is as in .NET, and
    keeps rows from being incomplete.

    The table is in the schema of the store, unless it names one.
    """

    def __init__(self) -> None:
        if not isinstance(getattr(self, "table", None), sa.Table):
            raise ConfigurationError(f"{type(self).__name__} needs a class attribute `table`, a SQLAlchemy Table")
        if len(self.table.primary_key) != 1:
            raise ConfigurationError(f"table {self.table.name} must have one column as its primary key")
        [key] = self.table.primary_key
        if self.hypertable and self.hypertable.field != key.name:
            raise ConfigurationError(
                f"table {self.table.name} can only be split by {self.hypertable.field} if that is its key,"
                f" not {key.name}"
            )
        self._handlers: dict[type, RowChanges[Any] | RowDeletion[Any]] = {}

    def project[E](self, event_type: type[E], *, key: Source[E] | None = None) -> RowChanges[E]:
        """Say what events of this type do, by calling methods on the result.

        Functions receive the data of the event, or the event with its metadata if the type is ``Event[ImportStarted]``.
        The key decides which row the event belongs to, if that is not the id of its stream.
        """
        return self._handle(RowChanges(self.table, event_type, key))

    def delete[E](self, event_type: type[E], *, key: Source[E] | None = None) -> None:
        """Let events of this type delete their row."""
        self._handle(RowDeletion(event_type, key))

    def _handle[H: RowChanges[Any] | RowDeletion[Any]](self, handler: H) -> H:
        if handler.event_type in self._handlers:
            raise ConfigurationError(f"{type(self).__name__} handles {handler.event_type.__name__} twice")
        self._handlers[handler.event_type] = handler
        return handler

    @override
    def prepare(self, options: StoreOptions) -> None:
        changes = [handler for handler in self._handlers.values() if isinstance(handler, RowChanges)]
        if not self._handlers or not all(handler.assignments for handler in changes):
            raise ConfigurationError(f"{type(self).__name__} has nothing to do, or nothing for one of its event types")

    @property
    @override
    def event_types(self) -> list[type]:
        return list(self._handlers)

    @override
    async def apply(
        self,
        session: ProjectionSession,
        connection: AsyncConnection[Any],
        events: Sequence[Event[Any]],
        serializer: JsonSerializer,
        schema: str,
    ) -> None:
        async with connection.cursor() as cursor:
            for event_type, group in groupby(events, key=lambda event: type(event.data)):
                handler = self._handlers.get(event_type)
                if handler is None:
                    continue
                values = [_parameters(handler, event, serializer) for event in group]
                await cursor.executemany(self._statement(handler, schema), values)

    def _statement(self, handler: RowChanges[Any] | RowDeletion[Any], schema: str) -> sql.Composed:
        columns = {column.name: column for column in self.table.columns}
        [key] = self.table.primary_key
        table, id_ = _identifier(self.table.schema or schema, self.table.name), _identifier(key.name)
        key_value = _value("key", key)
        if isinstance(handler, RowDeletion):
            return sql.SQL("delete from {} where {} = {}").format(table, id_, key_value)

        starts, updates = [], []
        for index, (name, assignment) in enumerate(handler.assignments.items()):
            column = _identifier(name)
            value = _value(f"v{index}", columns[name]) if assignment.read else sql.SQL("1").format()
            start, update = _SQL[assignment.change]
            if assignment.change is _Change.DECREMENT and not assignment.read:
                start = "0"
            starts.append(sql.SQL(start).format(value=value))
            updates.append(sql.SQL(update).format(column=column, value=value))
        changes = sql.SQL(", ").join(updates)
        if len(handler.assignments) < len(columns) - 1:
            query = sql.SQL("update {} as existing set {} where existing.{} = {}")
            return query.format(table, changes, id_, key_value)
        names = sql.SQL(", ").join([id_, *map(_identifier, handler.assignments)])
        query = sql.SQL("insert into {} as existing ({}) values ({}) on conflict ({}) do update set {}")
        return query.format(table, names, sql.SQL(", ").join([key_value, *starts]), id_, changes)


_SQL: dict[_Change, tuple[LiteralString, LiteralString]] = {
    _Change.SET: ("{value}", "{column} = {value}"),
    _Change.INCREMENT: ("{value}", "{column} = existing.{column} + {value}"),
    _Change.DECREMENT: ("- {value}", "{column} = existing.{column} - {value}"),
}
"""The first value of a column, and how it changes."""


def _identifier(*names: str) -> sql.Identifier:
    """A name in a statement with parameters, where psycopg expects percent signs to be doubled."""
    return sql.Identifier(*(name.replace("%", "%%") for name in names))


def _value(parameter: str, column: sa.Column[Any]) -> sql.Composed:
    # .NET passes values through functions, whose parameters have the types of the columns.
    dialect = postgresql.dialect()  # type: ignore[no-untyped-call]
    kind = column.type.compile(dialect=dialect)
    return sql.SQL("cast({} as {})").format(sql.Placeholder(parameter), sql.SQL(kind))


def _parameters(
    handler: RowChanges[Any] | RowDeletion[Any], event: Event[Any], serializer: JsonSerializer
) -> dict[str, object]:
    values = {"key": _sent(handler.key(event), serializer)}
    if isinstance(handler, RowChanges):
        for index, (name, assignment) in enumerate(handler.assignments.items()):
            if assignment.read is not None:
                is_json = name in handler.json_columns
                values[f"v{index}"] = _sent(assignment.read(event), serializer, is_json=is_json)
    return values


def _sent(value: object, serializer: JsonSerializer, *, is_json: bool = False) -> object:
    """A value as psycopg can send it."""
    value = plain(value)
    if isinstance(value, Enum):
        return serializer.enum_value(value, serializer.column_enums)
    if isinstance(value, BaseModel | dict) or (is_json and isinstance(value, list | tuple)):
        return serializer.dumps(value)
    return value
