"""Projections that write to an ordinary table, for reports in SQL."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from decimal import MAX_EMAX, MAX_PREC, MIN_EMIN, Context, Decimal
from enum import Enum, auto
from functools import partial
from itertools import groupby
from typing import TYPE_CHECKING, Any, LiteralString, Self, override
from uuid import UUID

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


class Change(Enum):
    SET = auto()
    INCREMENT = auto()
    DECREMENT = auto()


@dataclass(frozen=True, slots=True)
class Fixed:
    """A value that is the same for all events."""

    value: object


@dataclass(frozen=True, slots=True)
class Assignment:
    change: Change
    read: Callable[[Event[Any]], object] | None
    """Finds the value. Without this, the column changes by one."""
    source: str | Fixed | None = None
    """The field that has the value, or the value itself, unless a function finds it."""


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
        self.key_source = key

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
        self.assignments: dict[str, Assignment] = {}

    def map(self, column: str, source: Source[E] | None = None) -> Self:
        """Set a column from the event: from the field of the same name, unless there is a source."""
        self._check(column)
        source = column if source is None else source
        return self._assign(column, Change.SET, self.reader(source), source if isinstance(source, str) else None)

    def set(self, column: str, value: object) -> Self:
        """Set a column to a fixed value."""
        return self._assign(column, Change.SET, lambda _: value, Fixed(value))

    def increment(self, column: str, by: Source[E] | None = None) -> Self:
        """Add one to a column, or a value from the event."""
        return self._add(column, Change.INCREMENT, by)

    def decrement(self, column: str, by: Source[E] | None = None) -> Self:
        """Subtract one from a column, or a value from the event.

        As in .NET, an event that adds the row starts the column at zero if it subtracts one, but at the negative value
        if it subtracts a value.
        """
        return self._add(column, Change.DECREMENT, by)

    def _add(self, column: str, change: Change, by: Source[E] | None) -> Self:
        read = None if by is None else self.reader(by)
        return self._assign(column, change, read, by if isinstance(by, str) else None)

    def _assign(
        self,
        column: str,
        change: Change,
        read: Callable[[Event[Any]], object] | None,
        source: str | Fixed | None = None,
    ) -> Self:
        self._check(column)
        self.assignments[column] = Assignment(change, read, source)
        return self

    def _check(self, column: str) -> None:
        known = {each.name: each for each in self._table.columns}
        if column not in known:
            raise ConfigurationError(f"table {self._table.name} has no column {column}")
        if known[column].primary_key:
            raise ConfigurationError(f"{column} is the key of table {self._table.name}; use the key parameter")
        if column in self.assignments:
            raise ConfigurationError(f"{self.event_type.__name__} already changes column {column}")


@dataclass(frozen=True, slots=True)
class _ColumnChange:
    column: str
    adds: bool
    """Whether the value is added to what is there."""
    starts_differently: bool
    """Whether a new row gets another value than one that exists."""


@dataclass(frozen=True, slots=True)
class Shape:
    """How a row changes, apart from the values. All rows with the same shape share a statement."""

    adds_row: bool
    columns: tuple[_ColumnChange, ...]


def adds_rows(handler: RowChanges[Any], table: sa.Table) -> bool:
    """Whether such an event can add its row, because it changes all columns."""
    return len(handler.assignments) >= len(table.columns) - 1


type _Step = tuple[RowChanges[Any] | RowDeletion[Any], dict[str, object]]
"""What an event does, and its values."""


@dataclass(slots=True)
class CombinedRows:
    """What many events do to the rows of a table. No two parts of this are about the same row."""

    deleted: list[object]
    """The keys of rows to delete first. They can be added again."""
    changed: dict[Shape, list[dict[str, object]]]
    single: list[_Step]
    """Events that must be written one after the other."""


class _Row:
    __slots__ = ("created", "deleted", "exact", "existing", "new", "steps")

    def __init__(self) -> None:
        self.steps: list[_Step] = []
        self.deleted = False
        self.created = False
        self.exact = True
        """Whether everything can be calculated here with the same result as in the database."""
        self.existing: dict[str, tuple[bool, object]] = {}
        """What happens to a row that is there: whether the value is added, and the value."""
        self.new: dict[str, object] = {}
        """The columns of a row that was not there. It is only complete once it is created."""


def combine(table: sa.Table, steps: Sequence[_Step]) -> CombinedRows | None:
    """Everything that happens to a row as one change, or `None` if the order of the events matters for the table."""
    [key] = table.primary_key
    accepts = _KEYS.get(type(key.type))
    if accepts is None or getattr(key.type, "length", None) or getattr(key.type, "collation", None):
        return None  # Two values that differ here could be the same for the database.
    if any(not isinstance(each, sa.PrimaryKeyConstraint) for each in table.constraints) or any(
        index.unique for index in table.indexes
    ):
        return None
    rows: dict[object, _Row] = {}
    for step in steps:
        identity = step[1]["key"]
        if type(identity) is not accepts:
            return None
        if (row := rows.get(identity)) is None:
            row = rows[identity] = _Row()
        row.steps.append(step)
    combined = CombinedRows([], {}, [])
    for identity, row in rows.items():
        for handler, values in row.steps:
            if not _change(
                row, table, handler, values, adds=isinstance(handler, RowChanges) and adds_rows(handler, table)
            ):
                row.exact = False
                break
        if not row.exact:
            combined.single += row.steps
            continue
        if row.deleted:
            combined.deleted.append(identity)
        if row.created and row.deleted:
            row.existing = {name: (False, value) for name, value in row.new.items()}
        if not row.existing or (row.deleted and not row.created):
            continue
        parameters: dict[str, object] = {"key": identity}
        columns = []
        for index, (name, (is_added, value)) in enumerate(row.existing.items()):
            parameters[f"v{index}"] = value
            # 1 and 1.0 are equal, but not stored in the same way.
            differs = row.created and row.new[name] is not value and repr(row.new[name]) != repr(value)
            if differs:
                parameters[f"s{index}"] = row.new[name]
            columns.append(_ColumnChange(name, is_added, differs))
        combined.changed.setdefault(Shape(row.created, tuple(columns)), []).append(parameters)
    return combined


def _change(
    row: _Row, table: sa.Table, handler: RowChanges[Any] | RowDeletion[Any], values: dict[str, object], *, adds: bool
) -> bool:
    """Add what an event does to that of the ones before it. Returns whether that is possible."""
    if isinstance(handler, RowDeletion):
        row.deleted, row.created = True, False
        row.existing, row.new = {}, {}
        return True
    creates = adds and not row.created
    for index, (name, assignment) in enumerate(handler.assignments.items()):
        column = table.columns[name]
        value = values[f"v{index}"] if assignment.read else 1
        if value is None and not column.nullable:
            return False
        if assignment.change is Change.SET:
            row.existing[name] = False, value
            if creates or row.created:
                row.new[name] = value
            continue
        if not _is_exact(column, value):
            return False
        amount = value if assignment.change is Change.INCREMENT else _sum(None if value is None else 0, value, -1)
        for known in ([row.existing[name][1]] if name in row.existing else []) + (
            [row.new[name]] if row.created else []
        ):
            if not _is_exact(column, known):
                return False
        is_added, before = row.existing.get(name, (True, 0))
        row.existing[name] = is_added, _sum(before, amount) if name in row.existing else amount
        if creates:
            row.new[name] = 0 if assignment.change is Change.DECREMENT and not assignment.read else amount
        elif row.created:
            row.new[name] = _sum(row.new[name], amount)
    row.created = row.created or creates
    return True


_INTEGERS = (sa.Integer, sa.INTEGER, sa.BigInteger, sa.BIGINT, sa.SmallInteger, sa.SMALLINT)
_KEYS: dict[type, type] = {
    **dict.fromkeys((sa.Uuid, sa.UUID), UUID),
    **dict.fromkeys((sa.String, sa.VARCHAR, sa.Text, sa.TEXT), str),
    **dict.fromkeys(_INTEGERS, int),
}
"""Types of keys, with the type of the values that are equal here if the database takes them for the same."""
_MOST_DIGITS = 1000
_EXACT = Context(prec=MAX_PREC, Emax=MAX_EMAX, Emin=MIN_EMIN)


def _is_exact(column: sa.Column[Any], value: object) -> bool:
    """Whether adding to this value gives the same here and in the database, where every result is rounded."""
    if type(column.type) in _INTEGERS:
        return value is None or type(value) is int
    if adds_exactly(column):
        # Nobody has numbers with more digits, and the database would refuse them.
        return value is None or type(value) is int or (type(value) is Decimal and is_ordinary(value))
    return False


def adds_exactly(column: sa.Column[Any]) -> bool:
    """Whether the order in which values are added to a column does not matter."""
    kind = column.type
    return type(kind) in _INTEGERS or (
        isinstance(kind, sa.Numeric)
        and not isinstance(kind, sa.Float)
        and kind.precision is None
        and kind.scale is None
    )


def is_ordinary(value: Decimal) -> bool:
    return value.is_finite() and abs(value.as_tuple().exponent) < _MOST_DIGITS > abs(value.adjusted())  # type: ignore[arg-type]


def _sum(first: object, second: Any, sign: int = 1) -> object:  # noqa: ANN401
    if first is None or second is None:
        return None  # as in the database
    if type(first) is int and type(second) is int:
        return first + sign * second
    left, right = Decimal(first), Decimal(second)  # type: ignore[arg-type]
    return _EXACT.add(left, right) if sign > 0 else _EXACT.subtract(left, right)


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

    event_by_event = False
    """Whether to write every event by itself, also in a rebuild. That is slower.

    Usually, all changes to a row are written at once, and a rebuild happens within the database. Only something that
    watches the table, such as a trigger, can tell the difference.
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
        self._statements: dict[object, bytes] = {}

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

    @property
    def handlers(self) -> Sequence[RowChanges[Any] | RowDeletion[Any]]:
        """What each type of events does."""
        return list(self._handlers.values())

    @override
    async def apply(
        self,
        session: ProjectionSession,
        connection: AsyncConnection[Any],
        events: Sequence[Event[Any]],
        serializer: JsonSerializer,
        schema: str,
    ) -> None:
        steps = [
            (handler, _parameters(handler, event, serializer))
            for event in events
            if (handler := self._handlers.get(type(event.data))) is not None
        ]
        if not steps:
            return
        writes: list[tuple[bytes, list[dict[str, object]]]] = []

        def write(name: object, build: Callable[[], sql.Composed], values: list[dict[str, object]]) -> None:
            # To put a statement together takes longer than to send it.
            if (statement := self._statements.get((schema, name))) is None:
                statement = self._statements[schema, name] = build().as_bytes(connection)
            writes.append((statement, values))

        rows = combine(self.table, steps) if len(steps) > 1 and not self.event_by_event else None
        if rows is not None:
            steps = rows.single
            if rows.deleted:
                write("delete", lambda: self._deleting(schema), [{"key": key} for key in rows.deleted])
            for shape, values in rows.changed.items():
                write(shape, partial(self._changing, shape, schema), values)
        for handler, group in groupby(steps, key=lambda step: step[0]):
            write(handler, partial(self._statement, handler, schema), [values for _, values in group])

        async with connection.cursor() as cursor:
            if len(writes) == 1:
                await cursor.executemany(*writes[0])
                return
            async with connection.pipeline():
                for statement, values in writes:
                    await cursor.executemany(statement, values)

    def _deleting(self, schema: str) -> sql.Composed:
        [key] = self.table.primary_key
        table = as_identifier(self.table.schema or schema, self.table.name)
        return sql.SQL("delete from {} where {} = {}").format(table, as_identifier(key.name), _value("key", key))

    def _changing(self, shape: Shape, schema: str) -> sql.Composed:
        """Writes what several events do to a row together."""
        columns = {column.name: column for column in self.table.columns}
        [key] = self.table.primary_key
        table, id_ = as_identifier(self.table.schema or schema, self.table.name), as_identifier(key.name)
        updates = [
            sql.SQL(_SQL[Change.INCREMENT if each.adds else Change.SET][1]).format(
                column=as_identifier(each.column), value=_value(f"v{index}", columns[each.column])
            )
            for index, each in enumerate(shape.columns)
        ]
        changes, key_value = sql.SQL(", ").join(updates), _value("key", key)
        if not shape.adds_row:
            query = sql.SQL("update {} as existing set {} where existing.{} = {}")
            return query.format(table, changes, id_, key_value)
        starts = [
            _value(f"{'s' if each.starts_differently else 'v'}{index}", columns[each.column])
            for index, each in enumerate(shape.columns)
        ]
        names = sql.SQL(", ").join([id_, *(as_identifier(each.column) for each in shape.columns)])
        query = sql.SQL("insert into {} as existing ({}) values ({}) on conflict ({}) do update set {}")
        return query.format(table, names, sql.SQL(", ").join([key_value, *starts]), id_, changes)

    def _statement(self, handler: RowChanges[Any] | RowDeletion[Any], schema: str) -> sql.Composed:
        columns = {column.name: column for column in self.table.columns}
        [key] = self.table.primary_key
        table, id_ = as_identifier(self.table.schema or schema, self.table.name), as_identifier(key.name)
        key_value = _value("key", key)
        if isinstance(handler, RowDeletion):
            return self._deleting(schema)

        starts, updates = [], []
        for index, (name, assignment) in enumerate(handler.assignments.items()):
            column = as_identifier(name)
            value = _value(f"v{index}", columns[name]) if assignment.read else sql.SQL("1").format()
            start, update = _SQL[assignment.change]
            if assignment.change is Change.DECREMENT and not assignment.read:
                start = "0"
            starts.append(sql.SQL(start).format(value=value))
            updates.append(sql.SQL(update).format(column=column, value=value))
        changes = sql.SQL(", ").join(updates)
        if not adds_rows(handler, self.table):
            query = sql.SQL("update {} as existing set {} where existing.{} = {}")
            return query.format(table, changes, id_, key_value)
        names = sql.SQL(", ").join([id_, *map(as_identifier, handler.assignments)])
        query = sql.SQL("insert into {} as existing ({}) values ({}) on conflict ({}) do update set {}")
        return query.format(table, names, sql.SQL(", ").join([key_value, *starts]), id_, changes)


_SQL: dict[Change, tuple[LiteralString, LiteralString]] = {
    Change.SET: ("{value}", "{column} = {value}"),
    Change.INCREMENT: ("{value}", "{column} = existing.{column} + {value}"),
    Change.DECREMENT: ("- {value}", "{column} = existing.{column} - {value}"),
}
"""The first value of a column, and how it changes."""


def as_identifier(*names: str) -> sql.Identifier:
    """A name in a statement with parameters, where psycopg expects percent signs to be doubled."""
    return sql.Identifier(*(name.replace("%", "%%") for name in names))


def _value(parameter: str, column: sa.Column[Any]) -> sql.Composed:
    return in_type_of(column, sql.Placeholder(parameter))


def in_type_of(column: sa.Column[Any], value: sql.Composable) -> sql.Composed:
    """A value as the column stores it, before anything is added to it."""
    dialect = postgresql.dialect()  # type: ignore[no-untyped-call]
    return sql.SQL("cast({} as {})").format(value, sql.SQL(column.type.compile(dialect=dialect)))


def _parameters(
    handler: RowChanges[Any] | RowDeletion[Any], event: Event[Any], serializer: JsonSerializer
) -> dict[str, object]:
    values = {"key": as_sent(handler.key(event), serializer)}
    if isinstance(handler, RowChanges):
        for index, (name, assignment) in enumerate(handler.assignments.items()):
            if assignment.read is not None:
                is_json = name in handler.json_columns
                values[f"v{index}"] = as_sent(assignment.read(event), serializer, is_json=is_json)
    return values


def as_sent(value: object, serializer: JsonSerializer, *, is_json: bool = False) -> object:
    """A value as psycopg can send it."""
    value = plain(value)
    if isinstance(value, Enum):
        return serializer.enum_in_column(value)
    if isinstance(value, BaseModel | dict) or (is_json and isinstance(value, list | tuple)):
        return serializer.dumps(value)
    return value
