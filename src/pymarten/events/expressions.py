"""What Marten records about events and streams, as SQLAlchemy expressions."""

from typing import Any, cast, overload, override
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql.compiler import SQLCompiler

from pymarten.documents.expressions import DOCUMENT, Expression, Field, Instant, MartenDialect, locate_record
from pymarten.errors import ConfigurationError
from pymarten.events.model import Event, StreamState
from pymarten.events.tags import NamedTag, Tag
from pymarten.naming import aggregate_alias
from pymarten.options import StreamIdentity


class _StreamIdType(sa.TypeDecorator[Any]):
    """A stream id, which is a UUID or text depending on the store."""

    impl = sa.String  # so that text ids can be searched
    cache_ok = False

    @override
    def load_dialect_impl(self, dialect: Dialect) -> sa.types.TypeEngine[Any]:
        assert isinstance(dialect, MartenDialect)  # noqa: S101
        return sa.Uuid() if dialect.stream_identity is StreamIdentity.GUID else sa.String()

    @override
    def process_bind_param(self, value: object, dialect: Dialect) -> object:
        assert isinstance(dialect, MartenDialect)  # noqa: S101
        expected = UUID if dialect.stream_identity is StreamIdentity.GUID else str
        if value is not None and not isinstance(value, expected):
            raise ConfigurationError(
                f"this store has {dialect.stream_identity.name} stream ids (StoreOptions.stream_identity),"
                f" so {value!r} must be a {expected.__name__}"
            )
        return value


class _AggregateType(sa.TypeDecorator[Any]):
    """The alias of an aggregate type, which can also be given as the class."""

    impl = sa.String
    cache_ok = True

    @override
    def process_bind_param(self, value: object, dialect: Dialect) -> object:
        return aggregate_alias(value) if isinstance(value, type) else value


class RecordField(Field):
    """A column that Marten fills in itself."""

    inherit_cache = False

    def __init__(self, record: type, name: str, column: str, sql_type: sa.types.TypeEngine[Any]) -> None:
        super().__init__(DOCUMENT, None, (), bool if isinstance(sql_type, sa.Boolean) else None, big=False)
        self._record = record
        self._name = name
        self._stored = column
        self.type = sql_type

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        contents = kw.get("contents")
        found = locate_record(self._record, contents)
        if found is None:
            name = contents.model.__name__ if contents else "this"
            raise ConfigurationError(f"a query for {name} cannot use a field of {self._record.__name__}")
        alias, source = found
        if reason := source.unavailable.get(self._name):
            raise ConfigurationError(f"{self._name} cannot be used here: {reason}")
        return f"{alias}.{self._stored}"


class RecordFields:
    """The fields of `Event` or `StreamState`, as attributes."""

    __slots__ = ("_columns", "_record")

    def __init__(self, record: type, columns: dict[str, tuple[str, sa.types.TypeEngine[Any]]]) -> None:
        self._record = record
        self._columns = columns

    def __getattr__(self, name: str) -> RecordField:
        if name not in self._columns:
            raise AttributeError(f"queries cannot use {self._record.__name__}.{name}")
        return RecordField(self._record, name, *self._columns[name])


class _HasTag(Expression):
    inherit_cache = False
    type = sa.Boolean()

    def __init__(self, tag: Tag | NamedTag) -> None:
        self._tag = tag

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        found = locate_record(Event, kw.get("contents"))
        if found is None or found[1].has_tag is None:
            raise ConfigurationError("only queries for events can use has_tag()")
        return compiler.process(found[1].has_tag(self._tag), **kw)


@overload
def has_tag(tag: Tag, /) -> sa.ColumnElement[bool]: ...
@overload
def has_tag(tag: str, value: str, /) -> sa.ColumnElement[bool]: ...
def has_tag(tag: Tag | str, value: str | None = None, /) -> sa.ColumnElement[bool]:
    """That an event has this tag, among the conditions of a query for events::

        session.events.query_all_raw_events().where(has_tag(student_id), e.timestamp > yesterday)

    For tools that only have text, a tag can also be given as the name of its type and its value, as in
    `has_tag("student", "5b0c...")`. The name is that of the class or of the table, in upper or lower case.
    """
    return _HasTag(NamedTag(tag, value) if isinstance(tag, str) and value is not None else cast("Tag", tag))


_TEXT, _NUMBER, _FLAG, _MOMENT = sa.String(), sa.BigInteger(), sa.Boolean(), Instant()

RECORDS: dict[type, RecordFields] = {
    Event: RecordFields(
        Event,
        {
            "id": ("id", sa.Uuid()),
            "sequence": ("seq_id", _NUMBER),
            "version": ("version", _NUMBER),
            "stream_id": ("stream_id", _StreamIdType()),
            "type_name": ("type", _TEXT),
            "timestamp": ("timestamp", _MOMENT),
            "tenant_id": ("tenant_id", _TEXT),
            "correlation_id": ("correlation_id", _TEXT),
            "causation_id": ("causation_id", _TEXT),
            "user_name": ("user_name", _TEXT),
            "is_archived": ("is_archived", _FLAG),
            "is_skipped": ("is_skipped", _FLAG),
        },
    ),
    StreamState: RecordFields(
        StreamState,
        {
            "id": ("id", _StreamIdType()),
            "version": ("version", _NUMBER),
            "aggregate_type": ("type", _AggregateType()),
            "last_timestamp": ("timestamp", _MOMENT),
            "created": ("created", _MOMENT),
            "is_archived": ("is_archived", _FLAG),
            "tenant_id": ("tenant_id", _TEXT),
            "compacted_version": ("compacted_version", _NUMBER),
        },
    ),
}
