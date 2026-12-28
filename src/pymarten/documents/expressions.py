"""Fields of documents as SQLAlchemy expressions, written the way Marten writes them so that its indexes are used::

    o = fields(Order)
    session.query(Order).where(o.total > 100, o.customer.city == "Chennai").order_by(desc(o.placed_at))

The JSON names depend on the store's settings, so they are only looked up when a query runs.
"""

import math
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from functools import cache, partial, reduce
from types import NoneType, UnionType
from typing import Any, ClassVar, LiteralString, Union, cast, get_args, get_origin, override
from uuid import UUID

import sqlalchemy as sa
from pydantic import BaseModel, RootModel
from pydantic.fields import FieldInfo
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.dialects.postgresql.psycopg import PGCompiler_psycopg, PGDialect_psycopg
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import operators
from sqlalchemy.sql.compiler import SQLCompiler
from sqlalchemy.sql.elements import AsBoolean, BooleanClauseList, Grouping
from sqlalchemy.sql.operators import OperatorType

from pymarten.documents.cases import cases_of, is_case
from pymarten.documents.indexes import GinIndex
from pymarten.documents.mapping import DocumentMapping, field_type, may_be_none, plain, unwrap, value_type_of
from pymarten.errors import ConfigurationError, SerializationError
from pymarten.metadata import Metadata
from pymarten.naming import column_name
from pymarten.options import EnumStorage, StreamIdentity
from pymarten.serialization import TEXT_LIKE, JsonSerializer

DOCUMENT = "d"
"""The alias of the document table, as in Marten. Raw SQL conditions can use it."""

EACH = "each_"
_ITEM = "i"
_TWO_VALUED = {operators.eq: operators.is_not_distinct_from, operators.ne: operators.is_distinct_from}
"""What the aliases of joined items of lists start with."""


_AS_NUMBER = "(CASE WHEN jsonb_typeof(CAST({0} as jsonb)) = 'number' THEN CAST(CAST({0} as jsonb) as numeric) END)"
"""Other values are neither less nor greater than a number."""


class _Compiler(PGCompiler_psycopg):
    @override
    def visit_binary(self, binary: sa.BinaryExpression[Any], *args: Any, **kw: Any) -> str:
        field, value = binary.left, binary.right
        if (
            isinstance(field, Field)
            and isinstance(value, sa.BindParameter)
            and isinstance(value.value, Enum)
            and (column := field.column_of_enum(**kw))
        ):
            in_column = _EnumType(in_column=True)
            sides = sa.literal_column(column, in_column), sa.literal(value.value, in_column)
            binary = sa.BinaryExpression(*sides, binary.operator, type_=binary.type, negate=binary.negate)
        return cast("str", super().visit_binary(binary, *args, **kw))  # type: ignore[no-untyped-call]

    @override
    def order_by_clause(self, select: Any, **kw: Any) -> str:
        return cast("str", super().order_by_clause(select, **{**kw, "in_order": True}))  # type: ignore[no-untyped-call]


class MartenDialect(PGDialect_psycopg):
    """PostgreSQL, with the settings of one store."""

    supports_statement_cache = False
    statement_compiler = _Compiler

    def __init__(
        self,
        schema: str,
        serializer: JsonSerializer,
        stream_identity: StreamIdentity,
        *,
        ngrams_without_accents: bool = False,
    ) -> None:
        super().__init__()  # type: ignore[no-untyped-call]
        self.marten_schema = schema
        self.serializer = serializer
        self.stream_identity = stream_identity
        self.ngrams_without_accents = ngrams_without_accents
        self.searches_without_index: set[tuple[type, str]] = set()
        """Document types and configurations of text searches that there was a warning about already."""


def _wide_enough(own: sa.Integer, values: Iterable[object]) -> sa.types.TypeEngine[Any]:
    """The type for numbers that are compared with this one. PostgreSQL refuses those that do not fit."""
    sizes = [each.bit_length() for each in values if isinstance(each, int)]
    size = max(sizes, default=0)
    if size > 63:
        return sa.Numeric()
    return sa.BigInteger() if size > 31 else own


def _type_for(own: sa.types.TypeEngine[Any], values: Iterable[object]) -> sa.types.TypeEngine[Any]:
    return _wide_enough(own, values) if isinstance(own, sa.Integer) else own


class _Integer(sa.Integer):
    @override
    def coerce_compared_value(self, op: Any, value: Any) -> Any:
        own = super().coerce_compared_value(op, value)
        return _wide_enough(self, [value]) if own is self else own


class _BigInteger(sa.BigInteger):
    @override
    def coerce_compared_value(self, op: Any, value: Any) -> Any:
        own = super().coerce_compared_value(op, value)
        return _wide_enough(self, [value]) if own is self else own


class _EnumType(sa.TypeDecorator[Any]):
    """An enum, compared as the number or the name that is stored."""

    impl = sa.Integer
    cache_ok = False

    def __init__(self, *, in_column: bool = False) -> None:
        super().__init__()
        self._in_column = in_column

    def _storage(self, dialect: Dialect) -> EnumStorage:
        assert isinstance(dialect, MartenDialect)  # noqa: S101
        return dialect.serializer.column_enums if self._in_column else dialect.serializer.enums

    @override
    def load_dialect_impl(self, dialect: Dialect) -> sa.types.TypeEngine[Any]:
        return sa.String() if self._storage(dialect) is EnumStorage.STRING else sa.Integer()

    @override
    def process_bind_param(self, value: object, dialect: Dialect) -> object:
        assert isinstance(dialect, MartenDialect)  # noqa: S101
        if not isinstance(value, Enum):
            return value
        return dialect.serializer.enum_in_column(value) if self._in_column else dialect.serializer.enum_value(value)


class _TextType(sa.TypeDecorator[Any]):
    """What is stored as text without being a `str`, such as a URL."""

    impl = sa.String
    cache_ok = True

    @override
    def process_bind_param(self, value: object, dialect: Dialect) -> str | None:
        return None if value is None else str(value)


class _ValueType(sa.TypeDecorator[Any]):
    """Something of a value type, compared as the value it holds."""

    impl = sa.String
    cache_ok = False

    def __init__(self, stored: sa.types.TypeEngine[Any]) -> None:
        super().__init__()
        self.impl = stored  # type: ignore[assignment]

    @override
    def load_dialect_impl(self, dialect: Dialect) -> sa.types.TypeEngine[Any]:
        return dialect.type_descriptor(self.impl)  # type: ignore[arg-type]

    @override
    def process_bind_param(self, value: object, dialect: Dialect) -> object:
        return plain(value)


class Instant(sa.TypeDecorator[datetime]):
    impl = sa.DateTime(timezone=True)
    cache_ok = True

    @override
    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise SerializationError(f"{value!r} has no time zone")
        return value

    @override
    def coerce_compared_value(self, op: OperatorType | None, value: object) -> sa.types.TypeEngine[Any]:
        return sa.Interval() if isinstance(value, timedelta) else self


@dataclass(frozen=True, slots=True)
class _Scalar:
    sql_type: sa.types.TypeEngine[Any]
    column: str
    """The type of a duplicated column."""
    cast: str | None = None
    function: str | None = None

    def convert(self, text: str, schema: str) -> str:
        if self.function:
            return f"{schema}.{self.function}({text})"
        return f"CAST({text} as {self.cast})" if self.cast else text


class _Duration(_Scalar):
    """Marten casts these directly, but Postgres reads .NET's ``1.02:00:00``, a day and two hours, as 1.02 days."""

    @override
    def convert(self, text: str, schema: str) -> str:
        spelled_out = rf"regexp_replace({text}, '^(-?)(\d+)\.(\d+:)', '\1\2 days \1\3')"
        return f"CAST({spelled_out} as interval)"


_SCALARS: dict[type, _Scalar] = {
    str: _Scalar(sa.String(), "varchar"),
    bool: _Scalar(sa.Boolean(), "boolean", cast="boolean"),
    int: _Scalar(_Integer(), "integer", cast="integer"),
    float: _Scalar(sa.Double(), "double precision", cast="double precision"),
    Decimal: _Scalar(sa.Numeric(), "decimal", cast="decimal"),
    UUID: _Scalar(sa.Uuid(), "uuid", cast="uuid"),
    datetime: _Scalar(Instant(), "timestamp with time zone", function="mt_immutable_timestamptz"),
    date: _Scalar(sa.Date(), "date", function="mt_immutable_date"),
    time: _Scalar(sa.Time(), "time", function="mt_immutable_time"),
    timedelta: _Duration(sa.Interval(), "interval"),
    **dict.fromkeys(TEXT_LIKE, _Scalar(_TextType(), "varchar")),
}
_BIGINT = _Scalar(_BigInteger(), "bigint", cast="bigint")


def _scalar(python_type: Any, *, big: bool, enums: EnumStorage) -> _Scalar:  # noqa: ANN401
    if not isinstance(python_type, type):
        return _SCALARS[str]
    if issubclass(python_type, Enum):
        return _Scalar(_EnumType(), *(("varchar",) if enums is EnumStorage.STRING else ("integer", "integer")))
    if big:
        return _BIGINT
    # bool is an int, and datetime a date, but both come first in their own class hierarchy.
    return next((_SCALARS[base] for base in python_type.__mro__ if base in _SCALARS), _SCALARS[str])


@dataclass(frozen=True, slots=True)
class _Step:
    """One step into a document: a field of a model, or the key or position in a collection."""

    key: object
    model: type[BaseModel] | None = None
    is_position: bool = False
    union: Any = None
    """If this is no step, but tells that the value is of the type that is the key: the union that has this type."""

    def stored(self, serializer: JsonSerializer) -> str | int:
        if self.model:
            return serializer.name_of(self.model, str(self.key))
        return cast("int", self.key) if self.is_position else serializer.key_text(self.key)


type DictionaryKey = str | int | UUID | date | Enum | RootModel[Any]

type _Path = tuple[_Step, ...]


def _quote(key: str | int) -> str:
    if isinstance(key, int):
        return str(key)
    escaped = key.replace("'", "''")
    return f"'{escaped}'"


def _json_text(alias: str | None, path: _Path, serializer: JsonSerializer, column: str = "data") -> str:
    """The text of a JSON value, as Marten writes it: ``d.data -> 'Address' ->> 'City'``."""
    data = f"{alias}.{column}" if alias else column
    tests, last = [], ""
    for step in path:
        if step.union is None:
            data, last = f"{data}{last and f' -> {last}'}", _quote(step.stored(serializer))
        else:
            tests.append(is_case(step.union, step.key, f"({data}{last and f' -> {last}'})", serializer))
    text = f"{data} ->> {last}" if last else f"{data} #>> '{{}}'"
    return f"CASE WHEN {' AND '.join(tests)} THEN {text} END" if tests else text


def field_sql(mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer, schema: str) -> str:
    """The expression Marten puts in an index on a field."""
    if column := mapping.own_column(field):
        return column_name(column)
    return f"({value_sql(mapping, field, serializer, schema)})"


def json_sql(mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer) -> str:
    """The JSON of a field, as Marten writes it: ``data -> 'Address' -> 'Lines'``."""
    path, _, _ = _resolve(mapping.owner_of(field), field)
    return "".join(["data", *(f" -> {_quote(step.stored(serializer))}" for step in path)])


def json_text(mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer, alias: str | None = None) -> str:
    """The text of a field, or of its JSON."""
    path, _, _ = _resolve(mapping.owner_of(field), field)
    return _json_text(alias, path, serializer)


def column_or_text(
    mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer, alias: str | None = None
) -> str:
    """The text of a field, from its own column if it has one."""
    if column := mapping.own_column(field):
        return f"{alias}.{column}" if alias else column_name(column)
    return json_text(mapping, field, serializer, alias)


def is_text(mapping: DocumentMapping[Any], field: str) -> bool:
    _, python_type, _ = _resolve(mapping.owner_of(field), field)
    return python_type is str


def is_list_of_text(mapping: DocumentMapping[Any], field: str) -> bool:
    _, python_type, _ = _resolve(mapping.owner_of(field), field)
    return get_origin(python_type) in {list, set, frozenset} and unwrap(get_args(python_type)[0])[0] is str


def value_sql(mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer, schema: str) -> str:
    """The value of a field, taken from the JSON."""
    path, python_type, big = _resolve(mapping.owner_of(field), field)
    text = _json_text(None, path, serializer)
    return _scalar(python_type, big=big, enums=serializer.enums).convert(text, schema)


def column_type(mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer) -> str:
    """The type of the column that duplicates a field."""
    if chosen := mapping.column_types.get(field):
        return chosen
    _, python_type, big = _resolve(mapping.owner_of(field), field)
    if _is_plain_type(python_type):
        return _scalar(python_type, big=big, enums=serializer.column_enums).column
    if get_origin(python_type) in _ARRAYS:
        item_type, big = unwrap(get_args(python_type)[0])
        if _is_plain_type(item_type) and not (isinstance(item_type, type) and issubclass(item_type, Enum | bytes)):
            return f"{_scalar(item_type, big=big, enums=serializer.enums).column}[]"
    return "jsonb"


def copy_sql(mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer, schema: str) -> str:
    """What the column that duplicates a field has to hold, taken from the JSON."""
    column = column_type(mapping, field, serializer)
    data = json_sql(mapping, field, serializer)
    if column in JSON_TYPES:
        return f"nullif({data}, 'null')" if column == "jsonb" else f"nullif({data}, 'null')::{column}"
    path, python_type, _ = _resolve(mapping.owner_of(field), field)
    if not column.endswith("[]"):
        if _is_enum(python_type) and serializer.differs_in_columns(python_type):
            members = " ".join(
                f"WHEN {_quote(str(serializer.enum_value(member)))} THEN {_quote(serializer.enum_in_column(member))}"
                for member in python_type
            )
            return f"CASE {_json_text(None, path, serializer)} {members} END"
        return value_sql(mapping, field, serializer, schema)
    item_type, big = unwrap(get_args(python_type)[0]) if get_args(python_type) else (str, False)
    item = _scalar(item_type, big=big, enums=serializer.enums).convert("e.item", schema)
    items = f"jsonb_array_elements_text({data}) with ordinality as e(item, position)"
    return (
        f"case when jsonb_typeof({data}) = 'array' "
        f"then array(select {item} from {items} order by e.position)::{column} end"
    )


def _is_enum(python_type: Any) -> bool:  # noqa: ANN401
    return isinstance(python_type, type) and issubclass(python_type, Enum)


JSON_TYPES = ("jsonb", "json")
_ARRAYS = (list, set, frozenset, tuple)


def _is_plain_type(python_type: Any) -> bool:  # noqa: ANN401
    """Whether values of this type are no lists, dictionaries or models."""
    if get_origin(python_type) in (Union, UnionType):
        return all(_is_plain_type(unwrap(option)[0]) for option in get_args(python_type))
    return isinstance(python_type, type) and (
        issubclass(python_type, Enum | bytes | NoneType) or any(base in _SCALARS for base in python_type.__mro__)
    )


def _resolve(model: type[BaseModel], field: str) -> tuple[_Path, Any, bool]:
    path: _Path = ()
    current: Any = model
    big = False
    for name in field.split("."):
        path = (*path, _Step(name, current))
        current, big = field_type(current, name)
    return path, current, big


type Predicate = sa.ColumnElement[bool] | sa.TextClause
type Criterion = Predicate | bool
"""A condition as users write it. Type checkers take ``c.age > 18`` for a `bool`, because `fields` looks like the model.

A real `bool` is refused. See `checked`.
"""


def checked(conditions: Iterable[Criterion]) -> tuple[Predicate, ...]:
    """Refuse what Python has decided by itself, because it would find everything or nothing."""
    result: list[Predicate] = []
    for condition in conditions:
        if isinstance(condition, bool):
            raise ConfigurationError(
                f"a condition is just {condition}, because Python has decided it before the query could: use"
                " col(field).is_(None) instead of `is None`, and not_(...) instead of `not`. For all documents, or"
                " none, use sqlalchemy.true() or sqlalchemy.false()"
            )
        result.append(condition)
    return tuple(result)


@dataclass(frozen=True, slots=True)
class RecordSource:
    """What a query that is not for documents may use."""

    model: type
    """What the JSON holds, if there is any."""
    record: type
    """The class that describes the other columns."""
    unavailable: Mapping[str, str] = field(default_factory=dict)
    """Fields of the record that this query cannot use, and why."""
    has_json: bool = True
    has_tag: Callable[[Any], sa.ColumnElement[bool]] | None = None
    """The condition that an event has a tag, if this is about events."""

    def has_fields_of(self, owner: type) -> bool:
        return issubclass(self.model, owner)


@dataclass(frozen=True, slots=True)
class Joined:
    """What a query that joins document types, events or streams may use."""

    sources: Mapping[str, DocumentMapping[Any] | RecordSource]
    """What is joined, by the aliases of the tables. The first is the one that the query is for."""
    named: frozenset[str]
    """The aliases that the user chose. Only fields with the same alias are meant for these."""
    items: frozenset[str] = frozenset()
    """The aliases of lists whose items are joined."""

    @property
    def model(self) -> type:
        return self.sources[DOCUMENT].model

    def alias_for(self, owner: type[BaseModel] | None) -> str:
        """The table that a field without an alias of its own belongs to."""
        if owner is None:
            return DOCUMENT
        candidates = {alias: mapping for alias, mapping in self.sources.items() if alias not in self.named}
        found = [alias for alias, mapping in candidates.items() if mapping.model is owner]
        found = found or [alias for alias, mapping in candidates.items() if mapping.has_fields_of(owner)]
        if len(found) != 1:
            problem = "cannot use" if not found else "joins several types that have"
            raise ConfigurationError(f"this query {problem} fields of {owner.__name__}; join it, or use its subclasses")
        return found[0]


type Contents = DocumentMapping[Any] | RecordSource | Joined


def locate_record(record: type, contents: Contents | None) -> tuple[str, RecordSource] | None:
    """The alias of the table with the events or the streams, and what a query may use of it."""
    sources = contents.sources if isinstance(contents, Joined) else {DOCUMENT: contents}
    found = [
        (alias, source)
        for alias, source in sources.items()
        if isinstance(source, RecordSource) and source.record is record
    ]
    if len(found) > 1:
        raise ConfigurationError(f"this query joins several that have fields of {record.__name__}")
    return found[0] if found else None


def locate(
    alias: str, owner: type[BaseModel] | None, contents: Contents | None
) -> tuple[str, DocumentMapping[Any] | RecordSource | None]:
    """The alias of the table that a field is in, and what that holds."""
    if alias.startswith(EACH) and not (isinstance(contents, Joined) and alias in contents.items):
        raise ConfigurationError("this query does not have these items of a list yet; join() what each() returned")
    if isinstance(contents, Joined):
        if alias == DOCUMENT:
            alias = contents.alias_for(owner)
        return alias, contents.sources.get(alias)
    return alias, contents if alias == DOCUMENT else None


def _refuse_truth(_: object) -> bool:
    """SQLAlchemy lets Python decide whether `a == b` is true, so ``a == 1 and b == 2`` would silently lose a part."""
    raise TypeError(
        "a condition of a query is not true or false in Python: combine conditions with &, | and ~, each in"
        " parentheses, instead of and, or and not, and use in_() instead of in"
    )


class _Operation(sa.BinaryExpression[Any]):
    """Something that was made from a field with an operator, such as a comparison or a sum."""

    inherit_cache = False
    __bool__ = _refuse_truth

    @classmethod
    def marked(cls, expression: Any) -> Any:  # noqa: ANN401
        """The same expression, if it is made with an operator that has two sides."""
        if type(expression) is sa.BinaryExpression:
            expression.__class__ = cls
        return expression

    @override
    def operate(self, op: OperatorType, *other: Any, **kw: Any) -> Any:
        return self.marked(super().operate(op, *other, **kw))

    @override
    def reverse_operate(self, op: OperatorType, other: Any, **kw: Any) -> Any:
        return self.marked(super().reverse_operate(op, other, **kw))

    @override
    def _negate(self) -> Any:
        return self.marked(super()._negate())  # type: ignore[no-untyped-call]


class Expression(sa.ColumnElement[Any]):
    """An expression that is written out when the settings of the store are known."""

    inherit_cache = False
    __bool__ = _refuse_truth

    def write(self, compiler: SQLCompiler, **kw: Any) -> str:  # noqa: ANN401
        raise NotImplementedError

    @override
    def operate(self, op: OperatorType, *other: Any, **kw: Any) -> Any:
        return _Operation.marked(super().operate(op, *other, **kw))

    @override
    def reverse_operate(self, op: OperatorType, other: Any, **kw: Any) -> Any:
        return _Operation.marked(super().reverse_operate(op, other, **kw))


@compiles(Expression)
def _write_expression(element: Expression, compiler: SQLCompiler, **kw: Any) -> str:  # noqa: ANN401
    # psycopg reads a single % as the start of a parameter.
    return element.write(compiler, **kw)


def dialect_of(compiler: SQLCompiler) -> MartenDialect:
    dialect = compiler.dialect
    if not isinstance(dialect, MartenDialect):
        raise ConfigurationError("fields() can only be used in queries of a PyMarten session")
    return dialect


class Condition(Expression):
    """A condition, or something else, made of SQL text and other expressions."""

    inherit_cache = False
    type: sa.types.TypeEngine[Any] = sa.Boolean()

    def __init__(
        self,
        template: str,
        *parts: sa.ColumnElement[Any] | sa.TextClause,
        sql_type: sa.types.TypeEngine[Any] | None = None,
    ) -> None:
        if sql_type is not None:
            self.type = sql_type
        self._template = template
        self._parts = parts

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        return self._template.format(*(compiler.process(part, **kw) for part in self._parts))


class _OneOf(Condition):
    inherit_cache = False

    def __init__(self, value: Field, options: list[Any]) -> None:
        super().__init__(
            "({} = ANY ({}))", value, sa.bindparam(None, options, ARRAY(_type_for(value.type, options)), unique=True)
        )
        self._value = value
        self._options = options

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        if all(isinstance(option, Enum) for option in self._options) and (column := self._value.column_of_enum(**kw)):
            options = sa.bindparam(None, self._options, ARRAY(_EnumType(in_column=True)), unique=True)
            return f"({column} = ANY ({compiler.process(options, **kw)}))"
        return super().write(compiler, **kw)


class NgramMatch(Condition):
    """Whether a text has parts of words."""

    inherit_cache = False

    def __init__(self, value: Field, text: sa.ColumnElement[Any]) -> None:
        super().__init__("{}", value, text)

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        return " @@ ".join(self.sides(compiler, **kw))

    @property
    def rank(self) -> NgramRank:
        """How well a text matches, for ``order_by(match.rank.desc())``."""
        return NgramRank(self)

    def sides(self, compiler: SQLCompiler, **kw: Any) -> tuple[str, str]:  # noqa: ANN401
        """What the index has, and what is looked for in there."""
        value, text = (compiler.process(part, **kw) for part in self._parts)
        dialect = dialect_of(compiler)
        flag = str(dialect.ngrams_without_accents).upper()
        functions = f"{dialect.marten_schema}.mt_grams_"
        return f"{functions}vector({value}, {flag})", f"{functions}query({text}, {flag})"


class NgramRank(Expression):
    """How well a text matches the parts of words that are looked for."""

    inherit_cache = False
    type: sa.types.TypeEngine[Any] = sa.Float()

    def __init__(self, match: NgramMatch) -> None:
        self._match = match

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        return f"ts_rank({', '.join(self._match.sides(compiler, **kw))})"


class DatePart(Expression):
    """A part of a moment as it was written, so at the offset of the value itself, like Python's own attributes."""

    inherit_cache = False
    type = sa.Integer()

    def __init__(self, moment: Field, part: str, clock: str) -> None:
        self._moment = moment
        self._part = part
        self._clock = clock

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        # A column of its own would hold the moment without its offset.
        wall_clock = f"CAST({self._moment.text(compiler, **kw)} as {self._clock})"
        extracted = f"extract({self._part} from {wall_clock})"
        return f"floor({extracted})::integer" if self._part == "second" else f"{extracted}::integer"


class Field(Expression):
    """A single value in a document. It supports SQLAlchemy's operators, such as ``==``, ``>``, ``is_`` and ``desc``."""

    inherit_cache = False
    _source: Items | None = None
    """The list, if this is what each() returned."""

    def __init__(
        self,
        alias: str,
        root: type[BaseModel] | None,
        path: _Path,
        annotation: Any,  # noqa: ANN401
        *,
        big: bool,
        value_type: type | None = None,
    ) -> None:
        self._alias = alias
        self._root = root
        self._path = path
        self.annotation = annotation
        self._big = big
        self.declared = value_type or annotation
        """The type of the values in Python. `annotation` is what they are stored as."""
        stored = _scalar(annotation, big=big, enums=EnumStorage.INTEGER).sql_type
        self.type = _ValueType(stored) if value_type else stored

    @property
    def path(self) -> _Path:
        """Where the value is within the document."""
        return self._path

    @property
    def place(self) -> tuple[str, _Path]:
        """The same for everything that stands for this value."""
        return self._alias, self._path

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        dialect = dialect_of(compiler)
        owner = self._path[0].model if self._path else self._root
        alias, contents = locate(self._alias, owner, kw.get("contents"))
        if self._root is not None and contents is None and kw.get("contents") is not None:
            raise ConfigurationError(f"nothing in this query has the alias {alias!r}; join it")
        # If columns have enums in another form than the JSON, only comparisons with a value and the order use them.
        differs = _is_enum(self.annotation) and dialect.serializer.differs_in_columns(self.annotation)
        if (column := self._column(contents)) and (kw.get("in_order") or not differs):
            return f"{alias}.{column}"
        text = self.text(compiler, **kw)
        scalar = _scalar(self.annotation, big=self._big, enums=dialect.serializer.enums)
        converted = scalar.convert(text, dialect.marten_schema)
        return f"({converted})" if converted is text else converted

    def column_of_enum(self, **kw: Any) -> str | None:  # noqa: ANN401
        """The column of this enum, if it has one."""
        if not _is_enum(self.annotation):
            return None
        owner = self._path[0].model if self._path else self._root
        alias, contents = locate(self._alias, owner, kw.get("contents"))
        column = self._column(contents)
        return f"{alias}.{column}" if column else None

    def text(self, compiler: SQLCompiler, **kw: Any) -> str:  # noqa: ANN401
        """The value as it is written in the JSON."""
        owner = self._path[0].model if self._path else self._root
        alias, contents = locate(self._alias, owner, kw.get("contents"))
        if isinstance(contents, DocumentMapping) and owner and self._path:
            marker = contents.metadata_fields.get(str(self._path[0].key))
            if marker is Metadata.HEADERS:
                text = _json_text(alias, self._path[1:], dialect_of(compiler).serializer, column="headers")
                return text.replace("%", "%%")
            if marker is not None:
                column = f"{alias}.{marker.value}"
                return f"({column} at time zone 'UTC')::text" if isinstance(self, Moment) else f"{column}::text"
        return _json_text(alias, self._path, dialect_of(compiler).serializer).replace("%", "%%")

    def _column(self, contents: DocumentMapping[Any] | RecordSource | None) -> str | None:
        """The column that holds this value, if it has one of its own."""
        if self._root is None or contents is None:
            return None
        if not contents.has_fields_of(self._root):
            raise ConfigurationError(
                f"a query for {contents.model.__name__} cannot use a field of {self._root.__name__}"
            )
        if isinstance(contents, RecordSource):
            if not contents.has_json:
                raise ConfigurationError(
                    f"queries cannot use fields of {contents.model.__name__}, which is stored as bytes"
                )
            return None
        return contents.own_column(".".join(str(step.key) for step in self._path))

    def ngram_search(self, text: str) -> NgramMatch:
        """Whether this has all parts of up to three letters or digits that the words of the text have.

        So it finds parts of words, but at times also other text that has the same letters. Use an `NgramIndex` with it.
        For the best results first::

            match = a.title.ngram_search("snow")
            await session.query(Article).where(match).order_by(match.rank.desc()).to_list()
        """
        if self.annotation is not str:
            raise ConfigurationError("ngram_search looks at text")
        return NgramMatch(self, sa.literal(text, sa.Text()))

    @override
    def in_(self, other: Any) -> Any:
        """Whether the value is one of those given, which can include `None`."""
        if not isinstance(other, Iterable):
            raise TypeError("in_() needs a list of values; use join() to compare with other documents")
        options = _values_of(other, "in_()")
        if self._is_open and any(isinstance(option, bool | int | float | Decimal) for option in options):
            return sa.or_(*(self.is_(None) if option is None else self == option for option in options))
        given = [self._same_type(value) for value in options if value is not None]
        found = _OneOf(self, given)
        return found if len(given) == len(options) else Condition("({} OR {} IS NULL)", found, self)

    def _same_type(self, value: object) -> object:
        """psycopg wants all numbers of a list to have the same type."""
        if self.annotation is float and isinstance(value, int):
            return float(value)
        return Decimal(str(value)) if self.annotation is Decimal and isinstance(value, int | float) else value

    @override
    def not_in(self, other: Any) -> Any:
        return Condition("(NOT {})", self.in_(other))

    @override
    def operate(self, op: OperatorType, *other: Any, **kw: Any) -> Any:
        """As in .NET, items of lists without a value are not equal to one, but of a document nothing is known then."""
        is_item = self._alias == _ITEM or self._alias.startswith(f"{_ITEM}_")
        if is_item and op in _TWO_VALUED and other[0] is not None:
            op = _TWO_VALUED[op]
        if self._is_open and other and isinstance(other[0], bool | int | float | Decimal):
            json = _JsonField(self._alias, self._root, self._path, str, big=False)
            if op in {*_TWO_VALUED, *_TWO_VALUED.values()}:
                return Condition("CAST({} as jsonb)", json, sql_type=JSONB()).operate(op, _Json(other[0]), **kw)
            return Condition(_AS_NUMBER, json, sql_type=sa.Numeric()).operate(op, *other, **kw)
        return super().operate(op, *other, **kw)

    @property
    def _is_open(self) -> bool:
        """Whether this can hold values of several kinds, such as a `JsonValue`."""
        # Fields of events have only a type in SQL.
        return self.annotation in (object, Any) or not isinstance(self.annotation, type | None)

    # Unlike SQLAlchemy's, these take % and _ literally unless told otherwise.
    @override
    def contains(self, other: Any, **kw: Any) -> Any:
        return super().contains(other, **{"autoescape": True, **kw})

    @override
    def startswith(self, other: Any, escape: str | None = None, autoescape: bool = True) -> Any:
        return super().startswith(other, escape=escape, autoescape=autoescape)

    @override
    def endswith(self, other: Any, escape: str | None = None, autoescape: bool = True) -> Any:
        return super().endswith(other, escape=escape, autoescape=autoescape)

    @override
    def icontains(self, other: Any, **kw: Any) -> Any:
        return super().icontains(other, **{"autoescape": True, **kw})

    @override
    def istartswith(self, other: Any, escape: str | None = None, autoescape: bool = True) -> Any:
        return super().istartswith(other, escape=escape, autoescape=autoescape)

    @override
    def iendswith(self, other: Any, escape: str | None = None, autoescape: bool = True) -> Any:
        return super().iendswith(other, escape=escape, autoescape=autoescape)

    @override
    def _negate(self) -> Any:
        # As in .NET, a flag that is missing is not set.
        return self.is_not(sa.true()) if self.annotation is bool else super()._negate()


class Moment(Field):
    """A date, a time, or both. Its parts are attributes, as in Python."""

    inherit_cache = False

    def _part(self, name: str, *kinds: type) -> DatePart:
        for kind, clock in ((datetime, "timestamp without time zone"), (date, "date"), (time, "time")):
            if issubclass(self.annotation, kind):
                if kind not in kinds:
                    break
                return DatePart(self, name, clock)
        raise AttributeError(f"a {self.annotation.__name__} has no {name}")

    @property
    def year(self) -> DatePart:
        return self._part("year", datetime, date)

    @property
    def month(self) -> DatePart:
        return self._part("month", datetime, date)

    @property
    def day(self) -> DatePart:
        return self._part("day", datetime, date)

    @property
    def hour(self) -> DatePart:
        return self._part("hour", datetime, time)

    @property
    def minute(self) -> DatePart:
        return self._part("minute", datetime, time)

    @property
    def second(self) -> DatePart:
        return self._part("second", datetime, time)


def _values_of(values: Iterable[object], method: str) -> list[object]:
    if isinstance(values, str | bytes):
        raise TypeError(f"{method} needs a list of values, not one string")
    return list(values)


class _Holds(Expression):
    """Whether a list in a document holds some values. Marten writes this so that a GIN index can answer it."""

    inherit_cache = False
    type = sa.Boolean()

    def __init__(self, alias: str, path: _Path, values: list[object]) -> None:
        self._alias = alias
        self._path = path
        self._values = values

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        serializer = dialect_of(compiler).serializer
        alias, contents = locate(self._alias, self._path[0].model if self._path else None, kw.get("contents"))

        def holds(depth: int) -> str:
            """The same, asked of the part of the document that is this deep."""
            value: object = _stored(self._values, serializer)
            for step in reversed(self._path[depth:]):
                value = {step.stored(serializer): value}
            text = compiler.process(sa.bindparam(None, serializer.dumps(value), sa.Text(), unique=True), **kw)
            part = "".join(f" -> {_quote(step.stored(serializer))}" for step in self._path[:depth])
            return f"{alias}.data{part} @> CAST({text} as jsonb)"

        depth = self._indexed_depth(contents)
        # The first one is false, and not null, if the document lacks the part, so that it can be negated.
        return f"({holds(0)} AND {holds(depth)})" if depth else f"({holds(0)})"

    def _indexed_depth(self, contents: DocumentMapping[Any] | RecordSource | None) -> int | None:
        """How deep the part is that has a GIN index of its own, unless there is one on the whole document."""
        if not isinstance(contents, DocumentMapping) or contents.gin_index:
            return None
        indexed = {index.field for index in contents.indexes if isinstance(index, GinIndex)}
        keys = [str(step.key) for step in self._path]
        return next((depth for depth in range(len(keys), 0, -1) if ".".join(keys[:depth]) in indexed), None)


@dataclass(frozen=True, slots=True)
class _Part:
    """What an item of a list has to contain."""

    values: Sequence[tuple[_Path, object]]

    def stored(self, serializer: JsonSerializer) -> object:
        """The JSON of such an item, without what does not matter."""
        found: dict[str | int, Any] = {}
        for path, value in self.values:
            if not path:
                return value  # the item itself
            *parents, last = (step.stored(serializer) for step in path)
            place = found
            for name in parents:
                place = place.setdefault(name, {})
            place[last] = [*place.get(last, ()), *_stored(value, serializer)] if isinstance(value, list) else value
        return found

    @classmethod
    def required_by(cls, condition: object, alias: str) -> tuple[_Part | None, bool]:
        """What items need to have to meet a condition, and whether that is enough."""
        values, is_enough = _equalities(condition, alias)
        paths = [path for path, value in values if not isinstance(value, list)]
        # One value cannot be equal to two others, and an item that is a value has no fields.
        is_possible = len(set(paths)) == len(paths) and (len(values) == 1 or () not in {path for path, _ in values})
        return (cls(values), is_enough) if values and is_possible else (None, False)


def _stored(values: list[object], serializer: JsonSerializer) -> list[object]:
    return [each.stored(serializer) if isinstance(each, _Part) else each for each in values]


def _equalities(condition: object, alias: str) -> tuple[list[tuple[_Path, object]], bool]:
    match condition:
        case Grouping() | AsBoolean(operator=operators.is_true):
            return _equalities(condition.element, alias)
        case BooleanClauseList(operator=operators.and_):
            found = [_equalities(clause, alias) for clause in condition.clauses]
            return [each for values, _ in found for each in values], all(is_enough for _, is_enough in found)
        case _Holds(_alias=owner, _path=path, _values=wanted) if owner == alias and _is_plain(path):
            return [(path, [*wanted])], True
        case Field(annotation=kind, place=(owner, path)) if kind is bool and owner == alias and _is_plain(path):
            return [(path, True)], True
        case sa.BinaryExpression(
            operator=operators.is_not_distinct_from,
            left=Field(annotation=kind, place=(owner, path)),
            right=sa.BindParameter() | sa.True_() | sa.False_() as right,
        ) if owner == alias and _is_plain(path):
            value = plain(right.value) if isinstance(right, sa.BindParameter) else isinstance(right, sa.True_)
            if _is_written_alike(kind, value):
                return [(path, value)], True
    return [], False


def _is_plain(path: _Path) -> bool:
    return not any(step.is_position or step.union is not None for step in path)


def _is_written_alike(kind: Any, value: object) -> bool:  # noqa: ANN401
    """Whether equal values always have equal JSON, unlike those of times. `kind` is the type of the field."""
    if not isinstance(kind, type) or isinstance(value, bool) != (kind is bool):
        return False
    if issubclass(kind, Enum) or kind in (bool, str, UUID):
        return isinstance(value, kind)
    return kind in (int, float, Decimal) and isinstance(value, int | float | Decimal) and math.isfinite(value)


class _Json(Expression):
    """A value, as it is stored within a document."""

    inherit_cache = False

    def __init__(self, value: object) -> None:
        self._value = value

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        text = dialect_of(compiler).serializer.dumps(self._value)
        return f"CAST({compiler.process(sa.bindparam(None, text, sa.Text(), unique=True), **kw)} as jsonb)"


class _Key(Expression):
    """The key of a dictionary, as it is stored."""

    inherit_cache = False

    def __init__(self, key: object) -> None:
        self._key = key

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        text = dialect_of(compiler).serializer.key_text(self._key)
        return compiler.process(sa.bindparam(None, text, sa.Text(), unique=True), **kw)


def _only_none(other: object) -> object:
    if other is not None:
        raise TypeError("is_() and is_not() compare with None; use == and != for other values")
    return other


class _Collection:
    """What lists and dictionaries have in common."""

    __bool__ = _refuse_truth

    def is_(self, other: None) -> Any:  # noqa: ANN401
        """Whether it is `None`, or missing."""
        return self == _only_none(other)

    def is_not(self, other: None) -> Any:  # noqa: ANN401
        """Whether there is a value."""
        return self != _only_none(other)

    def whole(self) -> Field:
        raise NotImplementedError

    def __eq__(self, other: object) -> Any:  # noqa: ANN401
        """Whether all that is stored is the same."""
        if other is None:
            return self.whole().is_(None)
        return Condition("(CAST({} as jsonb) = {})", self.whole(), _Json(other))

    def __ne__(self, other: object) -> Any:  # noqa: ANN401
        if other is None:
            return self.whole().is_not(None)
        return Condition("(CAST({} as jsonb) <> {})", self.whole(), _Json(other))

    __hash__ = object.__hash__


def _places(annotation: Any) -> tuple[Any, ...]:  # noqa: ANN401
    """The types of a tuple that has a certain length, such as ``tuple[int, str]``."""
    args = get_args(annotation)
    return args if get_origin(annotation) is tuple and Ellipsis not in args else ()


class Items[T = Any](_Collection):
    """A list in a document."""

    _source: Items | None = None
    _suffix: Sequence[str] = ()
    """What tells it from others at the same place."""

    def __init__(self, alias: str, path: _Path, annotation: Any, declared: Any = None) -> None:  # noqa: ANN401
        self._alias = alias
        self._path = path
        self._places = _places(annotation)
        self._item: Any = Union[self._places] if self._places else get_args(annotation)[0]  # noqa: UP007
        self.annotation = cast("Any", list)[self._item]
        self.declared = annotation if declared is None else declared
        """The type that the model has, such as ``Sequence[str] | None``."""

    def contains(self, value: object) -> Condition | _Holds:
        """Whether the list holds this value."""
        is_list = isinstance(value, list | tuple | set | frozenset)
        if is_list and isinstance(self._item, type) and self._item not in (Any, object):
            raise TypeError("contains() looks for one item; use contains_all() for a list of them")
        return self.contains_all([value])

    def contains_all(self, values: Iterable[object]) -> Condition | _Holds:
        """Whether the list holds each of these values."""
        values = _values_of(values, "contains_all()")
        if any(step.is_position or step.union is not None for step in self._path):
            return Condition("(CAST({} as jsonb) @> {})", self.whole(), _Json(values))
        return _Holds(self._alias, self._path, values)

    def is_subset_of(self, values: Iterable[object]) -> Condition:
        """Whether the list holds nothing but these values."""
        return Condition("(CAST({} as jsonb) <@ {})", self.whole(), _Json(_values_of(values, "is_subset_of()")))

    def any(self, condition: Callable[[T], Criterion] | None = None) -> Condition | _Holds:
        """Whether an item meets a condition, or without one, whether there are any items::

            o.lines.any(lambda line: (line.sku == "tea") & (line.quantity > 10))

        A GIN index on the document helps to find what is compared with ``==``, except for times.
        """
        if condition is None:
            return Condition("(coalesce({}, 0) > 0)", self.length())
        alias = self._item_alias
        wanted: Any = checked([condition(cast("T", _member(alias, None, (), self._item)))])[0]
        search = self._select("(EXISTS (SELECT 1 FROM {source} WHERE {{1}}))", lambda _: wanted)
        if type(self) is not Items or not _is_plain(self._path):
            return search
        while isinstance(wanted, Grouping):
            wanted = wanted.element
        if isinstance(wanted, BooleanClauseList) and wanted.operator is operators.or_:
            parts = [_Part.required_by(clause, alias) for clause in wanted.clauses]
            if all(is_enough for _, is_enough in parts):
                found = [_Holds(self._alias, self._path, [part]) for part, _ in parts]
                return Condition(" OR ".join(["{}"] * len(found)).join("()"), *found)
            return search
        part, is_enough = _Part.required_by(wanted, alias)
        if part is None:
            return search
        holds = _Holds(self._alias, self._path, [part])
        return holds if is_enough else Condition("({} AND {})", holds, search)

    def all(self, condition: Callable[[T], Criterion]) -> Condition:
        """Whether every item meets a condition. This is true of an empty list."""
        return self._select("(NOT EXISTS (SELECT 1 FROM {source} WHERE ({{1}}) IS NOT TRUE))", condition)

    def count(self, condition: Callable[[T], Criterion]) -> Condition:
        """How many items meet a condition."""
        return self._select("(SELECT count(*) FROM {source} WHERE {{1}})", condition, sa.Integer())

    def sum(self, value: Callable[[T], Any] | None = None) -> Condition:
        """The sum of the items, or of a value of each::

            o.lines.sum(lambda line: line.quantity * line.price) > 100

        An empty list has the sum 0, but no smallest or largest item, and no average.
        """
        return self._aggregate("coalesce(sum({{1}}), '0')", value)

    def min(self, value: Callable[[T], Any] | None = None) -> Condition:
        """The smallest item, or value of an item."""
        return self._aggregate("min({{1}})", value)

    def max(self, value: Callable[[T], Any] | None = None) -> Condition:
        """The largest item, or value of an item."""
        return self._aggregate("max({{1}})", value)

    def average(self, value: Callable[[T], Any] | None = None) -> Condition:
        """The average of the items, or of a value of each."""
        return self._aggregate("avg({{1}})", value, sa.Float())

    def _aggregate(
        self, call: str, value: Callable[[Any], Any] | None, sql_type: sa.types.TypeEngine[Any] | None = None
    ) -> Condition:
        read = value or (lambda item: item)
        found: list[sa.ColumnElement[Any]] = []

        def one(item: Any) -> Any:  # noqa: ANN401
            result = read(item)
            if not isinstance(result, sa.ColumnElement):
                raise ConfigurationError("objects and lists have no sum or order; say which value of each item counts")
            found.append(result)
            return result

        query = self._select(f"(SELECT {call} FROM {{source}})", one)
        query.type = sql_type or found[0].type
        return query

    @property
    def place(self) -> tuple[str, _Path, Sequence[str]]:
        return self._alias, self._path, self._suffix

    def length(self) -> sa.ColumnElement[int]:
        return Condition("jsonb_array_length({})", sa.cast(self.whole(), JSONB), sql_type=sa.Integer())

    def __getitem__(self, position: int) -> T:
        if position < 0:
            raise ConfigurationError("positions in a list start at 0")
        if self._places and position >= len(self._places):
            raise ConfigurationError(f"this has only {len(self._places)} items")
        item = self._places[position] if self._places else self._item
        return cast("T", _member(self._alias, None, (*self._path, _Step(position, is_position=True)), item))

    def whole(self) -> Field:
        return Field(self._alias, None, self._path, str, big=False)

    @property
    def _item_alias(self) -> str:
        """Each level of nesting has an alias of its own, so that a condition can also use the levels around it."""
        return _ITEM if self._alias == DOCUMENT else f"{_ITEM}_{self._alias}"

    def _select(
        self, query: str, condition: Callable[[Any], Criterion], sql_type: sa.types.TypeEngine[Any] | None = None
    ) -> Condition:
        alias = self._item_alias
        item = _member(alias, None, (), self._item)
        source = f"jsonb_array_elements(CAST({{0}} as jsonb)) AS {alias}(data)"
        return Condition(query.format(source=source), self.whole(), *checked([condition(item)]), sql_type=sql_type)

    def each(self, alias: str | None) -> Any:  # noqa: ANN401
        """Stands for every item, in a query that joins these."""
        if alias is None:
            model = self._path[0].model if self._path else None
            suffix = self._suffix or (() if self._path else ("items",))  # those of an item that is a list
            names = [model.__name__] if model else [self._alias.removeprefix(EACH)]
            keys = (str(step.key) for step in self._path if step.union is None)
            alias = re.sub(r"\W+", "_", "_".join([*names, *keys, *suffix])).lower()
        item = _member(f"{EACH}{alias}", None, (), self._item)
        item._source = self
        return item


class Entries[K = Any, V = Any](_Collection):
    """A dictionary in a document."""

    _source: Items | None = None

    def __init__(self, alias: str, path: _Path, annotation: Any, declared: Any = None) -> None:  # noqa: ANN401
        self._alias = alias
        self._path = path
        self.annotation = annotation
        self.declared = annotation if declared is None else declared
        """The type that the model has, such as ``Mapping[str, int] | None``."""

    def __getitem__(self, key: object) -> V:
        return cast("V", _member(self._alias, None, (*self._path, _Step(key)), get_args(self.annotation)[1]))

    def any(self) -> Condition | _Holds:
        """Whether there are any entries."""
        return self.values().any()

    def length(self) -> sa.ColumnElement[int]:
        """The number of entries."""
        return self.values().length()

    def keys(self) -> Items[K]:
        """All keys, to use like a list::

        fields(Order).prices.keys().any(lambda name: name.startswith("extra"))
        """
        return _Keys(self)

    def values(self) -> Items[V]:
        """All values, to use like a list::

        fields(Order).prices.values().sum() > 100
        """
        return _Values(self)

    def has_key(self, key: DictionaryKey) -> Condition:
        """Whether the dictionary has this key."""
        return Condition("jsonb_exists(CAST({} as jsonb), {})", self.whole(), _Key(key))

    def whole(self) -> Field:
        return Field(self._alias, None, self._path, str, big=False)


class _Entry(Items):
    """The keys or the values of a dictionary, which are in no order."""

    _query: ClassVar[LiteralString]

    def __init__(self, entries: Entries, item: Any) -> None:  # noqa: ANN401
        super().__init__(entries._alias, entries._path, list[item])
        self._entries = entries

    @override
    def contains_all(self, values: Iterable[object]) -> Condition:
        return Condition("({} @> {})", self.whole(), _Json(_values_of(values, "contains_all()")))

    @override
    def __getitem__(self, position: int) -> Any:
        raise ConfigurationError("the entries of a dictionary have no positions")

    @override
    def whole(self) -> Any:
        return Condition(self._query, self._entries.whole(), sql_type=JSONB())


class _Values(_Entry):
    _suffix = ("values",)
    _query = "jsonb_path_query_array(CAST({} as jsonb), '$.*')"

    def __init__(self, entries: Entries) -> None:
        super().__init__(entries, get_args(entries.annotation)[1])


class _Keys(_Entry):
    _suffix = ("keys",)
    _query = "(SELECT coalesce(jsonb_agg(k), '[]') FROM jsonb_object_keys(CAST({} as jsonb)) AS k)"

    def __init__(self, entries: Entries) -> None:
        kind = get_args(entries.annotation)[0]
        if isinstance(kind, type) and issubclass(kind, Enum):
            raise ConfigurationError("keys() cannot be used with a dictionary whose keys are an enum; use has_key()")
        super().__init__(entries, kind)

    @override
    def contains_all(self, values: Iterable[object]) -> Condition:
        found = [self._entries.has_key(cast("DictionaryKey", value)) for value in _values_of(values, "contains_all()")]
        return Condition(" AND ".join(["TRUE", *["{}"] * len(found)]).join("()"), *found)

    @override
    def is_subset_of(self, values: Iterable[object]) -> Condition:
        allowed = _values_of(values, "is_subset_of()")
        return self.all(lambda key: key.in_(allowed))


class Fields:
    """The fields of a model, as attributes. Compare it to `None` to test whether there is an object at all."""

    __bool__ = _refuse_truth

    __slots__ = ("_alias", "_model", "_path", "_root", "_source")

    def __init__(self, alias: str, root: type[BaseModel] | None, path: _Path, model: type[BaseModel]) -> None:
        self._alias = alias
        self._root = root
        self._path = path
        self._model = model
        self._source: Items | None = None

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401
        if computed := self._model.model_computed_fields.get(name):
            return _member(self._alias, self._root, (*self._path, _Step(name, self._model)), computed.return_type)
        if name not in self._model.model_fields:
            # Not methods, because a model can have fields with these names.
            if name == "is_":
                return lambda other: self == _only_none(other)
            if name == "is_not":
                return lambda other: self != _only_none(other)
            raise AttributeError(f"{self._model.__name__} has no field {name!r}")
        info = self._model.model_fields[name]
        return _member(self._alias, self._root, (*self._path, _Step(name, self._model)), info.annotation, info.metadata)

    def __eq__(self, other: object) -> Any:  # noqa: ANN401
        """Whether all that is stored is the same as for this object."""
        if other is None:
            return whole(self).is_(None)
        return Condition("(CAST({} as jsonb) = {})", whole(self), self._json(other))

    def __ne__(self, other: object) -> Any:  # noqa: ANN401
        if other is None:
            return whole(self).is_not(None)
        return Condition("(CAST({} as jsonb) <> {})", whole(self), self._json(other))

    __hash__ = object.__hash__

    def _json(self, other: object) -> _Json:
        if self._root is not None and not self._path:
            raise TypeError("a document can only be compared to None; compare its id or fields instead")
        if not isinstance(other, self._model):
            raise TypeError(f"a {self._model.__name__} cannot be compared with {other!r}; name one of its fields")
        return _Json(other)


class Cases:
    """A field that has one of several types. Look at one of them for conditions, an order or a value::

    i = fields(Invoice)
    session.query(Invoice).where(i.payment.is_type(Card))
    session.query(Invoice).where(i.payment.as_type(Cash).amount > 50).order_by(i.payment.as_type(Cash).amount)

    What the JSON looks like tells the types apart. Give models a field with a `Literal` type if theirs is alike.
    """

    _source: Items | None = None

    __bool__ = _refuse_truth

    def __init__(self, alias: str, root: type[BaseModel] | None, path: _Path, annotation: Any) -> None:  # noqa: ANN401
        self._alias = alias
        self._root = root
        self._path = path
        self.annotation = annotation

    def is_(self, other: None) -> Any:  # noqa: ANN401
        """Whether it is `None`, or missing."""
        return self == _only_none(other)

    def is_not(self, other: None) -> Any:  # noqa: ANN401
        """Whether there is a value."""
        return self != _only_none(other)

    def is_type(self, case: Any) -> Condition:  # noqa: ANN401
        """Whether it has this type. If there is no value, it has none."""
        return Condition("({} IS NOT NULL)", whole(self.as_type(case)))

    def as_type(self, case: Any) -> Any:  # noqa: ANN401
        """The value as one of the types. Where it has another type, this and all fields of it are null."""
        chosen, _ = unwrap(case)
        if chosen not in (known := cases_of(self.annotation)):
            names = ", ".join(getattr(each, "__name__", str(each)) for each in known)
            raise ConfigurationError(f"{getattr(case, '__name__', case)} is not one of the types {names}")
        return _member(self._alias, self._root, (*self._path, _Step(chosen, union=self.annotation)), case)

    def __eq__(self, other: object) -> Any:  # noqa: ANN401
        self._check(other)
        return self.whole().is_(None)

    def __ne__(self, other: object) -> Any:  # noqa: ANN401
        self._check(other)
        return self.whole().is_not(None)

    __hash__ = object.__hash__

    def _check(self, other: object) -> None:
        if other is not None:
            raise TypeError("use as_type() to compare a field that has one of several types")

    def whole(self) -> Field:
        return _JsonField(self._alias, self._root, self._path, str, big=False)


class _JsonField(Field):
    """A value as JSON, in which a text differs from a number."""

    inherit_cache = False

    @override
    def text(self, compiler: SQLCompiler, **kw: Any) -> str:
        return f"CASE WHEN {super().text(compiler, **kw)} IS NOT NULL THEN {self._json(compiler, **kw)} END"

    def _json(self, compiler: SQLCompiler, **kw: Any) -> str:  # noqa: ANN401
        alias, contents = locate(self._alias, self._path[0].model if self._path else self._root, kw.get("contents"))
        path, column = self._path, "data"
        markers = contents.metadata_fields if isinstance(contents, DocumentMapping) else {}
        if path and path[0].model and markers.get(str(path[0].key)) is Metadata.HEADERS:
            path, column = path[1:], "headers"
        steps = (step for step in path if step.union is None)
        serializer = dialect_of(compiler).serializer
        keys = (_quote(step.stored(serializer)) for step in steps)
        return "".join(["(", f"{alias}.{column}", *(f" -> {key}" for key in keys), ")::text"]).replace("%", "%%")


def whole(value: Any) -> Any:  # noqa: ANN401
    """The JSON of an object, list or dictionary."""
    if isinstance(value, Fields):
        return Field(value._alias, None if value._path else value._root, value._path, str, big=False)
    if isinstance(value, _Entry):
        return Condition("CAST({} as text)", value.whole(), sql_type=sa.Text())
    return value if isinstance(value, Field) else value.whole()


def item_of(value: Items) -> Any:  # noqa: ANN401
    """Stands for any item of a list, in a condition that is not about SQL."""
    return _member("item", None, (), get_args(value.annotation)[0])


def root_of(value: object) -> tuple[str, type[BaseModel]] | None:
    """The alias and the class, if this stands for a whole document."""
    if isinstance(value, Fields) and value._root is not None and not value._path:
        return value._alias, value._root
    return None


def alias_of(value: Field | Fields | Items | Entries | Cases) -> str:
    return value._alias


def _default_within(info: FieldInfo, names: Iterable[str]) -> object:
    return reduce(getattr, names, info.get_default(call_default_factory=True))


@cache
def _defaults(path: _Path) -> tuple[Callable[[], object], ...]:
    """What a value can be in a loaded document whose JSON lacks it, or something that it is in."""
    found: list[Callable[[], object]] = []
    for position, step in enumerate(path):
        info = step.model.model_fields.get(str(step.key)) if step.model else None
        if info is None or may_be_none(info.annotation):
            return ()  # Null is a value as well, or there is no telling.
        if not info.is_required() and not info.default_factory_takes_validated_data:
            found.append(partial(_default_within, info, [str(inner.key) for inner in path[position + 1 :]]))
    return tuple(found)


def default_of(value: Field | Fields | Items | Entries | Cases) -> object:
    """What this is in a loaded document whose JSON lacks it: the default of the model, or `None` if that is unclear."""
    first, *others = [default() for default in _defaults(value._path)] or [None]
    return first if all(other == first for other in others) else None


def owner_of(value: Field | Fields | Items | Entries | Cases) -> type[BaseModel] | None:
    """The class that has the field with which the path to this value begins."""
    return value._path[0].model if value._path else None


def annotation_of(value: Fields | Items | Entries | Cases) -> Any:  # noqa: ANN401
    if isinstance(value, Fields):
        return value._model
    return value.declared if isinstance(value, Items | Entries) else value.annotation


def _member(
    alias: str,
    root: type[BaseModel] | None,
    path: _Path,
    annotation: Any,  # noqa: ANN401
    metadata: Iterable[Any] = (),
) -> Field | Items | Entries | Fields | Cases:
    python_type, big = unwrap(annotation, metadata)
    origin, args = get_origin(python_type), get_args(python_type)
    if isinstance(python_type, type) and issubclass(python_type, BaseModel):
        return Fields(alias, root, path, python_type)
    if origin in (list, tuple, set, frozenset) and args:
        return Items(alias, path, python_type, annotation)
    if origin is dict:
        return Entries(alias, path, python_type, annotation)
    if origin in (Union, UnionType):
        return Cases(alias, root, path, python_type)
    is_moment = isinstance(python_type, type) and issubclass(python_type, date | time)
    return (Moment if is_moment else Field)(
        alias, root, path, python_type, big=big, value_type=value_type_of(annotation)
    )
