"""Queries for documents."""

import json
from collections import defaultdict
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Sequence
from contextlib import aclosing
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Literal, NamedTuple, Self, cast, get_args, override
from uuid import UUID, uuid4

import sqlalchemy as sa
from psycopg import sql
from psycopg.rows import scalar_row, tuple_row
from pydantic import BaseModel
from sqlalchemy.dialects.postgresql import JSONB, distinct_on
from sqlalchemy.sql import functions, operators
from sqlalchemy.sql.compiler import SQLCompiler

from pymarten.connection import SessionConnection
from pymarten.documents.expressions import (
    DOCUMENT,
    Cases,
    Condition,
    Contents,
    Criterion,
    Entries,
    Field,
    Fields,
    Items,
    Joined,
    Predicate,
    RecordSource,
    alias_of,
    annotation_of,
    checked,
    default_of,
    owner_of,
    root_of,
    whole,
)
from pymarten.documents.indexes import VectorDistance
from pymarten.documents.mapping import BINARY_COLUMN, DocumentMapping, may_be_none, plain
from pymarten.documents.paging import CursorPage, SeekOrder
from pymarten.documents.search import TextMatch
from pymarten.documents.storage import DocumentId, DocumentStorage
from pymarten.documents.table import DocumentTable
from pymarten.documents.tracking import Tracker
from pymarten.documents.vectors import HybridMatch, VectorMatch, distance_to, fuse, scan_settings
from pymarten.errors import ConfigurationError, MultipleDocumentsError, NoDocumentError
from pymarten.metadata import Metadata
from pymarten.naming import json_name
from pymarten.options import UnnamedTenant
from pymarten.retries import repeatable

type Selection = sa.ColumnElement[Any] | Fields | Items | Entries | Cases


class Command(NamedTuple):
    """A statement for psycopg."""

    sql: str
    """With a placeholder such as ``%(id_1)s`` for each value."""
    parameters: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Page[T]:
    """Part of the results of a query."""

    items: list[T]
    number: int
    """Which page this is, starting at 1."""
    size: int
    total: int
    """How many results there are on all pages together."""

    @property
    def page_count(self) -> int:
        return -(-self.total // self.size)

    @property
    def has_previous(self) -> bool:
        return self.number > 1

    @property
    def has_next(self) -> bool:
        return self.number < self.page_count

    @property
    def first(self) -> int:
        """Which of all results is the first on this page, starting at 1. Without any items, this is 0."""
        return (self.number - 1) * self.size + 1 if self.items else 0

    @property
    def last(self) -> int:
        """Which of all results is the last on this page."""
        return (self.number - 1) * self.size + len(self.items) if self.items else 0


@dataclass(frozen=True, slots=True)
class TenantScope:
    """Whose data a session reads that is not for one tenant."""

    tenants: tuple[str, ...] | None = None
    """All of them without this."""


def only_one[T](found: Sequence[T], kind: str, identity: object) -> T | None:
    """What was found by an id. Only sessions for several tenants can find more, and must not mix them up."""
    if len(found) > 1:
        raise ConfigurationError(
            f"several tenants have a {kind} with the id {identity!r}; use a query, load_many() or session.for_tenant()"
        )
    return found[0] if found else None


@dataclass(frozen=True, slots=True)
class Reader:
    """What a query needs from its session."""

    storage: DocumentStorage
    connection: SessionConnection
    tenant_id: str
    loaded: Callable[[BaseModel], None] = lambda _: None
    """Told about every document."""
    scope: TenantScope | None = None
    """For a session that is not for one tenant."""
    tracker: Tracker | None = None
    """What the session knows already."""

    @property
    def reads_with(self) -> SessionConnection:
        return self.connection

    def require_one_tenant(self) -> None:
        if self.scope is not None:
            raise ConfigurationError(
                "this session is for several tenants, and can only load and query; use session.for_tenant() for this"
            )

    def read[T: BaseModel](self, table: DocumentTable[T], row: tuple[Any, ...]) -> T:
        document = self.storage.read(table, row)
        if self.tracker is not None:
            return self.tracker.loaded(document, self.loaded)
        self.loaded(document)
        return document

    def of_tenants(self, tenants: tuple[str, ...] | None) -> Reader:
        """For a query about these tenants, or about all."""
        connection = self.connection.for_tenants(tenants, self.storage.registry.tenant_settings)
        return self if connection is self.connection else replace(self, connection=connection)

    @property
    def untracked(self) -> Reader:
        """For what must come from the database, or belongs to another tenant."""
        return replace(self, tracker=None)

    async def table[T: BaseModel](self, model: type[T]) -> DocumentTable[T]:
        table = await self.storage.table(model)
        if self.scope is None:
            check_tenant(table.mapping, self.tenant_id)
        return table

    async def table_of_tenant[T: BaseModel](self, model: type[T]) -> DocumentTable[T]:
        table = await self.table(model)
        if table.mapping.conjoined:
            self.require_one_tenant()
        return table

    @repeatable
    async def load[T: BaseModel](self, model: type[T], ids: Sequence[DocumentId], *, across: bool = False) -> list[T]:
        """The documents with these ids, in no particular order.

        With `across`, a session for several tenants finds those of each. They can have the same id.
        """
        table = await (self.table(model) if across else self.table_of_tenant(model))
        known, ids = self.tracker.find(table.mapping, ids) if self.tracker else ([], ids)
        if not ids:
            return known
        async with self.connection(single=True) as connection, connection.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(*self._loading(table, ids))
            return [*known, *(self.read(table, row) for row in await cursor.fetchall())]

    @repeatable
    async def load_json(self, model: type[BaseModel], document_id: DocumentId) -> str | None:
        table = await self.table(model)
        async with self.connection(single=True) as connection, connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(*self._loading(table, [document_id]))
            return only_one(await cursor.fetchall(), model.__name__, document_id)

    def _loading(self, table: DocumentTable[Any], ids: Sequence[DocumentId]) -> tuple[sql.SQL, dict[str, Any]]:
        if self.scope is None:
            return table.load, {"ids": ids, "tenant": self.tenant_id}
        if self.scope.tenants is None:
            return table.load_of_all, {"ids": ids}
        return table.load_of_some, {"ids": ids, "tenants": list(self.scope.tenants)}

    @repeatable
    async def find_deleted(self, model: type[BaseModel], ids: Sequence[DocumentId]) -> set[DocumentId]:
        """Which of these documents are soft-deleted."""
        table = await self.table_of_tenant(model)
        query = sql.SQL("select id from {} where id = any(%(ids)s) and mt_deleted{}").format(
            sql.Identifier(table.schema, table.mapping.table),
            sql.SQL(" and tenant_id = %(tenant)s" if table.mapping.conjoined else ""),
        )
        async with self.connection(single=True) as connection, connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, {"ids": list(ids), "tenant": self.tenant_id})
            return set(await cursor.fetchall())

    @repeatable
    async def exists(self, model: type[BaseModel], document_id: DocumentId) -> bool:
        load, values = self._loading(await self.table(model), [document_id])
        async with self.connection(single=True) as connection, connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(sql.SQL("select exists({})").format(load), values)
            return bool(await cursor.fetchone())

    def compile(self, statement: sa.ClauseElement, contents: Contents) -> tuple[sql.SQL, dict[str, Any]]:
        """The SQL and parameters for psycopg."""
        dialect = self.storage.dialect
        compiled = statement.compile(dialect=dialect, compile_kwargs={"contents": contents})
        if isinstance(compiled, SQLCompiler) and compiled.post_compile_params:
            # Lists of `in_`, for anything that is not a field, become as many parameters as they have items.
            state = compiled.construct_expanded_state()
            found = {name: state.processors.get(name, _as_is)(value) for name, value in state.parameters.items()}
            return sql.SQL(state.statement), found
        values = dict(compiled.params)
        for bind, name in getattr(compiled, "bind_names", {}).items():
            if process := bind.type.dialect_impl(dialect).bind_processor(dialect):
                values[name] = process(values[name])
        return sql.SQL(compiled.string), values  # every value is a parameter

    @repeatable
    async def fetch(
        self, statement: sa.ClauseElement, contents: Contents, settings: sa.ClauseElement | None = None
    ) -> list[tuple[Any, ...]]:
        query, values = self.compile(statement, contents)
        async with (
            self.connection(single=settings is None) as connection,
            connection.cursor(row_factory=tuple_row) as cursor,
        ):
            if settings is not None:
                await cursor.execute(*self.compile(settings, contents))
            await cursor.execute(query, values)
            return await cursor.fetchall()

    async def stream(
        self, statement: sa.ClauseElement, contents: Contents, settings: sa.ClauseElement | None, size: int
    ) -> AsyncGenerator[list[tuple[Any, ...]]]:
        """Like `fetch`, but this many rows at a time."""
        if self.connection.is_batching:
            raise ConfigurationError("a batch cannot contain a stream")
        query, values = self.compile(statement, contents)
        async with self.connection() as connection:
            if settings is not None:
                await connection.execute(*self.compile(settings, contents))
            async with connection.cursor(f"marten_{uuid4().hex}", row_factory=tuple_row) as cursor:
                await cursor.execute(query, values)
                while rows := await cursor.fetchmany(size):
                    yield rows

    async def explain(
        self, statement: sa.ClauseElement, contents: Contents, settings: sa.ClauseElement | None, options: str
    ) -> str:
        query, values = self.compile(statement, contents)
        async with self.connection() as connection, connection.cursor(row_factory=scalar_row) as cursor:
            if settings is not None:
                await cursor.execute(*self.compile(settings, contents))
            await cursor.execute(sql.SQL("explain ({}) {}").format(sql.SQL(options), query), values)
            return "\n".join(await cursor.fetchall())


def check_tenant(mapping: DocumentMapping[Any], tenant_id: str) -> None:
    """Refuse a session that was asked for without a tenant. `DEFAULT_TENANT` has to be named, too."""
    if mapping.conjoined and isinstance(tenant_id, UnnamedTenant):
        raise ConfigurationError(f"{mapping.model.__name__} is multi-tenant, so the session needs a tenant")


_COLUMN_TYPES: dict[str, sa.types.TypeEngine[Any]] = {
    "tenant_id": sa.String(),
    "data": JSONB(),
    "mt_last_modified": sa.DateTime(timezone=True),
    "mt_doc_type": sa.String(),
    "mt_deleted": sa.Boolean(),
    "mt_deleted_at": sa.DateTime(timezone=True),
    "mt_created_at": sa.DateTime(timezone=True),
    "mt_dotnet_type": sa.String(),
    "headers": JSONB(),
    BINARY_COLUMN: sa.LargeBinary(),
}


def table_clause(mapping: DocumentMapping[Any], schema: str, alias: str = DOCUMENT) -> sa.Alias:
    """The table of a document type, under the alias that Marten gives it."""
    names = (
        *("tenant_id", "id", "data", "mt_last_modified", "mt_version", "mt_doc_type", "mt_deleted", "mt_deleted_at"),
        *("correlation_id", "causation_id", "last_modified_by", "mt_created_at", "mt_dotnet_type", "headers"),
        BINARY_COLUMN,
    )
    columns = [sa.column(name, _COLUMN_TYPES.get(name)) for name in names]
    return cast("sa.Alias", sa.alias(sa.table(mapping.table, *columns, schema=schema), name=alias))


type _Filter = Callable[[sa.FromClause | _Row], sa.ColumnElement[bool]]


@dataclass(frozen=True, slots=True)
class Source:
    """Where a query gets its results."""

    table: sa.FromClause
    contents: Contents
    columns: Sequence[sa.ColumnElement[Any]]
    read: Callable[[tuple[Any, ...]], Any]
    """Makes a result of the values of these columns."""
    clauses: Sequence[Predicate]
    """Conditions that come before those of the user, such as the one that keeps tenants apart."""
    joins: Sequence[_JoinedTable | _JoinedRecords | _JoinedItems] = ()
    row: _Row | None = None
    """The columns, if the table does not know them."""
    position: str | None = None
    """What tells the order of the rows, if they are a page of another query."""
    seen: defaultdict[int, set[object]] = field(default_factory=lambda: defaultdict(set))
    """For each `include`, the values whose documents have been read."""


@dataclass(frozen=True, slots=True)
class _Include:
    model: type[BaseModel]
    into: list[Any] | dict[Any, Any]
    on: Field | Items
    key: Field
    conditions: tuple[Predicate, ...]


class _Row:
    """The columns of a table by name, without making a statement select from that table."""

    def __init__(self, alias: str) -> None:
        self._alias = alias

    @property
    def c(self) -> Self:
        return self

    def __getattr__(self, name: str) -> sa.ColumnElement[Any]:
        return sa.literal_column(f"{self._alias}.{name}", _COLUMN_TYPES.get(name))


@dataclass(frozen=True, slots=True)
class _Join:
    model: type
    alias: str
    conditions: tuple[Predicate, ...]
    outer: bool
    named: bool
    """Whether the user chose the alias."""
    query: RecordQuery[Any] | None = None
    """What finds the events or streams that are joined, if these are no documents."""


@dataclass(frozen=True, slots=True)
class _ItemJoin:
    items: Items
    alias: str
    conditions: tuple[Predicate, ...]
    outer: bool
    named = True


@dataclass(frozen=True, slots=True)
class _JoinedTable:
    join: _Join
    clause: sa.FromClause
    table: DocumentTable[Any]
    clauses: Sequence[Predicate]


@dataclass(frozen=True, slots=True)
class Counterpart:
    """Events or streams, for a join."""

    clause: sa.FromClause
    contents: RecordSource
    clauses: list[Predicate]
    by_tenant: bool
    """Whether they have to be of the same tenant."""


@dataclass(frozen=True, slots=True)
class _JoinedRecords:
    join: _Join
    clause: sa.FromClause
    contents: RecordSource
    clauses: Sequence[Predicate]


@dataclass(frozen=True, slots=True)
class _JoinedItems:
    join: _ItemJoin
    clause: sa.FromClause
    clauses: Sequence[Predicate] = ()


class BaseQuery[T]:
    """What all queries have in common. Each method returns a new query, until one runs it."""

    def __init__(self, reader: Reader, model: type) -> None:
        self._reader = reader
        self._model = model
        self._conditions: tuple[Predicate, ...] = ()
        self._filters: tuple[_Filter, ...] = ()
        self._order: tuple[sa.ColumnElement[Any], ...] = ()
        self._limit: int | None = None
        self._offset: int | None = None
        self._selection: tuple[Selection, ...] = ()
        self._factory: tuple[Callable[..., Any], tuple[str, ...]] | None = None
        self._distinct = False
        self._distinct_on: tuple[sa.ColumnElement[Any], ...] = ()
        self._groups: tuple[sa.ColumnElement[Any], ...] = ()
        self._having: tuple[Predicate, ...] = ()
        self._backwards = False
        self._tenants = (reader.tenant_id,) if reader.scope is None else reader.scope.tenants
        self._settings: sa.ClauseElement | None = None
        """What to do in the same transaction before the query."""
        self._as_json = False

    def _with(self, **changes: object) -> Self:
        query = object.__new__(type(self))
        query.__dict__.update({**self.__dict__, **changes})
        return query

    # Which documents

    def where(self, *conditions: Criterion) -> Self:
        """Only documents that meet all of these conditions, and those of earlier calls."""
        self._require_unpaged("where")
        return self._with(_conditions=(*self._conditions, *checked(conditions)))

    @property
    def tenants(self) -> tuple[str, ...] | None:
        """Those that this is about, or `None` for all."""
        return self._tenants

    def for_tenants(self, *tenants: str) -> Self:
        """Look at these tenants instead of the session's."""
        self._require_tenants()
        correct = self._reader.storage.options.tenant_id_style.correct
        return self._with(_tenants=tuple(map(correct, tenants)))

    def for_all_tenants(self) -> Self:
        """Look at every tenant."""
        self._require_tenants()
        return self._with(_tenants=None)

    # What to return

    def order_by(self, *order: object) -> Self:
        """Sort by these fields, after those of earlier calls. Use ``desc(o.total)`` for the opposite order."""
        self._require_unpaged("order_by")
        if any(isinstance(each, Cases) for each in order):
            raise ConfigurationError("a field that has one of several types has no order; use as_type() to sort by one")
        return self._with(_order=(*self._order, *order))

    def limit(self, count: int) -> Self:
        return self._with(_limit=count)

    def offset(self, count: int) -> Self:
        return self._with(_offset=count)

    def select(self, *values: object) -> BaseQuery[Any]:
        """Return these values instead of whole results: tuples, or bare values if there is only one."""
        if not values:
            raise ConfigurationError("select() needs at least one value")
        query: BaseQuery[Any] = self._with(_selection=values, _factory=None)
        return query

    def select_as[R](self, factory: Callable[..., R], **values: object) -> BaseQuery[R]:
        """Call something, such as a class, with these values for each result, and return what it makes::

        query.select_as(Summary, name=o.customer.name, total=o.total)
        """
        return self.select(*values.values())._with(_factory=(factory, tuple(values)))

    def distinct(self) -> Self:
        """Leave out duplicates of the selected values."""
        if not self._selection:
            raise ConfigurationError("call select() before distinct()")
        self._require_unpaged("distinct")
        return self._with(_distinct=True)

    def distinct_on(self, *keys: object) -> Self:
        """Only one result for each combination of these values: the first one, according to `order_by`.

        The results are sorted by these values before anything else.
        """
        if not keys:
            raise ConfigurationError("distinct_on() needs at least one value")
        self._require_unpaged("distinct_on")
        return self._with(_distinct_on=keys)

    def group_by(self, *keys: object) -> Self:
        """Combine all documents that have the same values here. Then select these values and SQL functions::

            session.query(Order).group_by(o.status).select(o.status, func.count(), func.sum(o.total))

        `func` is that of SQLAlchemy.
        """
        if not keys:
            raise ConfigurationError("group_by() needs at least one value")
        self._require_unpaged("group_by")
        return self._with(_groups=(*self._groups, *keys))

    def having(self, *conditions: Criterion) -> Self:
        """Only groups that meet all of these conditions, such as ``func.count() > 1``."""
        if not self._groups:
            raise ConfigurationError("call group_by() before having()")
        return self._with(_having=(*self._having, *checked(conditions)))

    # Running it

    async def to_list(self) -> list[T]:
        """Every result."""
        source = await self._open()
        statement = self._ordered()._statement(source, self._columns(source))
        rows = await self._reader.of_tenants(self._tenants).fetch(statement, source.contents, self._settings)
        return await self._read_all(source, rows)

    async def stream(self, batch_size: int = 1000) -> AsyncGenerator[T]:
        """Every result, while more are still being read, so that not all of them have to be in memory::

            async for order in session.query(Order).stream():
                ...

        This uses a connection until the loop ends. If you leave it early, wrap the stream in `contextlib.aclosing`, or
        the connection is only free once Python has cleaned up.
        """
        source = await self._open()
        statement = self._ordered()._statement(source, self._columns(source))
        reader = self._reader.of_tenants(self._tenants)
        async with aclosing(reader.stream(statement, source.contents, self._settings, batch_size)) as batches:
            async for rows in batches:
                for result in await self._read_all(source, rows):
                    yield result

    async def to_page(self, number: int, size: int) -> Page[T]:
        """One page of the results, starting at 1, and the number of results in total."""
        if number < 1 or size < 1:
            raise ValueError("the page number and size start at 1")
        if self._is_paged:
            raise ConfigurationError("to_page() replaces limit() and offset()")
        items = await self.limit(size).offset((number - 1) * size).to_list()
        # The first page often holds everything, which saves counting.
        complete = number == 1 and len(items) < size
        return Page(items, number, size, total=len(items) if complete else await self.count())

    async def first(self) -> T | None:
        """The first result, or `None` if there is none."""
        results: list[T] = await self._at_most(1)
        return results[0] if results else None

    async def last(self) -> T | None:
        """The last result, or `None` if there is none. The query needs an order."""
        query = self._ordered()
        if query._is_paged or query._distinct_on:
            query = query._of_page()
        elif not query._order:
            raise ConfigurationError("last() needs an order; call order_by()")
        return await query._with(_backwards=True).first()

    async def one(self) -> T:
        """The only result. Fails if there is none, or more than one."""
        results: list[T] = await self._at_most(2)
        if not results:
            raise NoDocumentError(self._model)
        if len(results) > 1:
            raise MultipleDocumentsError(self._model)
        return results[0]

    async def one_or_none(self) -> T | None:
        """The only result, or `None` if there is none. Fails if there is more than one."""
        results: list[T] = await self._at_most(2)
        if len(results) > 1:
            raise MultipleDocumentsError(self._model)
        return results[0] if results else None

    async def count(self) -> int:
        """How many results there are."""
        count: int = await self._aggregate(None, sa.func.count())
        return count

    async def exists(self) -> bool:
        """Whether there is any result."""
        source = await self._open()
        return bool(
            await self._reader.of_tenants(self._tenants).fetch(self._whether_any(source), source.contents),
        )

    async def sum(self, value: Any) -> Any:  # noqa: ANN401
        """The sum of a value, which is 0 if there are no results."""
        total = await self._aggregate(value, sa.func.sum(sa.column("value")))
        if total is None:
            return timedelta() if isinstance(value.type, sa.Interval) else 0
        return total

    async def min(self, value: Any) -> Any:  # noqa: ANN401
        """The lowest value, or `None` if there is none."""
        return await self._aggregate(value, sa.func.min(sa.column("value")))

    async def max(self, value: Any) -> Any:  # noqa: ANN401
        """The highest value, or `None` if there is none."""
        return await self._aggregate(value, sa.func.max(sa.column("value")))

    async def average(self, value: Any) -> Decimal | float | None:  # noqa: ANN401
        """The average of a value, or `None` if there is none."""
        result: Decimal | float | None = await self._aggregate(value, sa.func.avg(sa.column("value")))
        return result

    async def to_command(self, method: Literal["to_list", "first", "count", "exists"] = "to_list") -> Command:
        """What `to_list` or another method runs, to look at, or to run it in another way::

        sql, parameters = await query.to_command()
        await connection.execute(sql, parameters)
        """
        source = await self._open()
        match method:
            case "to_list":
                query = self._ordered()
                statement = query._statement(source, query._columns(source))
            case "first":
                query = self._up_to(1)._ordered()
                statement = query._statement(source, query._columns(source))
            case "count":
                statement = self._aggregation(source, None, sa.func.count())
            case "exists":
                statement = self._whether_any(source)
        sql, values = self._reader.compile(statement, source.contents)
        return Command(sql.as_string(), values)

    async def explain(self, *, analyze: bool = False) -> str:
        """How PostgreSQL finds what `to_list` returns. With `analyze`, it does so, and tells what that took."""
        source = await self._open()
        statement = self._ordered()._statement(source, self._columns(source))
        options = "analyze, buffers" if analyze else "costs"
        return await self._reader.of_tenants(self._tenants).explain(statement, source.contents, self._settings, options)

    # How it works

    @property
    def _is_paged(self) -> bool:
        return self._limit is not None or self._offset is not None

    def _require_unpaged(self, method: str) -> None:
        if self._is_paged:
            raise ConfigurationError(
                f"call {method}() before limit() and offset(), or from_self() in between to use it on the page"
            )

    def _of_page(self) -> Self:
        """A query for what this one finds, that can be changed further."""
        raise ConfigurationError("this cannot be used after limit() and offset()")

    def _filter(self, condition: _Filter) -> Self:
        self._require_unpaged("this")
        return self._with(_filters=(*self._filters, condition))

    async def _open(self) -> Source:
        """Make sure that what the query reads exists, and describe it."""
        raise NotImplementedError

    def _require_tenants(self) -> None:
        raise NotImplementedError

    def _ordered(self) -> Self:
        """This query with an order, if results of its kind have a natural one."""
        return self

    @property
    def _document_reader(self) -> Reader:
        """Documents of other tenants can have the same ids."""
        return self._reader if self._tenants == (self._reader.tenant_id,) else self._reader.untracked

    def _tenant_clauses(self, table: sa.FromClause) -> list[Predicate]:
        if self._tenants is None:
            return []
        return [table.c.tenant_id == sa.any_(sa.literal(list(self._tenants), sa.ARRAY(sa.String())))]

    def _statement(self, source: Source, columns: Sequence[sa.ColumnElement[Any]]) -> sa.Select[Any]:
        tables: sa.FromClause = source.table
        for joined in source.joins:
            on = sa.and_(sa.true(), *joined.join.conditions, *joined.clauses)
            tables = tables.join(joined.clause, on, isouter=joined.join.outer)
        statement = sa.select(*columns).select_from(tables)
        row = source.table if source.row is None else source.row
        if clauses := [*source.clauses, *(condition(row) for condition in self._filters), *self._conditions]:
            statement = statement.where(*clauses)
        if self._distinct:
            statement = statement.distinct()
        if self._groups:
            statement = statement.group_by(*self._groups).having(sa.and_(sa.true(), *self._having))
        order = self._full_order(source)
        if self._distinct_on:
            statement = statement.ext(distinct_on(*self._distinct_on))
        if self._backwards:
            order = [_reversed(value) for value in order]
        return statement.order_by(*order).limit(self._limit).offset(self._offset)

    def _full_order(self, source: Source) -> list[sa.ColumnElement[Any]]:
        order = [*self._distinct_on, *self._order]
        if self._distinct or self._groups:
            return order
        items = [joined.join.alias for joined in source.joins if isinstance(joined, _JoinedItems)]
        if source.position:
            order.append(sa.literal_column(f"{DOCUMENT}.{source.position}"))
        elif order and items:
            order.append(sa.literal_column(f"{DOCUMENT}.id"))
        if order:
            # Items stay in the order of their list.
            order += [sa.literal_column(f"{alias}.position") for alias in items]
        return order

    def _columns(self, source: Source) -> Sequence[sa.ColumnElement[Any]]:
        if self._selection:
            return [column for value in self._selection for column in self._parts(source, value)[0]]
        if self._groups:
            raise ConfigurationError("call select() after group_by(), because groups are not documents")
        return [sa.literal_column(f"{DOCUMENT}.data::text")] if self._as_json else source.columns

    def _parts(
        self, source: Source, value: Selection
    ) -> tuple[Sequence[sa.ColumnElement[Any]], Callable[[tuple[Any, ...]], Any]]:
        """The columns that a selected value needs, and what makes the value of them."""
        if root := root_of(value):
            for joined in source.joins:
                if isinstance(joined, _JoinedTable) and root == (
                    joined.join.alias if joined.join.named else DOCUMENT,
                    joined.join.model,
                ):
                    return _document(self._document_reader, joined.table, joined.join.alias)
            if root == (DOCUMENT, self._model) and not isinstance(source.contents, RecordSource):
                return source.columns, source.read
        column = whole(value) if isinstance(value, Fields | Items | Entries | Cases) else value
        return [column], lambda row: self._convert(value, row[0])

    def _read(self, source: Source, row: tuple[Any, ...]) -> Any:  # noqa: ANN401
        if not self._selection:
            return row[0] if self._as_json else source.read(row)
        values, position = [], 0
        for value in self._selection:
            columns, read = self._parts(source, value)
            values.append(read(row[position : position + len(columns)]))
            position += len(columns)
        if self._as_json:
            return self._write_json(values)
        if self._factory:
            factory, names = self._factory
            return factory(**dict(zip(names, values, strict=True)))
        return values[0] if len(values) == 1 else tuple(values)

    def _write_json(self, values: list[Any]) -> str:
        serializer = self._reader.storage.serializer
        if self._factory:
            casing = self._reader.storage.options.json.casing
            names = (json_name(name, casing) for name in self._factory[1])
            return serializer.dumps(dict(zip(names, values, strict=True)))
        return serializer.dumps(values[0] if len(values) == 1 else values)

    def _convert(self, selected: Selection, value: Any) -> Any:  # noqa: ANN401
        if value is None:
            return self._absent(selected)
        serializer = self._reader.storage.serializer
        if isinstance(selected, Fields | Items | Entries | Cases):
            return serializer.load_value(annotation_of(selected), value)
        if isinstance(selected, sa.Label):
            return self._convert(selected.element, value)
        if isinstance(selected, Field):
            return serializer.read_column(selected.declared, value)
        function = selected.func if isinstance(selected, sa.FunctionFilter) else selected
        if isinstance(function, functions.coalesce):
            return next((self._convert(each, value) for each in function.clauses if isinstance(each, Field)), value)
        if isinstance(function, functions.min | functions.max | functions.sum):
            [argument] = function.clauses
            if isinstance(argument, Field) and not isinstance(function, functions.sum):
                return self._convert(argument, value)
            if isinstance(argument, Field) and argument.annotation is int:
                return int(value)  # PostgreSQL adds bigints up to a decimal.
        return value

    def _absent(self, selected: Selection) -> Any:  # noqa: ANN401
        """What to return for null: what the loaded document would have, if its JSON lacks the field."""
        if isinstance(selected, sa.Label):
            return self._absent(selected.element)
        # Groups and distinct values must not look like others.
        if self._groups or self._distinct or not isinstance(selected, Field | Fields | Items | Entries | Cases):
            return None
        owner = owner_of(selected)
        return default_of(selected) if owner and self._always_has(alias_of(selected), owner) else None

    def _always_has(self, alias: str, owner: type[BaseModel]) -> bool:
        """Whether there is an object of this class in every row."""
        return alias == DOCUMENT and issubclass(self._model, owner)

    async def _read_all(self, source: Source, rows: Sequence[tuple[Any, ...]]) -> list[Any]:
        return [self._read(source, row) for row in rows]

    def _up_to(self, count: int) -> Self:
        return self.limit(count if self._limit is None else min(count, self._limit))

    async def _at_most(self, count: int) -> list[Any]:
        return await self._up_to(count).to_list()

    def _whether_any(self, source: Source) -> sa.Select[Any]:
        """Returns a row if there is any result."""
        # A page of distinct values depends on the values.
        return self._up_to(1)._statement(source, self._columns(source) if self._distinct else [sa.true()])

    async def _aggregate(self, value: sa.ColumnElement[Any] | None, function: sa.ColumnElement[Any]) -> Any:  # noqa: ANN401
        """Apply a function to the results, after any limit and offset."""
        source = await self._open()
        [[result]] = await self._reader.of_tenants(self._tenants).fetch(
            self._aggregation(source, value, function), source.contents
        )
        if value is not None and isinstance(value, Field) and result is not None:
            return self._convert(value, result)
        return result

    def _aggregation(
        self, source: Source, value: sa.ColumnElement[Any] | None, function: sa.ColumnElement[Any]
    ) -> sa.Select[Any]:
        # The order only matters if it decides which results there are.
        query = self._ordered() if self._is_paged or self._distinct_on else self._with(_order=())
        if value is not None:
            columns: list[sa.ColumnElement[Any]] = [value.label("value")]
        elif self._distinct:
            columns = [column.label(f"value{i}") for i, column in enumerate(self._columns(source))]
        else:
            columns = [sa.literal_column("1").label("value")]
        return sa.select(function).select_from(query._statement(source, columns).subquery("results"))


class RecordQuery[T](BaseQuery[T]):
    """A query for events or streams, which documents can be joined with."""

    async def as_counterpart(self, alias: str, tenants: tuple[str, ...] | None, *, by_tenant: bool) -> Counterpart:
        """What this finds, for a join with documents. If they have tenants, these are the ones to look at."""
        raise NotImplementedError


class Query[T](BaseQuery[T]):
    """A query for documents, or for values taken from them::

    await session.query(Order).where(o.total > 100).order_by(desc(o.placed_at)).limit(10).to_list()
    """

    def __init__(self, reader: Reader, model: type[BaseModel]) -> None:
        super().__init__(reader, model)
        self._deleted: bool | None = False
        self._joins: tuple[_Join | _ItemJoin, ...] = ()
        self._base: Query[Any] | None = None
        self._includes: tuple[_Include, ...] = ()
        self._wait: Callable[[Sequence[str] | None], Awaitable[None]] | None = None
        """What has to happen each time, before the query looks at documents of these tenants."""

    def after(self, wait: Callable[[Sequence[str] | None], Awaitable[None]]) -> Self:
        """This query, but something else happens first, each time it runs."""
        return self._with(_wait=wait)

    def from_self(self) -> Self:
        """Treat what this query finds as all there is, so that later calls apply to that::

            latest = session.query(Order).order_by(desc(o.placed_at)).limit(10).from_self()
            await latest.where(o.total > 100).order_by(o.total).to_list()

        The results keep their order, unless you give them another one.
        """
        if self._joins or self._distinct or self._groups:
            raise ConfigurationError("call from_self() before join(), group_by() and distinct()")
        query = Query[Any](self._reader, self._model)
        base = self._with(_selection=(), _factory=None, _includes=())
        # _joined() still needs the tenants.
        return cast(
            "Self",
            query._with(
                _base=base,
                _selection=self._selection,
                _factory=self._factory,
                _tenants=self._tenants,
                _includes=self._includes,
            ),
        )

    @override
    def _of_page(self) -> Self:
        return self.from_self()

    def json(self) -> JsonResults:
        """The results as JSON text. Whole documents are returned as they are stored, without making objects of them::

        await session.query(Order).where(o.total > 100).json().to_text()
        """
        return JsonResults(cast("Query[str]", self._with(_as_json=True)))

    async def page_after(self, cursor: str | None, size: int) -> CursorPage[T]:
        """The results after those of another page, or the first ones without a cursor::

            query = session.query(Order).order_by(desc(o.placed_at), o.id)
            page = await query.page_after(None, size=50)
            page = await query.page_after(page.next_cursor, size=50)

        The order has to end with the id. Unlike `to_page`, this does not have to read all that comes before, and
        nothing is repeated or left out if documents are added meanwhile. A cursor that does not fit is a `ValueError`.
        """
        if size < 1:
            raise ValueError("a page needs a size of at least 1")
        self._require_unpaged("page_after")
        if self._joins or self._distinct or self._distinct_on or self._groups:
            raise ConfigurationError("page_after() cannot be used with join(), group_by() or distinct()")
        if self._mapping.conjoined and (self._tenants is None or len(self._tenants) != 1):
            raise ConfigurationError("page_after() looks at one tenant only, because two can have the same ids")
        order, serializer = SeekOrder(self._order, self._mapping.id_field), self._reader.storage.serializer
        source = await self._open()
        columns = [*self._columns(source), *order.columns]
        parts: Sequence[Predicate | None] = [None]
        if cursor is not None:
            parts = order.parts_after(order.read(cursor, serializer))
        rows: list[tuple[Any, ...]] = []
        for part in parts:
            if (missing := size + 1 - len(rows)) > 0:
                query = (self if part is None else self.where(part)).limit(missing)
                statement = query._statement(source, columns)
                rows += await self._reader.of_tenants(self._tenants).fetch(statement, source.contents)
        width, has_more = len(order.columns), len(rows) > size
        rows = rows[:size]
        return CursorPage(
            items=await self._read_all(source, [row[:-width] for row in rows]),
            next_cursor=order.write(rows[-1][-width:], serializer) if has_more else None,
        )

    def join(self, other: object, *on: Criterion) -> Self:
        """Combine each document with every document of another type for which all of these conditions are met::

            session.query(Customer).join(Order, o.customer_id == c.id).select(c, o)

        To join a type with itself, or twice, give its fields an alias: ``parent = fields(Item, alias="parent")``, and
        ``join(parent, parent.id == i.parent_id)``.

        This also combines each document with the items of a list in it, without a need for conditions. See `each`.

        And it combines documents with what a query of the event store finds, of which select the fields::

            e, shipped = fields(Event), session.events.query_raw_event_data_only(OrderShipped)
            session.query(Order).join(shipped, e.stream_id == o.id).select(o, fields(OrderShipped).carrier)
        """
        return self._joining(other, on, outer=False)

    def outer_join(self, other: object, *on: Criterion) -> Self:
        """Like `join`, but keep documents without a counterpart. The fields of the counterpart are `None` then."""
        return self._joining(other, on, outer=True)

    @override
    def _always_has(self, alias: str, owner: type[BaseModel]) -> bool:
        for join in self._joins:
            if isinstance(join, _ItemJoin):
                if alias == join.alias:
                    return not join.outer and not may_be_none(get_args(join.items.annotation)[0])
            elif alias == (join.alias if join.named else DOCUMENT) and issubclass(join.model, owner):
                return not join.outer
        return super()._always_has(alias, owner)

    def _joining(self, other: object, on: tuple[Criterion, ...], *, outer: bool) -> Self:
        self._require_unpaged("join")
        on = checked(on)
        items = other._source if isinstance(other, Field | Fields | Items | Entries | Cases) else None
        if items is not None:
            alias = alias_of(cast("Field | Fields | Items | Entries | Cases", other))
            if alias in {join.alias for join in self._joins}:
                raise ConfigurationError(
                    "this list is in the query already; give it another name: each(..., alias=...)"
                )
            return self._with(_joins=(*self._joins, _ItemJoin(items, alias, on, outer)))
        if not on:
            raise ConfigurationError("a join needs a condition, such as ``o.customer_id == c.id``")
        if isinstance(other, Query):
            raise ConfigurationError("join() needs a document type; its conditions can follow after the join")
        if isinstance(other, RecordQuery):
            if other._model in {join.model for join in self._joins if isinstance(join, _Join)}:
                raise ConfigurationError(f"{other._model.__name__} is in this query already")
            alias = f"{DOCUMENT}{len(self._joins) + 2}"
            return self._with(_joins=(*self._joins, _Join(other._model, alias, on, outer, named=False, query=other)))
        root = (DOCUMENT, other) if isinstance(other, type) else root_of(other)
        if root is None:
            raise ConfigurationError("join() needs a document type, or the fields() of one")
        alias, model = root
        if alias == DOCUMENT:
            unnamed = {join.model for join in self._joins if isinstance(join, _Join) and not join.named}
            if model in {self._model, *unnamed}:
                raise ConfigurationError(
                    f"{model.__name__} is in this query already; give it another name with fields(..., alias=...)"
                )
            join = _Join(model, f"{DOCUMENT}{len(self._joins) + 2}", on, outer, named=False)
        else:
            if alias in {join.alias for join in self._joins}:
                raise ConfigurationError(f"two joins have the alias {alias!r}")
            join = _Join(model, alias, on, outer, named=True)
        return self._with(_joins=(*self._joins, join))

    def include[M: BaseModel](
        self,
        model: type[M],
        into: list[M] | dict[Any, M] | defaultdict[Any, list[M]],
        *conditions: Criterion,
        on: object,
        key: object = None,
    ) -> Self:
        """Also load the documents that the results refer to, each of them once::

            customers: dict[UUID, Customer] = {}
            orders = await session.query(Order).include(Customer, customers, on=o.customer_id).to_list()

        `on` is a field of the results, or a list of values, and `key` the field of the other documents that has the
        same value. By default, that is their id. They are added to a list, or to a dictionary under their `key`. If
        several can have the same one, use a ``defaultdict(list)``::

            items = defaultdict[UUID, list[Item]](list)
            await session.query(Folder).include(Item, items, on=f.id, key=i.folder_id).to_list()

        Conditions for the other documents limit what is loaded, but not the results of the query. This makes one more
        query for each `include`, whatever the number of results.
        """
        other = getattr(Fields(DOCUMENT, model, (), model), self._reader.storage.registry.mapping_for(model).id_field)
        key = other if key is None else key
        if not isinstance(on, Field | Items) or not isinstance(key, Field):
            raise ConfigurationError("include() needs a field, or a list of values, that tells which documents belong")
        return self._with(_includes=(*self._includes, _Include(model, into, on, key, checked(conditions))))

    @property
    def _of_many_tenants(self) -> bool:
        return self._mapping.conjoined and (self._tenants is None or len(self._tenants) != 1)

    @override
    def _columns(self, source: Source) -> Sequence[sa.ColumnElement[Any]]:
        columns = super()._columns(source)
        if not self._includes:
            return columns
        if self._groups:
            raise ConfigurationError("include() cannot be used with group_by()")
        if self._distinct and (
            self._of_many_tenants
            or any(each.on.place not in [_place_of(value) for value in self._selection] for each in self._includes)
        ):
            # More columns would make more results differ.
            raise ConfigurationError("with distinct(), include() needs a field that is selected, and one tenant")
        tenant: list[sa.ColumnElement[Any]] = (
            [sa.literal_column(f"{DOCUMENT}.tenant_id")] if self._of_many_tenants else []
        )
        return [*columns, *tenant, *(column for each in self._includes for column in self._parts(source, each.on)[0])]

    @override
    async def _read_all(self, source: Source, rows: Sequence[tuple[Any, ...]]) -> list[Any]:
        if not self._includes:
            return await super()._read_all(source, rows)
        width = len(self._includes)
        for index, include in enumerate(self._includes):
            new = set[tuple[str | None, Any]]()
            for row in rows:
                value = self._convert(include.on, row[index - width])
                tenant = row[-width - 1] if self._of_many_tenants else None
                values = (value or ()) if isinstance(include.on, Items) else (value,)
                new |= {(tenant, plain(each)) for each in values if each is not None}
            if new := new - source.seen[index]:
                source.seen[index] |= new
                await self._load_included(include, new)
        width += self._of_many_tenants
        return await super()._read_all(source, [row[:-width] for row in rows])

    async def _load_included(self, include: _Include, found: Iterable[tuple[str | None, Any]]) -> None:
        tenants, values = (list(each) for each in zip(*found, strict=True))
        query, key = Query[Any](self._reader, include.model), include.key
        if not query._mapping.conjoined or not self._mapping.conjoined:
            query = query.where(key.in_(values))
        elif not self._of_many_tenants:
            query = query._with(_tenants=self._tenants).where(key.in_(values))
        else:
            # Documents of different tenants can have the same key.
            several = [
                sa.bindparam(None, each, sa.ARRAY(kind), unique=True)
                for each, kind in ((tenants, sa.String()), (values, key.type))
            ]
            pairs = "(({}, {}) IN (SELECT * FROM unnest({}, {})))"
            query = query._with(_tenants=tuple(set(tenants)))._filter(
                lambda table: Condition(pairs, table.c.tenant_id, key, *several)
            )
        document = Fields(DOCUMENT, include.model, (), include.model)
        for related, value in await query.where(*include.conditions).select(document, key).to_list():
            if isinstance(include.into, list):
                include.into.append(related)
            elif isinstance(include.into, defaultdict):
                include.into[value].append(related)
            else:
                include.into[value] = related

    @override
    def select(self, *values: object) -> Query[Any]:
        return cast("Query[Any]", super().select(*values))

    @override
    def select_as[R](self, factory: Callable[..., R], **values: object) -> Query[R]:
        return cast("Query[R]", super().select_as(factory, **values))

    def with_id(self, document_id: DocumentId) -> Self:
        """Only the document with this id."""
        return self._filter(lambda table: table.c.id == sa.literal(document_id))

    def modified_since(self, moment: datetime) -> Self:
        self._require_change_time()
        return self._filter(lambda table: table.c.mt_last_modified > _aware(moment))

    def modified_before(self, moment: datetime) -> Self:
        self._require_change_time()
        return self._filter(lambda table: table.c.mt_last_modified < _aware(moment))

    def created_since(self, moment: datetime) -> Self:
        """Only documents created after this. Their type has to record `Metadata.CREATED_AT`."""
        self._require_creation_time()
        return self._filter(lambda table: table.c.mt_created_at > _aware(moment))

    def created_before(self, moment: datetime) -> Self:
        """Only documents created before this. Their type has to record `Metadata.CREATED_AT`."""
        self._require_creation_time()
        return self._filter(lambda table: table.c.mt_created_at < _aware(moment))

    def _require_change_time(self) -> None:
        if Metadata.LAST_MODIFIED in self._reader.storage.registry.mapping_for(self._model).left_out:
            raise ConfigurationError(f"{self._model.__name__} does not record when documents are changed")

    def _require_creation_time(self) -> None:
        if Metadata.CREATED_AT not in self._reader.storage.registry.mapping_for(self._model).metadata:
            raise ConfigurationError(f"{self._model.__name__} does not record when documents are created")

    def include_deleted(self) -> Self:
        """Also find documents that are soft-deleted."""
        self._require_soft_deletes()
        return self._with(_deleted=None)

    def only_deleted(self) -> Self:
        """Find only documents that are soft-deleted."""
        self._require_soft_deletes()
        return self._with(_deleted=True)

    def deleted_since(self, moment: datetime) -> Self:
        return self.only_deleted()._filter(lambda table: table.c.mt_deleted_at > _aware(moment))

    def deleted_before(self, moment: datetime) -> Self:
        return self.only_deleted()._filter(lambda table: table.c.mt_deleted_at < _aware(moment))

    @override
    async def _open(self) -> Source:
        if self._wait is not None and self._base is None:
            await self._wait(self._tenants)
        table: DocumentTable[Any] = await self._reader.table(self._model)
        target = table_clause(table.mapping, table.schema)
        columns, read = _document(self._document_reader, table, DOCUMENT)
        contents: Contents = table.mapping
        row = None if self._base is None else _Row(DOCUMENT)
        joins = [
            await self._joined(join, row or target, table.mapping) if isinstance(join, _Join) else _join_items(join)
            for join in self._joins
        ]
        if joins:
            tables = {
                joined.join.alias: joined.table.mapping if isinstance(joined, _JoinedTable) else joined.contents
                for joined in joins
                if not isinstance(joined, _JoinedItems)
            }
            contents = Joined(
                {DOCUMENT: table.mapping, **tables},
                named=frozenset(join.alias for join in self._joins if join.named),
                items=frozenset(join.alias for join in self._joins if isinstance(join, _ItemJoin)),
            )
        if self._base is not None:
            page, position = await self._base._as_page()
            return Source(page, contents, columns, read, clauses=[], joins=joins, row=row, position=position)
        return Source(
            table=target,
            contents=contents,
            columns=columns,
            read=read,
            clauses=self._hiding(target, table.mapping),
            joins=joins,
        )

    async def _as_page(self) -> tuple[sa.FromClause, str]:
        """This query as a table, and the column that tells its order."""
        source = await self._open()
        everything: sa.ColumnElement[Any] = sa.literal_column(f"{DOCUMENT}.*")
        # Each page inside another needs its own name for this.
        position = f"{source.position}_" if source.position else "page_position"
        numbered: sa.ColumnElement[Any] = sa.literal_column("row_number() over ()").label(position)
        rows = self._statement(source, [everything]).subquery(DOCUMENT)
        return sa.select(everything, numbered).select_from(rows).subquery(DOCUMENT), position

    async def vector_search(
        self,
        embedding: Any,  # noqa: ANN401
        vector: Iterable[float],
        *,
        limit: int = 10,
        distance: VectorDistance | None = None,
    ) -> list[VectorMatch[T]]:
        """The documents whose vectors are the closest to this one, the closest first::

            await session.query(Product).where(p.price < 100).vector_search(p.embedding, await embed("red shoes"))

        `distance` is that of the `VectorIndex` on the field by default, or `COSINE` if there is none. Documents without
        a vector are not found. This needs the extension `vector`, which comes with the index or
        ``StoreOptions(extensions={"vector"})``.
        """
        self._require_plain("vector_search")
        if limit < 1:
            raise ValueError("the limit starts at 1")
        root = Fields(DOCUMENT, self._model, (), self._model)
        stored = whole(embedding)
        expression, has_index = distance_to(self._mapping, stored, vector, distance)
        query = self.where(stored.is_not(None)).order_by(expression).limit(limit).select(root, expression)
        if has_index:
            query = query._with(_settings=scan_settings(limit))
        return [VectorMatch(document, distance) for document, distance in await query.to_list()]

    async def hybrid_search(
        self,
        match: TextMatch,
        embedding: Any,  # noqa: ANN401
        vector: Iterable[float],
        *,
        limit: int = 10,
        distance: VectorDistance | None = None,
        k: int = 60,
        candidates: int | None = None,
    ) -> list[HybridMatch[T]]:
        """Search for text and for a vector, and combine what both find, the best first::

            await session.query(Product).hybrid_search(text_search(p, text), p.embedding, await embed(text))

        Each document gets ``1 / (k + rank)`` from each of the two searches that finds it among its first `candidates`.
        """
        self._require_plain("hybrid_search")
        candidates = max(4 * limit, 50) if candidates is None else candidates
        if not 1 <= limit <= candidates or k < 1:
            raise ValueError("hybrid_search needs a limit of at least 1, as many candidates, and a k of at least 1")
        if self._mapping.conjoined and (self._tenants is None or len(self._tenants) > 1):
            raise ConfigurationError("hybrid_search looks at one tenant only, because two can have the same ids")
        vectors = await self.vector_search(embedding, vector, limit=candidates, distance=distance)
        texts = await self.where(match).order_by(match.rank.desc()).limit(candidates).to_list()
        rankings = [texts, [found.document for found in vectors]]
        return fuse(rankings, lambda document: self._mapping.id_of(cast("BaseModel", document)), k)[:limit]

    def _require_plain(self, method: str) -> None:
        self._require_unpaged(method)
        if self._selection or self._joins or self._groups or self._order or self._distinct_on:
            raise ConfigurationError(f"{method}() finds whole documents in an order of its own; it only takes where()")

    async def _joined(
        self, join: _Join, target: sa.FromClause | _Row, mapping: DocumentMapping[Any]
    ) -> _JoinedTable | _JoinedRecords:
        if join.query is not None:
            found = await join.query.as_counterpart(join.alias, self._tenants, by_tenant=mapping.conjoined)
            if found.by_tenant:
                found.clauses.append(found.clause.c.tenant_id == target.c.tenant_id)
            return _JoinedRecords(join, found.clause, found.contents, found.clauses)
        table: DocumentTable[Any] = await self._reader.table(join.model)
        clause = table_clause(table.mapping, table.schema, join.alias)
        # These belong to the join, because an outer join must keep documents whose counterpart is hidden.
        clauses = _narrowing(clause, table.mapping)
        if table.mapping.conjoined:
            clauses += self._tenant_clauses(clause)
            if mapping.conjoined:
                clauses.append(clause.c.tenant_id == target.c.tenant_id)
        if table.mapping.soft_deleted:
            clauses.append(clause.c.mt_deleted == sa.false())
        return _JoinedTable(join, clause, table, clauses)

    def where_clauses(self, table: sa.FromClause, mapping: DocumentMapping[Any]) -> list[Predicate]:
        """Every condition, for a statement that is not a query."""
        return [*self._hiding(table, mapping), *(condition(table) for condition in self._filters), *self._conditions]

    @override
    def for_tenants(self, *tenants: str) -> Self:
        self._require_no_base()
        return super().for_tenants(*tenants)

    @override
    def for_all_tenants(self) -> Self:
        self._require_no_base()
        return super().for_all_tenants()

    def _require_no_base(self) -> None:
        if self._base is not None:
            raise ConfigurationError("choose tenants and deleted documents before from_self()")

    def _hiding(self, table: sa.FromClause, mapping: DocumentMapping[Any]) -> list[Predicate]:
        """The conditions that keep tenants apart, and hide other classes of a hierarchy and deleted documents."""
        clauses = self._tenant_clauses(table) if mapping.conjoined else []
        clauses += _narrowing(table, mapping)
        if mapping.soft_deleted and self._deleted is not None:
            clauses.append(table.c.mt_deleted == sa.literal(self._deleted, sa.Boolean()))
        return clauses

    @property
    def _mapping(self) -> DocumentMapping[Any]:
        return self._reader.storage.registry.mapping_for(self._model)

    def _require_soft_deletes(self) -> None:
        self._require_no_base()
        if not self._mapping.soft_deleted:
            raise ConfigurationError(f"{self._model.__name__} does not use soft deletes")

    @override
    def _require_tenants(self) -> None:
        if not self._mapping.conjoined:
            raise ConfigurationError(f"{self._model.__name__} is not multi-tenant")


class JsonResults:
    """What a query finds, as JSON text. Selected values are written as in documents, and those of `select_as` as an
    object with their names.
    """

    def __init__(self, query: Query[str]) -> None:
        self._query = query

    async def to_text(self) -> str:
        """All results, as one array."""
        return f"[{','.join(await self._query.to_list())}]"

    async def first(self) -> str | None:
        """The first result, or `None` if there is none."""
        return await self._query.first()

    async def one(self) -> str:
        """The only result. Fails if there is none, or more than one."""
        return await self._query.one()

    async def one_or_none(self) -> str | None:
        """The only result, or `None` if there is none. Fails if there is more than one."""
        return await self._query.one_or_none()

    async def stream(self, batch_size: int = 1000) -> AsyncGenerator[bytes]:
        """The array of `to_text`, in parts, for the response of a web server or a file. See `Query.stream`."""
        start = "["
        async with aclosing(self._query.stream(batch_size)) as items:
            async for item in items:
                yield f"{start}{item}".encode()
                start = ","
        yield b"[]" if start == "[" else b"]"

    async def to_page(self, number: int, size: int) -> str:
        """One page, starting at 1, as an object that also tells how many there are. .NET writes the same."""
        page = await self._query.to_page(number, size)
        about = {
            "pageNumber": number,
            "pageSize": size,
            "totalItemCount": page.total,
            "pageCount": page.page_count,
            "hasNextPage": number < page.page_count,
            "hasPreviousPage": number > 1,
        }
        return f'{json.dumps(about, separators=(",", ":"))[:-1]},"items":[{",".join(page.items)}]}}'

    async def page_after(self, cursor: str | None, size: int) -> CursorPage[str]:
        """The results after those of another page, each as JSON. See `Query.page_after`."""
        return await self._query.page_after(cursor, size)


def _place_of(value: Selection) -> object:
    return value.place if isinstance(value, Field | Items) else None


def _join_items(join: _ItemJoin) -> _JoinedItems:
    items = sa.func.jsonb_array_elements(sa.cast(join.items.whole(), JSONB))
    table = items.table_valued("data", with_ordinality="position", joins_implicitly=True)
    return _JoinedItems(join, table.render_derived(name=join.alias))


def _reversed(value: sa.ColumnElement[Any]) -> sa.ColumnElement[Any]:
    """The opposite order."""
    descending, nulls_first = False, None
    while isinstance(value, sa.UnaryExpression) and value.modifier in _ORDERS:
        if value.modifier in (operators.nulls_first_op, operators.nulls_last_op):
            nulls_first = value.modifier is operators.nulls_first_op
        else:
            descending = value.modifier is operators.desc_op
        value = value.element
    opposite = value.asc() if descending else value.desc()
    if nulls_first is None:
        return opposite  # PostgreSQL also reverses where nulls go.
    return opposite.nulls_last() if nulls_first else opposite.nulls_first()


_ORDERS = (operators.asc_op, operators.desc_op, operators.nulls_first_op, operators.nulls_last_op)


def _narrowing(table: sa.FromClause, mapping: DocumentMapping[Any]) -> list[Predicate]:
    if names := mapping.narrowed_to:
        return [table.c.mt_doc_type == sa.any_(sa.literal(names, sa.ARRAY(sa.String())))]
    return []


def _document(
    reader: Reader, table: DocumentTable[Any], alias: str
) -> tuple[Sequence[sa.ColumnElement[Any]], Callable[[tuple[Any, ...]], Any]]:
    """The columns of a whole document, and what reads them. An outer join can leave them empty."""
    columns: list[sa.ColumnElement[Any]] = [
        sa.literal_column(f"{alias}.data::text"),
        *(sa.literal_column(f"{alias}.{column}") for column in table.selected),
    ]
    return columns, lambda row: None if row[0] is None else reader.read(table, row)


def _as_is(value: object) -> object:
    return value


def _aware(moment: datetime) -> datetime:
    if moment.tzinfo is None:
        raise ConfigurationError(f"{moment!r} has no time zone")
    return moment


@dataclass(frozen=True, slots=True)
class DocumentMetadata:
    """What Marten records about a document. Some of it only if the document type asks for that."""

    id: UUID | str | int
    version: UUID | int | None
    last_modified: datetime | None
    created_at: datetime | None = None
    tenant_id: str | None = None
    dotnet_type: str | None = None
    stored_type: str | None = None
    """What marks the class of the document, if it is in a hierarchy."""
    correlation_id: str | None = None
    causation_id: str | None = None
    last_modified_by: str | None = None
    headers: dict[str, Any] | None = None
    deleted: bool = False
    deleted_at: datetime | None = None
