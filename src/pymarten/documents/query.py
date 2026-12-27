"""Queries for documents."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Self, cast, override
from uuid import UUID

import sqlalchemy as sa
from psycopg import sql
from psycopg.rows import scalar_row, tuple_row
from pydantic import BaseModel
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql import functions

from pymarten.connection import SessionConnection
from pymarten.documents.expressions import (
    DOCUMENT,
    Contents,
    Entries,
    Field,
    Fields,
    Items,
    Joined,
    Predicate,
    annotation_of,
    root_of,
    whole,
)
from pymarten.documents.mapping import DocumentMapping
from pymarten.documents.storage import DocumentId, DocumentStorage
from pymarten.documents.table import DocumentTable
from pymarten.errors import ConfigurationError, MultipleDocumentsError, NoDocumentError
from pymarten.options import DEFAULT_TENANT, StoreOptions

type Selection = sa.ColumnElement[Any] | Fields | Items | Entries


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


@dataclass(frozen=True, slots=True)
class Reader:
    """What a query needs from its session."""

    storage: DocumentStorage
    connection: SessionConnection
    tenant_id: str
    loaded: Callable[[BaseModel], None] = lambda _: None
    """Told about every document."""

    def read[T: BaseModel](self, table: DocumentTable[T], row: tuple[Any, ...]) -> T:
        document = self.storage.read(table, row)
        self.loaded(document)
        return document

    async def table[T: BaseModel](self, model: type[T]) -> DocumentTable[T]:
        table = await self.storage.table(model)
        check_tenant(self.storage.options, table.mapping, self.tenant_id)
        return table

    async def load[T: BaseModel](self, model: type[T], ids: Sequence[DocumentId]) -> list[T]:
        """The documents with these ids, in no particular order."""
        table = await self.table(model)
        if not ids:
            return []
        async with self.connection() as connection, connection.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(table.load, {"ids": ids, "tenant": self.tenant_id})
            return [self.read(table, row) for row in await cursor.fetchall()]

    async def exists(self, model: type[BaseModel], document_id: DocumentId) -> bool:
        table = await self.table(model)
        query = sql.SQL("select exists({})").format(table.load)
        async with self.connection() as connection, connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, {"ids": [document_id], "tenant": self.tenant_id})
            return bool(await cursor.fetchone())

    def compile(self, statement: sa.ClauseElement, contents: Contents) -> tuple[sql.SQL, dict[str, Any]]:
        """The SQL and parameters for psycopg."""
        dialect = self.storage.dialect
        compiled = statement.compile(dialect=dialect, compile_kwargs={"contents": contents})
        values = dict(compiled.params)
        for bind, name in getattr(compiled, "bind_names", {}).items():
            if process := bind.type.dialect_impl(dialect).bind_processor(dialect):
                values[name] = process(values[name])
        return sql.SQL(compiled.string), values  # every value is a parameter

    async def fetch(self, statement: sa.ClauseElement, contents: Contents) -> list[tuple[Any, ...]]:
        query, values = self.compile(statement, contents)
        async with self.connection() as connection, connection.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(query, values)
            return await cursor.fetchall()


def check_tenant(options: StoreOptions, mapping: DocumentMapping[Any], tenant_id: str) -> None:
    if mapping.conjoined and mapping.tenancy is not options.tenancy and tenant_id == DEFAULT_TENANT:
        raise ConfigurationError(f"{mapping.model.__name__} is multi-tenant, so the session needs a tenant")


def table_clause(mapping: DocumentMapping[Any], schema: str, alias: str = DOCUMENT) -> sa.Alias:
    """The table of a document type, under the alias that Marten gives it."""
    names = (
        *("tenant_id", "id", "data", "mt_last_modified", "mt_version", "mt_doc_type", "mt_deleted", "mt_deleted_at"),
        *("correlation_id", "causation_id", "last_modified_by"),
    )
    types: dict[str, sa.types.TypeEngine[Any]] = {
        "tenant_id": sa.String(),
        "data": JSONB(),
        "mt_last_modified": sa.DateTime(timezone=True),
        "mt_doc_type": sa.String(),
        "mt_deleted": sa.Boolean(),
        "mt_deleted_at": sa.DateTime(timezone=True),
    }
    columns = [sa.column(name, types.get(name)) for name in names]
    return cast("sa.Alias", sa.alias(sa.table(mapping.table, *columns, schema=schema), name=alias))


type _Filter = Callable[[sa.FromClause], sa.ColumnElement[bool]]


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
    joins: Sequence[_JoinedTable] = ()


@dataclass(frozen=True, slots=True)
class _Join:
    model: type[BaseModel]
    alias: str
    conditions: tuple[Predicate, ...]
    outer: bool
    named: bool
    """Whether the user chose the alias."""


@dataclass(frozen=True, slots=True)
class _JoinedTable:
    join: _Join
    clause: sa.Alias
    table: DocumentTable[Any]
    clauses: Sequence[Predicate]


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
        self._distinct = False
        self._groups: tuple[sa.ColumnElement[Any], ...] = ()
        self._having: tuple[Predicate, ...] = ()
        self._tenants: tuple[str, ...] | None = (reader.tenant_id,)

    def _with(self, **changes: object) -> Self:
        query = object.__new__(type(self))
        query.__dict__.update({**self.__dict__, **changes})
        return query

    # Which documents

    def where(self, *conditions: Predicate) -> Self:
        """Only documents that meet all of these conditions, and those of earlier calls."""
        if self._limit is not None or self._offset is not None:
            raise ConfigurationError("call where() before limit() and offset()")
        return self._with(_conditions=(*self._conditions, *conditions))

    def for_tenants(self, *tenants: str) -> Self:
        """Look at these tenants instead of the session's."""
        self._require_tenants()
        return self._with(_tenants=tenants)

    def for_all_tenants(self) -> Self:
        """Look at every tenant."""
        self._require_tenants()
        return self._with(_tenants=None)

    # What to return

    def order_by(self, *order: sa.ColumnElement[Any]) -> Self:
        """Sort by these fields, after those of earlier calls. Use ``o.total.desc()`` for the opposite order."""
        return self._with(_order=(*self._order, *order))

    def limit(self, count: int) -> Self:
        return self._with(_limit=count)

    def offset(self, count: int) -> Self:
        return self._with(_offset=count)

    def select(self, *values: Selection) -> BaseQuery[Any]:
        """Return these values instead of whole results: tuples, or bare values if there is only one."""
        if not values:
            raise ConfigurationError("select() needs at least one value")
        query: BaseQuery[Any] = self._with(_selection=values)
        return query

    def distinct(self) -> Self:
        """Leave out duplicates of the selected values."""
        if not self._selection:
            raise ConfigurationError("call select() before distinct()")
        return self._with(_distinct=True)

    def group_by(self, *keys: sa.ColumnElement[Any]) -> Self:
        """Combine all documents that have the same values here. Then select these values and SQL functions::

            session.query(Order).group_by(o.status).select(o.status, func.count(), func.sum(o.total))

        `func` is that of SQLAlchemy.
        """
        if not keys:
            raise ConfigurationError("group_by() needs at least one value")
        return self._with(_groups=(*self._groups, *keys))

    def having(self, *conditions: Predicate) -> Self:
        """Only groups that meet all of these conditions, such as ``func.count() > 1``."""
        if not self._groups:
            raise ConfigurationError("call group_by() before having()")
        return self._with(_having=(*self._having, *conditions))

    # Running it

    async def to_list(self) -> list[T]:
        """Every result."""
        source = await self._open()
        statement = self._ordered()._statement(source, self._columns(source))
        return [self._read(source, row) for row in await self._reader.fetch(statement, source.contents)]

    async def to_page(self, number: int, size: int) -> Page[T]:
        """One page of the results, starting at 1, and the number of results in total."""
        if number < 1 or size < 1:
            raise ValueError("the page number and size start at 1")
        if self._limit is not None or self._offset is not None:
            raise ConfigurationError("to_page() replaces limit() and offset()")
        items = await self.limit(size).offset((number - 1) * size).to_list()
        # The first page often holds everything, which saves counting.
        complete = number == 1 and len(items) < size
        return Page(items, number, size, total=len(items) if complete else await self.count())

    async def first(self) -> T | None:
        """The first result, or `None` if there is none."""
        results: list[T] = await self._at_most(1)
        return results[0] if results else None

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
        return bool(await self._at_most(1, columns=[sa.true()]))

    async def sum(self, value: sa.ColumnElement[Any]) -> Any:  # noqa: ANN401
        """The sum of a value, which is 0 if there are no results."""
        return await self._aggregate(value, sa.func.coalesce(sa.func.sum(sa.column("value")), 0))

    async def min(self, value: sa.ColumnElement[Any]) -> Any:  # noqa: ANN401
        """The lowest value, or `None` if there is none."""
        return await self._aggregate(value, sa.func.min(sa.column("value")))

    async def max(self, value: sa.ColumnElement[Any]) -> Any:  # noqa: ANN401
        """The highest value, or `None` if there is none."""
        return await self._aggregate(value, sa.func.max(sa.column("value")))

    async def average(self, value: sa.ColumnElement[Any]) -> Decimal | float | None:
        """The average of a value, or `None` if there is none."""
        result: Decimal | float | None = await self._aggregate(value, sa.func.avg(sa.column("value")))
        return result

    async def to_sql(self) -> str:
        """The SQL that `to_list` runs, to look at or to explain."""
        source = await self._open()
        query, _ = self._reader.compile(self._ordered()._statement(source, self._columns(source)), source.contents)
        return query.as_string()

    # How it works

    def _filter(self, condition: _Filter) -> Self:
        return self._with(_filters=(*self._filters, condition))

    async def _open(self) -> Source:
        """Make sure that what the query reads exists, and describe it."""
        raise NotImplementedError

    def _require_tenants(self) -> None:
        raise NotImplementedError

    def _ordered(self) -> Self:
        """This query with an order, if results of its kind have a natural one."""
        return self

    def _tenant_clauses(self, table: sa.FromClause) -> list[Predicate]:
        if self._tenants is None:
            return []
        return [table.c.tenant_id == sa.any_(sa.literal(list(self._tenants), sa.ARRAY(sa.String())))]

    def _statement(self, source: Source, columns: Sequence[sa.ColumnElement[Any]]) -> sa.Select[Any]:
        tables: sa.FromClause = source.table
        for joined in source.joins:
            on = sa.and_(*joined.join.conditions, *joined.clauses)
            tables = tables.join(joined.clause, on, isouter=joined.join.outer)
        statement = sa.select(*columns).select_from(tables)
        if clauses := [*source.clauses, *(condition(source.table) for condition in self._filters), *self._conditions]:
            statement = statement.where(*clauses)
        if self._distinct:
            statement = statement.distinct()
        if self._groups:
            statement = statement.group_by(*self._groups).having(sa.and_(sa.true(), *self._having))
        return statement.order_by(*self._order).limit(self._limit).offset(self._offset)

    def _columns(self, source: Source) -> Sequence[sa.ColumnElement[Any]]:
        if self._selection:
            return [column for value in self._selection for column in self._parts(source, value)[0]]
        if self._groups:
            raise ConfigurationError("call select() after group_by(), because groups are not documents")
        return source.columns

    def _parts(
        self, source: Source, value: Selection
    ) -> tuple[Sequence[sa.ColumnElement[Any]], Callable[[tuple[Any, ...]], Any]]:
        """The columns that a selected value needs, and what makes the value of them."""
        if root := root_of(value):
            for joined in source.joins:
                if root == (joined.join.alias if joined.join.named else DOCUMENT, joined.join.model):
                    return _document(self._reader, joined.table, joined.join.alias)
            if root == (DOCUMENT, self._model):
                return source.columns, source.read
        column = whole(value) if isinstance(value, Fields | Items | Entries) else value
        return [column], lambda row: self._convert(value, row[0])

    def _read(self, source: Source, row: tuple[Any, ...]) -> Any:  # noqa: ANN401
        if not self._selection:
            return source.read(row)
        values, position = [], 0
        for value in self._selection:
            columns, read = self._parts(source, value)
            values.append(read(row[position : position + len(columns)]))
            position += len(columns)
        return values[0] if len(values) == 1 else tuple(values)

    def _convert(self, selected: Selection, value: Any) -> Any:  # noqa: ANN401
        if value is None:
            return None
        serializer = self._reader.storage.serializer
        if isinstance(selected, Fields | Items | Entries):
            return serializer.load_value(annotation_of(selected), value)
        if isinstance(selected, sa.Label):
            return self._convert(selected.element, value)
        if isinstance(selected, Field):
            return serializer.read_column(selected.declared, value)
        function = selected.func if isinstance(selected, sa.FunctionFilter) else selected
        if isinstance(function, functions.min | functions.max | functions.sum):
            [argument] = function.clauses
            if isinstance(argument, Field) and not isinstance(function, functions.sum):
                return self._convert(argument, value)
            if isinstance(argument, Field) and argument.annotation is int:
                return int(value)  # PostgreSQL adds bigints up to a decimal.
        return value

    async def _at_most(self, count: int, columns: list[sa.ColumnElement[Any]] | None = None) -> list[Any]:
        query = self.limit(count if self._limit is None else min(count, self._limit))
        if columns is None:
            return await query.to_list()
        source = await self._open()
        return await self._reader.fetch(query._statement(source, columns), source.contents)

    async def _aggregate(self, value: sa.ColumnElement[Any] | None, function: sa.ColumnElement[Any]) -> Any:  # noqa: ANN401
        """Apply a function to the results, after any limit and offset."""
        source = await self._open()
        paged = self._limit is not None or self._offset is not None
        query = self._ordered() if paged else self._with(_order=())
        if value is not None:
            columns: list[sa.ColumnElement[Any]] = [value.label("value")]
        elif self._distinct:
            columns = [column.label(f"value{i}") for i, column in enumerate(self._columns(source))]
        else:
            columns = [sa.literal_column("1").label("value")]
        rows = query._statement(source, columns).subquery("results")
        [[result]] = await self._reader.fetch(sa.select(function).select_from(rows), source.contents)
        if value is not None and isinstance(value, Field) and result is not None:
            return self._convert(value, result)
        return result


class Query[T](BaseQuery[T]):
    """A query for documents, or for values taken from them::

    await session.query(Order).where(o.total > 100).order_by(o.placed_at.desc()).limit(10).to_list()
    """

    def __init__(self, reader: Reader, model: type[BaseModel]) -> None:
        super().__init__(reader, model)
        self._deleted: bool | None = False
        self._joins: tuple[_Join, ...] = ()

    def join(self, other: type[BaseModel] | Fields, *on: Predicate) -> Self:
        """Combine each document with every document of another type for which all of these conditions are met::

            session.query(Customer).join(Order, o.customer_id == c.id).select(c, o)

        To join a type with itself, or twice, give its fields an alias: ``parent = fields(Item, alias="parent")``, and
        ``join(parent, parent.id == i.parent_id)``.
        """
        return self._joining(other, on, outer=False)

    def outer_join(self, other: type[BaseModel] | Fields, *on: Predicate) -> Self:
        """Like `join`, but keep documents without a counterpart. The fields of the counterpart are `None` then."""
        return self._joining(other, on, outer=True)

    def _joining(self, other: type[BaseModel] | Fields, on: tuple[Predicate, ...], *, outer: bool) -> Self:
        if not on:
            raise ConfigurationError("a join needs a condition, such as ``o.customer_id == c.id``")
        root = (DOCUMENT, other) if isinstance(other, type) else root_of(other)
        if root is None:
            raise ConfigurationError("join() needs a document type, or the fields() of one")
        alias, model = root
        if alias == DOCUMENT:
            if model in (self._model, *(join.model for join in self._joins if not join.named)):
                raise ConfigurationError(
                    f"{model.__name__} is in this query already; give it another name with fields(..., alias=...)"
                )
            join = _Join(model, f"{DOCUMENT}{len(self._joins) + 2}", on, outer, named=False)
        else:
            if alias in {join.alias for join in self._joins}:
                raise ConfigurationError(f"two joins have the alias {alias!r}")
            join = _Join(model, alias, on, outer, named=True)
        return self._with(_joins=(*self._joins, join))

    @override
    def select(self, *values: Selection) -> Query[Any]:
        return cast("Query[Any]", super().select(*values))

    def with_id(self, document_id: DocumentId) -> Self:
        """Only the document with this id."""
        return self._filter(lambda table: table.c.id == sa.literal(document_id))

    def modified_since(self, moment: datetime) -> Self:
        return self._filter(lambda table: table.c.mt_last_modified > _aware(moment))

    def modified_before(self, moment: datetime) -> Self:
        return self._filter(lambda table: table.c.mt_last_modified < _aware(moment))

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
        table: DocumentTable[Any] = await self._reader.table(self._model)
        target = table_clause(table.mapping, table.schema)
        columns, read = _document(self._reader, table, DOCUMENT)
        contents: Contents = table.mapping
        joins = [await self._joined(join, target, table.mapping) for join in self._joins]
        if joins:
            contents = Joined(
                {DOCUMENT: table.mapping, **{joined.join.alias: joined.table.mapping for joined in joins}},
                named=frozenset(join.alias for join in self._joins if join.named),
            )
        return Source(
            table=target,
            contents=contents,
            columns=columns,
            read=read,
            clauses=self._hiding(target, table.mapping),
            joins=joins,
        )

    async def _joined(self, join: _Join, target: sa.Alias, mapping: DocumentMapping[Any]) -> _JoinedTable:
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
        if not self._mapping.soft_deleted:
            raise ConfigurationError(f"{self._model.__name__} does not use soft deletes")

    @override
    def _require_tenants(self) -> None:
        if not self._mapping.conjoined:
            raise ConfigurationError(f"{self._model.__name__} is not multi-tenant")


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
