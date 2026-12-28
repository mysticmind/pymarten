"""Queries that are entirely SQL of the user."""

import re
from collections.abc import AsyncGenerator, Callable
from string.templatelib import Interpolation, Template
from typing import Any, TypeIs, get_args
from uuid import uuid4

from psycopg import AsyncCursor, AsyncServerCursor, sql
from psycopg.rows import tuple_row
from psycopg.types.string import TextLoader
from pydantic import BaseModel, RootModel, TypeAdapter

from pymarten.documents.query import Reader
from pymarten.errors import ConfigurationError
from pymarten.events.model import Event, StreamState

type _Read = Callable[[tuple[Any, ...]], Any]
type _Cursor = AsyncCursor[tuple[Any, ...]] | AsyncServerCursor[tuple[Any, ...]]


_CLAUSE = re.compile(
    r"\s*(,|--|/\*|(left|right)\s+(outer|join)\b"
    r"|(where|order|limit|offset|group|having|window|fetch|for|join|inner|full|cross|natural|union|intersect|except"
    r"|tablesample)\b)",
    re.IGNORECASE,
)
"""What can follow a `from` clause. ``left(name, 1) = 'a'`` is a condition."""

_EVENT_TABLES: dict[type, str] = {Event: "mt_events", StreamState: "mt_streams"}


async def with_tables(reader: Reader, query: Template) -> Template:
    """Replace the document types in SQL of the user by their tables, and `Event` and `StreamState` as well."""
    parts: list[str | Interpolation[Any]] = []
    for part in query:
        if isinstance(part, str):
            parts.append(part)
        elif isinstance(part.value, Template):
            parts.append(Interpolation(await with_tables(reader, part.value), part.expression, None, part.format_spec))
        elif isinstance(part.value, type) and part.value in _EVENT_TABLES and not part.format_spec:
            table_name = sql.Identifier(reader.storage.options.schema_of_events, _EVENT_TABLES[part.value])
            parts.append(Interpolation(table_name, part.expression, None, "i"))
        elif is_model(part.value) and not part.format_spec:
            table = await reader.table(part.value)
            parts.append(Interpolation(sql.Identifier(table.schema, table.mapping.table), part.expression, None, "i"))
        else:
            parts.append(part)
    return Template(*parts)


def is_condition(clauses: Template) -> bool:
    """Whether SQL that follows a `from` clause begins with a condition, so that it lacks the `where`."""
    for part in clauses:
        if isinstance(part, str):
            if part.strip():
                return _CLAUSE.match(part) is None
        elif isinstance(part.value, Template):
            return is_condition(part.value)
        else:
            return not isinstance(part.value, sql.Composable)
    return False


def is_model(value: object) -> TypeIs[type[BaseModel]]:
    return isinstance(value, type) and issubclass(value, BaseModel)


class RowQuery:
    """See `QuerySession.query_rows` and `QuerySession.stream_rows`."""

    def __init__(self, reader: Reader, types: tuple[Any, ...], query: Template) -> None:
        self._reader = reader
        self._types = types
        self._query = query
        self._documents: list[tuple[type[BaseModel], int, _Read]] = []
        """The documents that the query selects, with the number of columns each has."""

    async def fetch(self, *, bare: bool) -> list[Any]:
        query = await self._translate(self._query)
        async with self._reader.connection() as connection, connection.cursor(row_factory=tuple_row) as cursor:
            read = await self._run(cursor, query, bare=bare)
            rows = await cursor.fetchall()
            self._check_width(cursor)
            return [read(row) for row in rows]

    async def stream(self, size: int, *, bare: bool) -> AsyncGenerator[Any]:
        """Like `fetch`, but reads this many rows at a time."""
        if self._reader.connection.is_batching:
            raise ConfigurationError("a batch cannot contain a stream")
        query = await self._translate(self._query)
        async with (
            self._reader.connection() as connection,
            connection.cursor(f"marten_{uuid4().hex}", row_factory=tuple_row) as cursor,
        ):
            read = await self._run(cursor, query, bare=bare)
            while rows := await cursor.fetchmany(size):
                for row in rows:
                    yield read(row)

    def _check_width(self, cursor: _Cursor) -> None:
        found, width = len(cursor.description or ()), sum(count for count, _ in self._readers())
        if found != width:
            raise ConfigurationError(f"the query returns {found} columns, but its types need {width}")

    async def _run(self, cursor: _Cursor, query: Template, *, bare: bool) -> _Read:
        """Execute the query, and return what makes a result of each row."""
        readers = self._readers()
        for name in ("json", "jsonb"):
            cursor.adapters.register_loader(name, TextLoader)
        await cursor.execute(await with_tables(self._reader, query))
        if not self._reader.connection.is_batching:  # There, this is only known once the rows are here.
            self._check_width(cursor)

        def read_row(row: tuple[Any, ...]) -> Any:  # noqa: ANN401
            values, start = [], 0
            for count, read in readers:
                values.append(read(row[start : start + count]))
                start += count
            return values[0] if bare else tuple(values)

        return read_row

    async def _translate(self, query: Template) -> Template:
        """Replace the document types with an alias by the columns of a document."""
        parts: list[str | Interpolation[Any]] = []
        for part in query:
            if isinstance(part, str):
                parts.append(part)
            elif isinstance(part.value, Template):
                parts.append(Interpolation(await self._translate(part.value), part.expression, None, part.format_spec))
            elif is_model(part.value) and part.format_spec:
                columns = await self._columns(part.value, part.format_spec)
                parts.append(Interpolation(columns, part.expression, None, "q"))
            else:
                parts.append(part)
        return Template(*parts)

    async def _columns(self, model: type[BaseModel], alias: str) -> sql.Composed:
        table = await self._reader.table(model)
        columns = [sql.SQL("{}::text").format(sql.Identifier(alias, "data"))]
        columns += [sql.SQL("{}").format(sql.Identifier(alias, column)) for column in table.selected]

        def read(row: tuple[Any, ...]) -> Any:  # noqa: ANN401
            return None if row[0] is None else self._reader.read(table, row)

        self._documents.append((model, len(columns), read))
        return sql.SQL(", ").join(columns)

    def _readers(self) -> list[tuple[int, _Read]]:
        documents, readers = [*self._documents], list[tuple[int, _Read]]()
        for each in self._types:
            if documents and documents[0][0] is each:
                _, count, read = documents.pop(0)
                readers.append((count, read))
            else:
                readers.append((1, self._value_of(each)))
        if documents:
            raise ConfigurationError(f"{documents[0][0].__name__} is selected, but not at its place among the types")
        return readers

    def _value_of(self, annotation: Any) -> _Read:  # noqa: ANN401
        serializer = self._reader.storage.serializer
        is_class = isinstance(annotation, type)
        if not is_class or (issubclass(annotation, BaseModel) and not issubclass(annotation, RootModel)):
            item = next(iter(get_args(annotation)), object)
            read_item = self._value_of(item) if isinstance(item, type) and item is not object else _as_it_is

            def read(row: tuple[Any, ...]) -> Any:  # noqa: ANN401
                if isinstance(row[0], list):  # An array, because JSON is still text here.
                    return TypeAdapter(annotation).validate_python([read_item((each,)) for each in row[0]])
                return None if row[0] is None else serializer.load_value(annotation, row[0])

            return read
        return lambda row: None if row[0] is None else serializer.read_column(annotation, row[0])


def _as_it_is(row: tuple[Any, ...]) -> Any:  # noqa: ANN401
    return row[0]
