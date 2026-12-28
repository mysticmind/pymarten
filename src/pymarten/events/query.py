"""Queries for events and streams."""

from collections.abc import Sequence
from functools import partial
from typing import TYPE_CHECKING, Any, Self, cast, override

import sqlalchemy as sa
from psycopg import sql
from pydantic import BaseModel

from pymarten.documents.expressions import DOCUMENT, Predicate, RecordSource
from pymarten.documents.query import Counterpart, Reader, RecordQuery, Selection, Source
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.context import EventStoreContext
from pymarten.events.expressions import RECORDS
from pymarten.events.model import Event, StreamState
from pymarten.events.tag_storage import TagStore
from pymarten.events.tags import NamedTag, Tag, text_of
from pymarten.metadata import EVENT_METADATA
from pymarten.options import DEFAULT_TENANT, TagStorage

if TYPE_CHECKING:
    from pymarten.session import QuerySession

_EVENT_COLUMNS = (
    *("id", "seq_id", "version", "stream_id", "type", "timestamp", "tenant_id", "correlation_id", "causation_id"),
    *("user_name", "headers", "is_archived", "is_skipped", "bdata", "mt_dotnet_type"),
)
_STREAM_COLUMNS = ("id", "version", "type", "timestamp", "created", "is_archived", "tenant_id", "compacted_version")
_HIDDEN = "archived events are left out; call include_archived() or only_archived()"
_NOT_RECORDED = "the event store does not record it"


class _TagColumn(sa.types.UserDefinedType[Any]):
    """The type of the values of a tag table."""

    cache_ok = True

    def __init__(self, name: str) -> None:
        self.name = name

    def get_col_spec(self, **_: Any) -> str:  # noqa: ANN401
        return self.name


class _StoreQuery[T](RecordQuery[T]):
    def __init__(self, reader: Reader, context: EventStoreContext, model: type) -> None:
        super().__init__(reader, model)
        self._context = context

    @override
    def _require_tenants(self) -> None:
        if not self._context.conjoined:
            raise ConfigurationError("the event store is not multi-tenant")

    def _table(self, name: str, columns: tuple[str, ...], alias: str) -> sa.FromClause:
        table = sa.table(
            name, *(sa.column(column) for column in columns), schema=self._context.options.schema_of_events
        )
        return table.alias(alias)

    def _describe(self, alias: str) -> tuple[sa.FromClause, RecordSource, list[Predicate]]:
        """The table, what conditions may use of it, and the conditions that come before those of the user."""
        raise NotImplementedError

    @override
    async def as_counterpart(self, alias: str, tenants: tuple[str, ...] | None, *, by_tenant: bool) -> Counterpart:
        if self._is_paged or self._selection or self._order or self._distinct or self._distinct_on or self._groups:
            raise ConfigurationError("a query that is joined can only have conditions; do the rest after the join")
        by_tenant = by_tenant and self._context.conjoined
        if by_tenant and self._tenants != (self._reader.tenant_id,):
            raise ConfigurationError("choose the tenants of the documents; the joined events are of the same ones")
        await self._context.prepare()
        table, contents, clauses = (self._with(_tenants=tenants) if by_tenant else self)._describe(alias)
        conditions = [*clauses, *(condition(table) for condition in self._filters), *self._conditions]
        return Counterpart(table, contents, conditions, by_tenant=by_tenant)

    def _tenant_condition(self, table: sa.FromClause) -> list[Predicate]:
        return self._tenant_clauses(table) if self._context.conjoined else []


class EventQuery[T](_StoreQuery[T]):
    """A query for events, or for the data of one type of them. The results are in the order of the event store,
    unless `order_by` says otherwise.
    """

    def __init__(
        self,
        reader: Reader,
        context: EventStoreContext,
        session: QuerySession,
        data: type[BaseModel] | None = None,
    ) -> None:
        super().__init__(reader, context, data or Event)
        self._session = session
        self._data = data
        self._types: tuple[type[BaseModel], ...] | None = (data,) if data else None
        self._archived: bool | None = False
        self._with_tags = False

    @override
    def select(self, *values: Selection) -> EventQuery[Any]:
        return cast("EventQuery[Any]", super().select(*values))

    def of_types(self, *event_types: type[BaseModel]) -> Self:
        """Only events of these types."""
        if self._data is not None:
            raise ConfigurationError(f"this query is only for {self._data.__name__} already")
        return self._with(_types=event_types)

    def include_archived(self) -> Self:
        """Also find events that are archived."""
        return self._with(_archived=None)

    def only_archived(self) -> Self:
        """Find only events that are archived."""
        return self._with(_archived=True)

    def include_tags(self) -> Self:
        """Also read the tags of the events, into `Event.tags`."""
        return self._with(_with_tags=True)

    async def positions(self) -> tuple[sql.Composable, dict[str, Any]]:
        """The query for the sequence numbers and types of these events, for use in another statement."""
        source = await self._open()
        columns = [source.table.c.seq_id, source.table.c.type]
        return self._reader.compile(self._statement(source, columns), source.contents)

    async def aggregate_to[A: BaseModel](self, aggregate_type: type[A], state: A | None = None) -> A | None:
        """Build one aggregate from all events that this query finds, even if they are of several streams.

        It starts from `state`, if given. The result is `None` if there are no events.
        """
        if self._data is not None or self._selection:
            raise ConfigurationError("aggregate_to() needs whole events; use query_all_raw_events() without select()")
        aggregator = self._context.projections.source_of(aggregate_type).aggregator
        return await aggregator.fold_query(self._session, await self.to_list(), state)  # type: ignore[arg-type]

    async def aggregate_to_many[A: BaseModel](self, aggregate_type: type[A]) -> list[A]:
        """Build all aggregates that the events of this query result in, without storing them.

        A registered projection must build this type, usually from many streams. It decides which events belong
        together. Aggregates that it deletes are left out.
        """
        if self._data is not None or self._selection:
            raise ConfigurationError(
                "aggregate_to_many() needs whole events; use query_all_raw_events() without select()"
            )
        source = self._context.projections.registered_source_of(aggregate_type)
        tenants: dict[str, list[Event[Any]]] = {}
        for event in cast("list[Event[Any]]", await self.to_list()):
            owner = DEFAULT_TENANT if source.grouping is not None and source.grouping.spans_tenants else event.tenant_id
            tenants.setdefault(owner, []).append(event)
        result: list[A] = []
        for events in tenants.values():
            if source.grouping is not None:
                groups = await source.grouping.group(self._session, events)
                await source.aggregator.enrich(self._session, [event for _, group in groups for event in group])
                aggregates = [
                    (await source.aggregator.decide(self._session, document_id, group, enriched=True)).aggregate
                    for document_id, group in groups
                ]
            else:
                streams: dict[StreamId, list[Event[Any]]] = {}
                for event in events:
                    streams.setdefault(event.stream_id, []).append(event)
                aggregates = [await source.aggregator.fold(self._session, group) for group in streams.values()]
            result += [aggregate for aggregate in aggregates if aggregate is not None]
        return result

    @override
    async def _open(self) -> Source:
        await self._context.prepare()
        table, contents, clauses = self._describe(DOCUMENT)
        return Source(
            table=table,
            contents=contents,
            columns=[sa.literal_column(f"{DOCUMENT}.data::text"), *(table.c[name] for name in _EVENT_COLUMNS)],
            read=lambda row: dict(zip(("json", *_EVENT_COLUMNS), row, strict=True)),
            clauses=clauses,
        )

    @override
    def _describe(self, alias: str) -> tuple[sa.FromClause, RecordSource, list[Predicate]]:
        table = self._table("mt_events", _EVENT_COLUMNS, alias)
        clauses = self._tenant_condition(table)
        if self._types is None:
            # These only mark numbers that a failed save has used up.
            clauses.append(table.c.type != "tombstone")
        else:
            clauses.append(self._has_type(table, self._types))
        if self._archived is not None:
            clauses.append(table.c.is_archived == sa.literal(self._archived, sa.Boolean()))
        binary = self._data is not None and self._context.registry.binary_serializer_for(self._data) is not None
        has_tag = partial(self._has_tag, alias)
        return table, RecordSource(self._model, Event, self._unavailable(), not binary, has_tag), clauses

    def _has_type(self, table: sa.FromClause, types: Sequence[type[BaseModel]]) -> sa.ColumnElement[bool]:
        registry = self._context.registry
        shared = {event_type: found for event_type in types if (found := registry.sharing(event_type))}
        names = [registry.alias_for(event_type) for event_type in types if event_type not in shared]
        options = [table.c.type == sa.any_(sa.literal(names, sa.ARRAY(sa.String())))] if names or not shared else []
        for event_type, (first, *_) in shared.items():
            is_own = table.c.mt_dotnet_type == sa.literal(registry.dotnet_type_of(event_type), sa.String())
            if event_type is first:
                is_own = sa.or_(is_own, table.c.mt_dotnet_type.is_(None))
            options.append(sa.and_(table.c.type == sa.literal(registry.alias_for(event_type), sa.String()), is_own))
        return sa.or_(*options)

    def _has_tag(self, alias: str, tag: Tag | NamedTag) -> sa.ColumnElement[bool]:
        if isinstance(tag, NamedTag):
            tag = self._context.tag_types.parse(tag)
        tag_type = self._context.tag_types.of(tag)
        if self._context.options.tag_storage is TagStorage.HSTORE:
            pair = sa.func.hstore(sa.literal(tag_type.suffix, sa.String()), sa.literal(text_of(tag), sa.String()))
            return sa.literal_column(f"{alias}.tags", sa.String()).op("@>", return_type=sa.Boolean())(pair)
        names = ("value", "seq_id", "tenant_id")
        table = sa.table(tag_type.table, *map(sa.column, names), schema=self._context.options.schema_of_events).alias(
            "tagged"
        )
        value = sa.cast(sa.literal(text_of(tag), sa.String()), _TagColumn(tag_type.column_type))
        found = sa.select(table.c.seq_id).where(table.c.value == value)
        if self._context.conjoined:
            found = found.where(table.c.tenant_id == sa.literal_column(f"{alias}.tenant_id"))
        return sa.literal_column(f"{alias}.seq_id", sa.BigInteger()).in_(found)

    def _unavailable(self) -> dict[str, str]:
        reasons = {} if self._archived is None else {"is_archived": _HIDDEN}
        recorded = self._context.schema.append_parameters
        absent = (column for parameter, column in EVENT_METADATA.values() if parameter not in recorded)
        return reasons | dict.fromkeys(absent, _NOT_RECORDED)

    @override
    async def _read_all(self, source: Source, rows: Sequence[tuple[Any, ...]]) -> list[Any]:
        found = await super()._read_all(source, rows)
        if self._selection:
            return found
        events = [await self._context.read_event(row) for row in found]
        if self._with_tags:
            async with self._reader.connection() as connection, connection.cursor() as cursor:
                events = await TagStore(self._context, self._reader.tenant_id).read_tags(cursor, events)
        return [event.data for event in events] if self._data else events

    @override
    def _ordered(self) -> Self:
        return self if self._order or self._distinct or self._groups else self._with(_order=(RECORDS[Event].sequence,))


class StreamQuery(_StoreQuery[StreamState]):
    """A query for streams, including archived ones."""

    def __init__(self, reader: Reader, context: EventStoreContext) -> None:
        super().__init__(reader, context, StreamState)

    @override
    async def _open(self) -> Source:
        await self._context.prepare()
        table, contents, clauses = self._describe(DOCUMENT)
        return Source(
            table=table,
            contents=contents,
            columns=[table.c[name] for name in _STREAM_COLUMNS],
            read=lambda row: self._context.describe_stream(dict(zip(_STREAM_COLUMNS, row, strict=True))),
            clauses=clauses,
        )

    @override
    def _describe(self, alias: str) -> tuple[sa.FromClause, RecordSource, list[Predicate]]:
        table = self._table("mt_streams", _STREAM_COLUMNS, alias)
        return table, RecordSource(StreamState, StreamState), self._tenant_condition(table)
