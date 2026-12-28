"""Finds the events that one document of a projection is built from."""

from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import DictRow, dict_row
from pydantic import BaseModel

from pymarten.documents.mapping import DocumentRegistry
from pymarten.documents.storage import DocumentId
from pymarten.errors import ConfigurationError
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event
from pymarten.events.projections import AggregateSource, MultiStreamProjection
from pymarten.events.slice_index import SliceIndex
from pymarten.events.tag_storage import TagStore
from pymarten.events.tags import TagQuery
from pymarten.options import StreamIdentity

_IN_RANGE = (
    " and e.seq_id > %(after)s and e.seq_id <= %(up_to)s and e.type = any(%(types)s)"
    " and (%(archived)s or not e.is_archived) and not e.is_skipped"
)
_STREAM = "select e.*, e.data::text as json from {events} e where e.stream_id = %(id)s and e.tenant_id = %(tenant)s"
_INDEXED = (
    "select e.*, e.data::text as json from {events} e join {index} i on i.seq_id = e.seq_id"
    " where i.identity = %(id)s and i.tenant_id = %(tenant)s and e.tenant_id = %(tenant)s"
)


@dataclass(frozen=True, slots=True)
class DocumentEvents:
    """The events that a document of a projection is built from."""

    events: list[Event[Any]]
    """In order, as they are stored: what is fanned out from an event is not here."""
    is_complete: bool
    """Whether these are all of them. Otherwise, the slice index of the projection does not reach back to the start."""


def slice_index_of(
    context: EventStoreContext, registry: DocumentRegistry, source: AggregateSource[Any], partition: str | None = None
) -> SliceIndex | None:
    """Where the daemon notes the documents of events. Projections that are not async have none, as in .NET.

    `partition` is the tenant, if each has its own sequence.
    """
    if source.grouping is None or source.grouping.slice_index is None or source not in context.projections.asynchronous:
        return None
    return SliceIndex(context, source, registry.mapping_for(source.aggregate_type).id_type, partition)


async def find_events(
    context: EventStoreContext,
    connection: AsyncConnection[Any],
    source: AggregateSource[Any],
    grouping: MultiStreamProjection[Any],
    index: SliceIndex | None,
    document_id: DocumentId,
    tenant: str,
    *,
    after: int = 0,
    up_to: int,
) -> list[Event[Any]]:
    """The events that may belong to a document of many streams, in order. The rules of the projection decide."""
    types = context.registry.aliases_of(tuple(source.event_types) or (BaseModel,))
    archived = source.include_archived_events
    values = {
        "id": document_id,
        "tenant": tenant,
        "after": after,
        "up_to": up_to,
        "types": types,
        "archived": archived,
    }
    only, stream_type = context.only_streams_of(source.stream_type)
    rows: dict[int, DictRow] = {}
    tags = TagStore(context, tenant)
    async with connection.cursor(row_factory=dict_row) as cursor:

        async def select(query: str, **parts: sql.Composable) -> None:
            await cursor.execute(
                sql.SQL(query + _IN_RANGE + "{filter} order by e.seq_id").format(
                    events=context.table("mt_events"), filter=only, **parts
                ),
                values | stream_type,
            )
            rows.update((row["seq_id"], row) for row in await cursor.fetchall())

        if grouping.can_be_reversed:
            is_stream_id = isinstance(document_id, str) == (context.options.stream_identity is StreamIdentity.STRING)
            if grouping.groups_by_stream and is_stream_id:
                await select(_STREAM)
            for tag_type in grouping.tag_types:
                query = TagQuery(tag_type(document_id))
                found = await tags.fetch(
                    cursor, query, types, up_to=up_to, archived=archived, stream_type=source.stream_type
                )
                rows.update((row["seq_id"], row) for row in found if row["seq_id"] > after)
        elif index is not None:
            await select(_INDEXED, index=index.table)
        else:
            raise ConfigurationError(
                f"the events of one document of {source.name} cannot be found, because its rules cannot be followed"
                " backwards; see use_slice_index()"
            )
        events = [await context.read_event(rows[sequence]) for sequence in sorted(rows)]
        return await tags.read_tags(cursor, events) if grouping.tag_types else events
