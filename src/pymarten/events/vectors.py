"""Projections that keep vectors for texts from events, to search them by meaning."""

import hashlib
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, override
from uuid import UUID

import sqlalchemy as sa
from psycopg import AsyncConnection, sql
from pydantic import BaseModel
from sqlalchemy.dialects.postgresql import JSONB

from pymarten.documents.indexes import VectorDistance
from pymarten.documents.vectors import vector_text
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.flat_tables import Handler, Source, TableProjection
from pymarten.events.model import Event
from pymarten.options import DEFAULT_TENANT, StoreOptions, StreamIdentity, TenancyStyle
from pymarten.schema.flat_tables import Vector
from pymarten.serialization import JsonSerializer

if TYPE_CHECKING:
    from pymarten.session import ProjectionSession

type Embedder = Callable[[list[str]], Awaitable[Sequence[Sequence[float]]]]
"""Calls a model that turns each text into a vector."""


@dataclass(frozen=True, slots=True)
class VectorTextMatch:
    """A row that a search in the table of a `VectorProjection` has found."""

    id: UUID | str | int
    distance: float
    """How far away it is. Smaller is closer, whatever the kind of distance."""
    text: str | None


class _Text[E](Handler[E]):
    """Finds the text in an event."""

    def __init__(self, event_type: type[E], content: Source[E], key: Source[E] | None) -> None:
        super().__init__(event_type, key)
        self.content = self.reader(content)


class _AggregateText[E](Handler[E]):
    """Makes the text from the aggregate that an event belongs to."""

    def __init__(
        self,
        event_type: type[E],
        aggregate: type[BaseModel],
        content: Callable[[Any], str | None],
        key: Source[E] | None,
    ) -> None:
        super().__init__(event_type, key)
        self.aggregate = aggregate
        self.content = content


class _Deletion[E](Handler[E]):
    """Deletes the row."""


class VectorProjection(TableProjection):
    """Keeps a table of texts and the vectors that a model makes from them::

        class ProductVectors(VectorProjection):
            table_name = "product_vectors"

            def __init__(self, embed: Embedder) -> None:
                super().__init__(embed, dimensions=1536)
                self.map(ProductCreated, lambda event: f"{event.name} {event.description}")
                self.delete(ProductDeleted)

        store.projections.add(ProductVectors(embed), ProjectionLifecycle.ASYNC)
        await session.vector_projection_search(ProductVectors, vector, limit=5)

    `embed` receives a list of texts, and returns a vector for each. It is only called for texts that have changed. This
    is better done by the async daemon, because every save waits for an inline projection.

    There is one row for each stream, or for each value of a key. The table is that of .NET, in the schema of the store.
    """

    table_name: str

    def __init__(self, embed: Embedder, *, dimensions: int, key_type: type[UUID | str | int] | None = None) -> None:
        """`key_type` is the type of the keys, if they are not ids of streams."""
        if not isinstance(getattr(self, "table_name", None), str):
            raise ConfigurationError(f"{type(self).__name__} needs a class attribute `table_name`")
        if dimensions < 1:
            raise ConfigurationError(f"{type(self).__name__} needs the number of dimensions")
        self.dimensions = dimensions
        self._embed = embed
        self._key_type = key_type
        self._handlers: dict[type, _Text[Any] | _AggregateText[Any] | _Deletion[Any]] = {}
        self._with_own_key: set[type] = set()

    def map[E](self, event_type: type[E], content: Source[E], *, key: Source[E] | None = None) -> None:
        """Say where the text is in events of this type: in a field, or in what a function returns.

        Functions receive the data of the event, or the event with metadata if the type is ``Event[ProductCreated]``.
        If one returns `None`, the event changes nothing. The key decides which row the event belongs to, if that is not
        the id of its stream.
        """
        self._handle(_Text(event_type, content, key), key)

    def map_from_aggregate[T: BaseModel](
        self,
        aggregate: type[T],
        content: Callable[[T], str | None],
        event_types: Iterable[type],
        *,
        key: Source[Any] | None = None,
    ) -> None:
        """Make the text from the current state of an aggregate, after any event of these types::

            self.map_from_aggregate(Note, lambda note: f"{note.title} {note.body}", [NoteWritten, NoteRenamed])

        Use this if one event does not have all of the text. The key must find the id of the stream.
        """
        for event_type in event_types:
            self._handle(_AggregateText(event_type, aggregate, content, key), key)

    def delete[E](self, event_type: type[E], *, key: Source[E] | None = None) -> None:
        """Let events of this type delete their row."""
        self._handle(_Deletion(event_type, key), key)

    def _handle(self, handler: _Text[Any] | _AggregateText[Any] | _Deletion[Any], key: Source[Any] | None) -> None:
        if handler.event_type in self._handlers:
            raise ConfigurationError(f"{type(self).__name__} handles {handler.event_type.__name__} twice")
        self._handlers[handler.event_type] = handler
        if key is not None:
            self._with_own_key.add(handler.event_type)

    @override
    def prepare(self, options: StoreOptions) -> None:
        name = type(self).__name__
        if all(isinstance(handler, _Deletion) for handler in self._handlers.values()):
            raise ConfigurationError(f"{name} has no events with text")
        deletions = [kind for kind, handler in self._handlers.items() if isinstance(handler, _Deletion)]
        if any(kind not in deletions for kind in self._with_own_key):
            for kind in deletions:
                if kind not in self._with_own_key:
                    raise ConfigurationError(
                        f"{name} has keys from events, but {kind.__name__} deletes the row with the id of its stream;"
                        " give it a key too"
                    )
        stream_type = UUID if options.stream_identity is StreamIdentity.GUID else str
        key_type = self._key_type or stream_type
        if key_type is not stream_type and len(self._with_own_key) < len(self._handlers):
            raise ConfigurationError(f"{name} needs a key for every event type, because no stream id is a {key_type}")
        tenant = sa.Column("tenant_id", sa.String, primary_key=True, server_default=DEFAULT_TENANT)
        self.table = sa.Table(
            self.table_name,
            sa.MetaData(),
            *([tenant] if options.tenancy is TenancyStyle.CONJOINED else []),
            sa.Column("id", _KEY_TYPES[key_type], primary_key=True, autoincrement=False),
            sa.Column("embedding", Vector(self.dimensions), nullable=False),
            sa.Column("content_text", sa.String),
            sa.Column("content_hash", sa.String, nullable=False),
            sa.Column("metadata", JSONB),
            sa.Column("last_updated", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        )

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
        # Only the last text counts, because nobody could see the others.
        texts: dict[Any, object] = {}
        aggregates: dict[Any, _AggregateText[Any]] = {}
        deleted: set[Any] = set()
        for event in events:
            handler = self._handlers.get(type(event.data))
            if handler is None:
                continue
            key = handler.key(event)
            if isinstance(handler, _Deletion):
                deleted.add(key)
            elif isinstance(handler, _AggregateText):
                aggregates[key] = handler
            elif (text := handler.content(event)) is not None:
                texts[key] = text
                aggregates.pop(key, None)
            if isinstance(handler, _Deletion):
                texts.pop(key, None)
                aggregates.pop(key, None)
        for key, handler in aggregates.items():
            stream_id: StreamId = key
            aggregate = await session.events.aggregate_stream(handler.aggregate, stream_id)
            texts[key] = None if aggregate is None else handler.content(aggregate)
        await self._delete(connection, schema, session.tenant_id, list(deleted))
        wanted = {key: str(text) for key, text in texts.items() if text is not None and str(text).strip()}
        await self._write(connection, schema, session.tenant_id, wanted)

    async def _delete(self, connection: AsyncConnection[Any], schema: str, tenant: str, keys: list[Any]) -> None:
        if keys:
            query = sql.SQL("delete from {} where {} and id = any(%(keys)s)")
            await connection.execute(
                query.format(self.location(schema), self._of_tenant), {"keys": keys, "tenant": tenant}
            )

    async def _write(self, connection: AsyncConnection[Any], schema: str, tenant: str, texts: dict[Any, str]) -> None:
        """Replace those whose text has changed."""
        if not texts:
            return
        table = self.location(schema)
        query = sql.SQL("select id, content_hash from {} where {} and id = any(%(keys)s)")
        cursor = await connection.execute(query.format(table, self._of_tenant), {"keys": list(texts), "tenant": tenant})
        known: dict[Any, str] = dict(await cursor.fetchall())
        hashes = {key: hashlib.sha256(text.encode()).hexdigest() for key, text in texts.items()}
        # Older versions of .NET wrote them in upper case.
        changed = [key for key in texts if known.get(key, "").lower() != hashes[key]]
        if not changed:
            return
        vectors = await self._embed([texts[key] for key in changed])
        if [len(vector) for vector in vectors] != [self.dimensions] * len(changed):
            raise ValueError(
                f"the model of {self.name} must return one vector with {self.dimensions} dimensions for each text"
            )
        conjoined = "tenant_id" in self.table.columns
        statement = sql.SQL(
            "insert into {table} ({tenant_column}id, embedding, content_text, content_hash, last_updated)"
            " values ({tenant}%(key)s, %(vector)s::vector, %(text)s, %(hash)s, now())"
            " on conflict ({tenant_column}id) do update set embedding = excluded.embedding,"
            " content_text = excluded.content_text, content_hash = excluded.content_hash, last_updated = now()"
        ).format(
            table=table,
            tenant_column=sql.SQL("tenant_id, " if conjoined else ""),
            tenant=sql.SQL("%(tenant)s, " if conjoined else ""),
        )
        async with connection.cursor() as writer:
            await writer.executemany(
                statement,
                [
                    {
                        "key": key,
                        "vector": vector_text(vector),
                        "text": texts[key],
                        "hash": hashes[key],
                        "tenant": tenant,
                    }
                    for key, vector in zip(changed, vectors, strict=True)
                ],
            )

    async def search(
        self,
        connection: AsyncConnection[Any],
        schema: str,
        tenant: str,
        vector: Iterable[float],
        limit: int,
        distance: VectorDistance,
    ) -> list[VectorTextMatch]:
        numbers = [float(number) for number in vector]
        if len(numbers) != self.dimensions:
            raise ConfigurationError(f"the vector has {len(numbers)} dimensions, but {self.name} has {self.dimensions}")
        query = sql.SQL(
            "select id, embedding {} %(vector)s::vector as distance, content_text from {} where {}"
            " order by distance limit %(limit)s"
        ).format(sql.SQL(distance.value), self.location(schema), self._of_tenant)
        cursor = await connection.execute(query, {"vector": vector_text(numbers), "limit": limit, "tenant": tenant})
        return [VectorTextMatch(*row) for row in await cursor.fetchall()]

    @property
    def _of_tenant(self) -> sql.SQL:
        return sql.SQL("tenant_id = %(tenant)s" if "tenant_id" in self.table.columns else "true")


_KEY_TYPES: dict[type, type[sa.types.TypeEngine[Any]]] = {UUID: sa.Uuid, str: sa.String, int: sa.BigInteger}
