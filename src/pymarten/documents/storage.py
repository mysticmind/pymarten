"""What the sessions of a store share about documents."""

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime
from typing import Any, Protocol
from uuid import UUID

import psycopg
import sqlalchemy as sa
from pydantic import BaseModel, RootModel

from pymarten.documents.expressions import MartenDialect
from pymarten.documents.mapping import BINARY_COLUMN, DocumentMapping, DocumentRegistry, as_declared, field_type, plain
from pymarten.documents.table import DocumentTable, open_table
from pymarten.errors import ConfigurationError
from pymarten.liveness import Lifeline
from pymarten.metadata import Metadata
from pymarten.options import StoreOptions
from pymarten.partitioning import Hypertable
from pymarten.schema.flat_tables import open_flat_table
from pymarten.schema.natural_keys import open_key_table
from pymarten.schema.slice_index import open_slice_index
from pymarten.serialization import JsonSerializer

type DocumentId = UUID | str | int | date | RootModel[Any]
"""The id of a document. A `RootModel` gives the ids of one type a class of their own."""

_VERSION = "__pymarten_version__"
"""Where a document keeps the version it was loaded with, next to its fields but not one of them."""


class _Sequence:
    """Hands out numeric ids from blocks that are reserved in `mt_hilo`, as .NET does."""

    def __init__(self, block: int) -> None:
        self._block = block
        self._lock = asyncio.Lock()
        self._next = 0
        self._end = 0

    async def next(self, lifeline: Lifeline, schema: str, entity: str) -> int:
        async with self._lock:
            if self._next == self._end:
                # Not from the pool, for the reason given below, and not undone if a save fails.
                async with await lifeline.connect() as connection:
                    query = psycopg.sql.SQL("select {}(%s)").format(psycopg.sql.Identifier(schema, "mt_get_next_hi"))
                    [[block]] = await (await connection.execute(query, (entity,))).fetchall()
                # If the commit fails, another process gets the same block.
                self._next, self._end = block * self._block + 1, (block + 1) * self._block + 1
            self._next += 1
            return self._next - 1


class _Creator(Protocol):
    def own_objects(self) -> Sequence[object]: ...
    async def create_own_objects(self) -> None: ...


class DocumentStorage:
    """Finds the table of each document type, and converts between rows and documents."""

    def __init__(
        self,
        lifeline: Lifeline,
        options: StoreOptions,
        registry: DocumentRegistry,
        serializer: JsonSerializer,
        creator: _Creator,
    ) -> None:
        self.options = options
        self.registry = registry
        self.serializer = serializer
        self.dialect = MartenDialect(
            options.schema, serializer, options.stream_identity, ngrams_without_accents=options.ngrams_without_accents
        )
        self._lifeline = lifeline
        self._lock = asyncio.Lock()
        self._tables: dict[type[BaseModel], DocumentTable[Any]] = {}
        self._flat_tables: set[sa.Table] = set()
        self._key_tables: set[str] = set()
        self._slice_indexes: set[str] = set()
        self._creator = creator
        self._own_objects: Sequence[object] = ()
        """Those that are known to exist."""
        self._sequences: dict[str, _Sequence] = {}

    async def table[T: BaseModel](self, model: type[T]) -> DocumentTable[T]:
        """The table of a document type, created or checked when it is first needed."""
        if model in self._tables:
            return self._tables[model]
        mapping = self.registry.mapping_for(model)
        if mapping.root is not model:
            shared = await self.table(mapping.root)
            self._tables[model] = replace(shared, mapping=mapping)
            return self._tables[model]
        async with self._lock:
            if model not in self._tables:
                # Not from the pool, because every connection in it may belong to a session that waits for this.
                async with await self._lifeline.connect() as connection:
                    table = await open_table(connection, self.registry, mapping, self.options, self.serializer)
                # Only now that it is committed can other connections see it.
                self._tables[model] = table
        return self._tables[model]

    def forget_tables(self) -> None:
        """Look at every table again when it is next used."""
        self._tables.clear()
        self._flat_tables.clear()
        self._key_tables.clear()
        self._slice_indexes.clear()
        self._own_objects = ()

    async def flat_table(self, table: sa.Table, hypertable: Hypertable | None = None) -> None:
        """Create or check the table of a projection, when it is first needed."""
        async with self._lock:
            if table not in self._flat_tables:
                async with await self._lifeline.connect() as connection:
                    await open_flat_table(connection, table, self.options, hypertable)
                self._flat_tables.add(table)

    async def own_objects(self) -> None:
        """Create or update `schema_objects` of the store and of projections, before SQL that could need them runs."""
        if self._own_objects == (wanted := self._creator.own_objects()):
            return
        async with self._lock:
            if self._own_objects != wanted:
                await self._creator.create_own_objects()
                self._own_objects = wanted

    async def key_table(self, name: str, column_type: str) -> None:
        """Create or check the table of a natural key, when it is first needed."""
        if name in self._key_tables:
            return
        async with self._lock:
            if name not in self._key_tables:
                async with await self._lifeline.connect() as connection:
                    await open_key_table(connection, name, column_type, self.options)
                self._key_tables.add(name)

    async def slice_index(self, name: str, id_type: str) -> None:
        """Create or check the slice index of a projection, when it is first needed."""
        async with self._lock:
            if name not in self._slice_indexes:
                async with await self._lifeline.connect() as connection:
                    await open_slice_index(connection, name, id_type, self.options)
                self._slice_indexes.add(name)

    async def next_id(self, mapping: DocumentMapping[Any]) -> int:
        entity = mapping.sequence_name
        # As in .NET, the first type decides for all that share a sequence.
        sequence = self._sequences.setdefault(entity, _Sequence(mapping.hilo.max_lo))
        return await sequence.next(self._lifeline, self.options.schema, entity)

    async def raise_next_id(self, mapping: DocumentMapping[Any], floor: int) -> None:
        """Only assign numeric ids above `floor` from now on. Other processes first use up what they have reserved."""
        # This makes sure that there is a row to change.
        await self.next_id(mapping)
        entity = mapping.sequence_name
        query = psycopg.sql.SQL("update {} set hi_value = greatest(hi_value, %s) where entity_name = %s")
        async with await self._lifeline.connect() as connection:
            table = psycopg.sql.Identifier(self.options.schema, "mt_hilo")
            # As in .NET, the next block is the one after this.
            await connection.execute(query.format(table), (-(-floor // mapping.hilo.max_lo), entity))
        del self._sequences[entity]

    def read[T: BaseModel](self, table: DocumentTable[T], row: Sequence[Any]) -> T:
        """A document from its JSON and the columns in `table.selected`."""
        text, *values = row
        mapping = table.mapping
        columns = dict(zip(table.selected, values, strict=True))
        model: Any = mapping.class_of(columns["mt_doc_type"]) if mapping.hierarchy else mapping.model
        document: T = self.serializer.load_document(
            model, text, {mapping.binary_field: columns[BINARY_COLUMN]} if mapping.binary_field else {}
        )
        if "mt_version" in columns:
            remember_version(mapping, document, columns["mt_version"])
        if mapping.soft_deleted:
            _set_field(document, "deleted", columns["mt_deleted"])
            deleted_at: datetime | None = columns["mt_deleted_at"]
            _set_field(document, "deleted_at", deleted_at)
        show_metadata(mapping, document, columns)
        return document


def _set_field(document: BaseModel, field: str, value: object) -> None:
    if field in type(document).model_fields:
        # Directly, because the model may be frozen.
        document.__dict__[field] = value


def show_metadata(mapping: DocumentMapping[Any], document: BaseModel, columns: Mapping[str, Any]) -> None:
    """Fill in the fields of a document that are for metadata, as far as that is given."""
    for name, marker in mapping.metadata_fields.items():
        field = type(document).model_fields.get(name)
        if field is None or marker.value not in columns:
            continue
        value = columns[marker.value]
        if isinstance(value, datetime):
            value = value.astimezone(UTC)
        elif value is None and not field.is_required():
            value = field.get_default(call_default_factory=True)
        _set_field(document, name, value)


def show_deleted(mapping: DocumentMapping[Any], document: BaseModel) -> None:
    """Note in a document that it was deleted just now, unless it says already that it is deleted."""
    values = {Metadata.DELETED: True, Metadata.DELETED_AT: datetime.now(UTC)}
    markers = {"deleted": Metadata.DELETED, "deleted_at": Metadata.DELETED_AT, **mapping.metadata_fields}
    fields = {name: values[marker] for name, marker in markers.items() if marker in values}
    if not any(getattr(document, name, None) for name in fields):
        for name, value in fields.items():
            _set_field(document, name, value)


def set_id(mapping: DocumentMapping[Any], document: BaseModel, value: DocumentId) -> None:
    _set_field(document, mapping.id_field, as_declared(type(document), mapping.id_field, value))


def remember_version(mapping: DocumentMapping[Any], document: BaseModel, version: UUID | int) -> None:
    """Note which version of the document this is, in its version field if it has one."""
    if mapping.version_field:
        _set_field(document, mapping.version_field, version)
    else:
        document.__dict__[_VERSION] = version


def known_version(mapping: DocumentMapping[Any], document: BaseModel) -> UUID | int | None:
    """The version the document was loaded or saved with."""
    if not mapping.version_field:
        version: UUID | int | None = document.__dict__.get(_VERSION)
        return version
    version = getattr(document, mapping.version_field)
    return version if version and version != UUID(int=0) else None


def has_numeric_id(mapping: DocumentMapping[Any]) -> bool:
    return field_type(mapping.model, mapping.id_field)[0] is int


async def assign_number(storage: DocumentStorage, mapping: DocumentMapping[Any], document: BaseModel) -> None:
    """Give a document an id with the next number, if that is how its type gets ids and it has none."""
    current = mapping.id_of(document)
    if mapping.identity_key:
        if not current:
            set_id(mapping, document, f"{mapping.alias}/{await storage.next_id(mapping)}")
    elif has_numeric_id(mapping) and (current is None or current <= 0):
        set_id(mapping, document, await storage.next_id(mapping))


def check_id(mapping: DocumentMapping[Any], value: object) -> Any:  # noqa: ANN401
    """The stored form of an id that a user gave, which must be of the declared type."""
    if not mapping.is_declared_id(value):
        raise ConfigurationError(
            f"{value!r} is not an id of {mapping.model.__name__}, which are of type {mapping.id_name}"
        )
    return plain(value)
