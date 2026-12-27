"""The table of a document type: its definition, and the SQL that writes to it."""

from dataclasses import dataclass
from functools import cached_property
from typing import Any

from psycopg import AsyncConnection, sql

from pymarten.documents.expressions import DOCUMENT, column_type, value_sql
from pymarten.documents.index_sql import index_statements
from pymarten.documents.indexes import VectorIndex
from pymarten.documents.mapping import (
    BINARY_COLUMN,
    ROOT_TYPE,
    CascadeAction,
    Concurrency,
    DocumentMapping,
    DocumentRegistry,
    ForeignKey,
)
from pymarten.errors import ConfigurationError, SchemaMismatchError
from pymarten.metadata import Metadata
from pymarten.naming import shorten
from pymarten.options import AutoCreate, StoreOptions
from pymarten.schema.creation import document_functions, numeric_ids, table_exists
from pymarten.schema.migration import Reference, SchemaPart, bring_up_to_date
from pymarten.schema.snapshot import TEMPORARY
from pymarten.serialization import JsonSerializer

_TIMESTAMP = "timestamp with time zone"
_METADATA = {
    "mt_created_at": f"{_TIMESTAMP} null default (transaction_timestamp())",
    "correlation_id": "varchar null",
    "causation_id": "varchar null",
    "last_modified_by": "varchar null",
    "headers": "jsonb null",
}
_SOFT_DELETE = {"mt_deleted": "boolean null default false", "mt_deleted_at": f"{_TIMESTAMP} null"}
_BUILT_IN = {
    *("tenant_id", "id", "data", "mt_last_modified", "mt_version", "mt_dotnet_type", "mt_doc_type"),
    *_METADATA,
    *_SOFT_DELETE,
}


def document_parts(
    registry: DocumentRegistry, mapping: DocumentMapping[Any], options: StoreOptions, serializer: JsonSerializer
) -> list[SchemaPart]:
    """All that a document type needs in the database, including the tables that it has foreign keys to."""
    tables = {mapping.table: mapping}
    waiting = [mapping]
    while waiting:
        for found in registry.referenced_by(waiting.pop()):
            if found.table not in tables:
                tables[found.table] = found
                waiting.append(found)
    numbered = any(found.id_type in ("integer", "bigint") for found in tables.values())
    return [
        document_functions(options),
        *([numeric_ids()] if numbered else []),
        *(document_table(registry, found, serializer) for found in tables.values()),
    ]


def _reference(
    registry: DocumentRegistry, mapping: DocumentMapping[Any], key: ForeignKey, serializer: JsonSerializer
) -> Reference:
    column = "id" if key.field == mapping.id_field else key.field.replace(".", "_").lower()
    if isinstance(key.references, str):
        *target, linked = key.references.split(".")
        columns, links = [column], [linked]
    else:
        other = registry.table_of(key.references)
        both = f"{mapping.model.__name__}.{key.field} cannot refer to {key.references.__name__}"
        own_type = mapping.id_type if column == "id" else column_type(mapping, key.field, serializer)
        if own_type != other.id_type and not {own_type, other.id_type} <= {"integer", "bigint"}:
            raise ConfigurationError(f"{both}, whose ids are of type {other.id_type}, not {own_type}")
        if other.conjoined and not mapping.conjoined:
            raise ConfigurationError(f"{both}, which is multi-tenant, so its ids are not unique")
        tenant = ["tenant_id"] if other.conjoined else []
        target, columns, links = [other.table], [*tenant, column], [*tenant, "id"]
    actions = [
        f" on {event} {action.value}".upper()
        for event, action in (("update", key.on_update), ("delete", key.on_delete))
        if action is not CascadeAction.NO_ACTION
    ]
    name = key.name or shorten(f"{mapping.table}_{'_'.join(columns)}_fkey")
    return Reference(name, tuple(columns), tuple(target), tuple(links), "".join(actions))


def document_table(registry: DocumentRegistry, mapping: DocumentMapping[Any], serializer: JsonSerializer) -> SchemaPart:
    """The table and its indexes, equivalent to those of .NET Marten."""
    table = f"{TEMPORARY}.{mapping.table}"
    key = ("tenant_id", "id") if mapping.conjoined else ("id",)
    dotnet_type = {"mt_dotnet_type": "varchar null"}
    if mapping.concurrency is Concurrency.REVISIONS:
        version = {**dotnet_type, "mt_version": f"{mapping.version_type} not null default 0"}
    else:
        generated = "(md5(random()::text || clock_timestamp()::text)::uuid)"
        version = {"mt_version": f"uuid not null default {generated}", **dotnet_type}
    columns = {
        **({"tenant_id": "varchar not null default '*DEFAULT*'"} if mapping.conjoined else {}),
        "id": f"{mapping.id_type} not null",
        "data": "jsonb not null",
        "mt_last_modified": f"{_TIMESTAMP} null default (transaction_timestamp())",
        **version,
        **{name: definition for name, definition in _METADATA.items() if Metadata(name) in mapping.metadata},
        **{
            column: f"{column_type(mapping, path, serializer)} null"
            for column, path in mapping.duplicated_columns.items()
        },
        **({"mt_doc_type": f"varchar null default '{ROOT_TYPE}'"} if mapping.hierarchy else {}),
        **(_SOFT_DELETE if mapping.soft_deleted else {}),
        **({BINARY_COLUMN: "bytea null"} if mapping.binary_field else {}),
    }
    body = ", ".join(f"{name} {definition}" for name, definition in columns.items())
    key_name = shorten(f"pkey_{mapping.table}_{'_'.join(key)}")
    primary_key = f"constraint {key_name} primary key ({', '.join(key)})"

    references = tuple(_reference(registry, mapping, key, serializer) for key in mapping.foreign_keys)
    if len({reference.name for reference in references}) < len(references):
        raise ConfigurationError(f"two foreign keys of {mapping.model.__name__} have the same name; give one another")
    return SchemaPart(
        (f"create table {table} ({body}, {primary_key})", *index_statements(mapping, serializer)),
        table=mapping.table,
        refills={
            column: value_sql(mapping, path, serializer, TEMPORARY)
            for column, path in mapping.duplicated_columns.items()
        },
        ignored_indexes=mapping.ignored_indexes,
        references=references,
        extensions=frozenset({"vector"} if any(isinstance(i, VectorIndex) for i in mapping.indexes) else ()),
    )


async def open_table[T: Any](
    connection: AsyncConnection[Any],
    registry: DocumentRegistry,
    mapping: DocumentMapping[T],
    options: StoreOptions,
    serializer: JsonSerializer,
) -> DocumentTable[T]:
    """Find the table, create or update it if the options allow, and check that it fits the mapping."""
    if options.auto_create is not AutoCreate.CREATE_ONLY or not await table_exists(
        connection, options.schema, mapping.table
    ):
        parts = document_parts(registry, mapping, options, serializer)
        await bring_up_to_date(connection, options.schema, parts, options.auto_create)

    query = """
        select attname, format_type(atttypid, null) from pg_attribute
        join pg_class c on c.oid = attrelid join pg_namespace n on n.oid = c.relnamespace
        where n.nspname = %s and c.relname = %s and c.relkind in ('r', 'p') and attnum > 0 and not attisdropped
    """
    cursor = await connection.execute(query, (options.schema, mapping.table))
    columns = dict(await cursor.fetchall())
    if not columns:
        raise SchemaMismatchError(
            f"schema {options.schema!r} has no table {mapping.table}; create it, or let PyMarten do so with"
            " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )
    if problems := list(_problems(mapping, columns)):
        raise SchemaMismatchError(f"{mapping.table} does not fit {mapping.model.__name__}: {'; '.join(problems)}")
    return DocumentTable(mapping, options.schema, frozenset(columns))


def _problems(mapping: DocumentMapping[Any], columns: dict[str, str]) -> list[str]:
    def has(column: str) -> bool:
        return column in columns

    problems = []
    id_type = "character varying" if mapping.id_type == "varchar" else mapping.id_type
    # Either integer type can hold the ids that the model allows.
    integers = {"integer", "bigint"}
    if columns["id"] != id_type and not {columns["id"], id_type} <= integers:
        problems.append(f"its ids are of type {columns['id']}, not {id_type}")
    if has("tenant_id") != mapping.conjoined:
        problems.append(f"it is {'' if has('tenant_id') else 'not '}multi-tenant")
    if has("mt_deleted") != mapping.soft_deleted:
        problems.append(f"it {'uses' if has('mt_deleted') else 'does not use'} soft deletes")
    revisions = columns.get("mt_version") in integers
    if revisions != (mapping.concurrency is Concurrency.REVISIONS):
        problems.append(f"it {'uses' if revisions else 'does not use'} numeric revisions")
    if not has("mt_version") and mapping.concurrency is not Concurrency.NONE:
        problems.append("it has no version column")
    if has("mt_doc_type") != (mapping.hierarchy is not None):
        problems.append(f"it {'has' if has('mt_doc_type') else 'does not have'} a column for subclasses")
    duplicated = {*mapping.duplicated_columns, *([BINARY_COLUMN] if mapping.binary_field else [])}
    needed = duplicated | {marker.value for marker in mapping.metadata_fields.values()}
    if missing := needed - columns.keys():
        problems.append(f"it has no column {', '.join(sorted(missing))}")
    # Writing without these would leave .NET with empty or stale values.
    if extra := columns.keys() - _BUILT_IN - duplicated:
        problems.append(f"it has more columns than were registered: {', '.join(sorted(extra))}")
    return problems


@dataclass(frozen=True)
class DocumentTable[T: Any]:
    """A table that exists, with the SQL to write to it. The SQL takes named parameters."""

    mapping: DocumentMapping[T]
    schema: str
    columns: frozenset[str]

    @property
    def name(self) -> str:
        return f"{self.schema}.{self.mapping.table}"

    @cached_property
    def selected(self) -> tuple[str, ...]:
        """The columns that are read along with a document's JSON."""
        version = ("mt_version",) if self.mapping.concurrency is not Concurrency.NONE else ()
        doc_type = ("mt_doc_type",) if self.mapping.hierarchy else ()
        soft_delete = _SOFT_DELETE if self.mapping.soft_deleted else ()
        metadata = (marker.value for marker in self.mapping.metadata_fields.values())
        binary = (BINARY_COLUMN,) if self.mapping.binary_field else ()
        return tuple(dict.fromkeys((*doc_type, *version, *soft_delete, *metadata, *binary)))

    @cached_property
    def _values(self) -> dict[str, str]:
        """What a new row holds, by column."""
        values = {
            "tenant_id": "%(tenant)s",
            "id": "%(id)s",
            "data": "%(data)s::jsonb",
            "mt_version": "case when %(revision)s = 0 then 1 else %(revision)s end"
            if self.mapping.concurrency is Concurrency.REVISIONS
            else "%(version)s",
            "mt_dotnet_type": "%(dotnet_type)s",
            "mt_last_modified": "transaction_timestamp()",
            "correlation_id": "%(correlation_id)s",
            "causation_id": "%(causation_id)s",
            "last_modified_by": "%(last_modified_by)s",
            "headers": "%(headers)s::jsonb",
            **{column: f"%({column})s" for column in self.mapping.duplicated_columns},
            "mt_doc_type": "%(doc_type)s",
            "mt_deleted": "false",
            "mt_deleted_at": "null",
            BINARY_COLUMN: "%(binary)s",
        }
        return {column: value for column, value in values.items() if column in self.columns}

    def _changes(self, *, excluded: bool) -> str:
        """The assignments that replace a row."""
        values = {column: value for column, value in self._values.items() if column not in ("tenant_id", "id")}
        changes = {column: f"excluded.{column}" if excluded else value for column, value in values.items()}
        if "mt_dotnet_type" in changes:
            # Do not erase what .NET wrote.
            changes["mt_dotnet_type"] = f"coalesce({changes['mt_dotnet_type']}, {self.name}.mt_dotnet_type)"
        if self.mapping.concurrency is Concurrency.REVISIONS:
            changes["mt_version"] = f"case when %(revision)s = 0 then {self.name}.mt_version + 1 else %(revision)s end"
        return ", ".join(f"{column} = {value}" for column, value in changes.items())

    @cached_property
    def copied(self) -> dict[str, str]:
        """What a new row gets that is copied. The other columns have a default."""
        values = {
            "tenant_id": "tenant",
            "mt_version": "first_revision" if self.mapping.concurrency is Concurrency.REVISIONS else "version",
            "mt_dotnet_type": "dotnet_type",
            "mt_doc_type": "doc_type",
            BINARY_COLUMN: "binary",
        }
        defaults = {"mt_last_modified", *_SOFT_DELETE}
        return {column: values.get(column, column) for column in self._values if column not in defaults}

    def _merge(self, change: str) -> sql.SQL:
        """Copies documents from a temporary table that has them."""
        columns = ", ".join(self.copied)
        key = "tenant_id, id" if self.mapping.conjoined else "id"
        query = f"insert into {self.name} ({columns}) select {columns} from {{staging}} on conflict ({key}) do {change}"
        return _sql(query)

    @cached_property
    def merge_new(self) -> sql.SQL:
        return self._merge("nothing")

    @cached_property
    def merge_all(self) -> sql.SQL:
        changes = self._changes(excluded=True)
        return self._merge(f"update set {changes.replace('%(revision)s', '0')}")

    @cached_property
    def merge_matching(self) -> sql.SQL:
        if self.mapping.concurrency is Concurrency.NONE:
            return self.merge_all
        changes = self._changes(excluded=True).replace("%(revision)s", "0")
        tenant = "s.tenant_id = excluded.tenant_id and " if self.mapping.conjoined else ""
        expected = f"select s.mt_expected_version from {{staging}} s where {tenant}s.id = excluded.id"
        return self._merge(f"update set {changes} where {self.name}.mt_version = ({expected})")

    @cached_property
    def _guard(self) -> str | None:
        match self.mapping.concurrency:
            case Concurrency.OPTIMISTIC:
                return f"{self.name}.mt_version = %(expected)s::uuid"
            case Concurrency.REVISIONS:
                return f"(%(revision)s = 0 or {self.name}.mt_version < %(revision)s)"
            case Concurrency.NONE:
                return None

    @cached_property
    def _returning(self) -> str:
        return f"returning {'id' if self._guard is None else 'mt_version'}"

    @cached_property
    def _insert_into(self) -> str:
        return f"insert into {self.name} ({', '.join(self._values)}) values ({', '.join(self._values.values())})"

    @cached_property
    def _key(self) -> str:
        return "tenant_id = %(tenant)s and id = %(id)s" if self.mapping.conjoined else "id = %(id)s"

    def _upsert(self, where: str) -> sql.SQL:
        key = "tenant_id, id" if self.mapping.conjoined else "id"
        changes = self._changes(excluded=True)
        return _sql(f"{self._insert_into} on conflict ({key}) do update set {changes}{where} {self._returning}")

    @cached_property
    def upsert(self) -> sql.SQL:
        return self._upsert(f" where {self._guard}" if self._guard else "")

    @cached_property
    def overwrite(self) -> sql.SQL:
        return self._upsert("")

    @cached_property
    def insert(self) -> sql.SQL:
        key = "tenant_id, id" if self.mapping.conjoined else "id"
        return _sql(f"{self._insert_into} on conflict ({key}) do nothing {self._returning}")

    @cached_property
    def update(self) -> sql.SQL:
        where = f"{self._key} and {self._guard}" if self._guard else self._key
        return _sql(f"update {self.name} set {self._changes(excluded=False)} where {where} {self._returning}")

    def refresh(self, serializer: JsonSerializer) -> sql.SQL:
        """Copies fields of some documents to their duplicated columns again."""
        changes = ", ".join(
            f"{column} = {value_sql(self.mapping, path, serializer, self.schema)}"
            for column, path in self.mapping.duplicated_columns.items()
        ).replace("%", "%%")
        tenant = "tenant_id = %(tenant)s and " if self.mapping.conjoined else ""
        return _sql(f"update {self.name} set {changes} where {tenant}id = any(%(ids)s)")

    @cached_property
    def hard_delete(self) -> sql.SQL:
        return _sql(f"delete from {self.name} where {self._key}")

    @cached_property
    def delete(self) -> sql.SQL:
        if not self.mapping.soft_deleted:
            return self.hard_delete
        return _sql(
            f"update {self.name} set mt_deleted = true, mt_deleted_at = now() where {self._key} and mt_deleted = false"
        )

    @cached_property
    def load(self) -> sql.SQL:
        """Documents by id."""
        tenant = f"{DOCUMENT}.tenant_id = %(tenant)s and " if self.mapping.conjoined else ""
        columns = ", ".join([f"{DOCUMENT}.data::text", *(f"{DOCUMENT}.{column}" for column in self.selected)])
        return _sql(
            f"select {columns} from {self.name} as {DOCUMENT} where {tenant}{DOCUMENT}.id = any(%(ids)s)"
            f"{f' and {self.narrowing}' if self.narrowing else ''}"
        )

    @property
    def narrowing(self) -> str | None:
        """The condition that finds only a subclass, if this is for one."""
        names = self.mapping.narrowed_to
        if names is None:
            return None
        return f"{DOCUMENT}.mt_doc_type in ({', '.join(f"'{name}'" for name in names)})"


def _sql(text: str) -> sql.SQL:
    # Built from checked names only; every value is a parameter.
    return sql.SQL(text)
