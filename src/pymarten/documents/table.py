"""The table of a document type: its definition, and the SQL that writes to it."""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from functools import cached_property, partial
from typing import Any

from psycopg import AsyncConnection, sql

from pymarten.documents.expressions import DOCUMENT, column_type, copy_sql
from pymarten.documents.index_sql import concurrent_names, index_statements
from pymarten.documents.indexes import SpatialIndex, VectorIndex
from pymarten.documents.mapping import (
    BINARY_COLUMN,
    ROOT_TYPE,
    CascadeAction,
    Concurrency,
    DocumentMapping,
    DocumentRegistry,
    ForeignKey,
    plain,
)
from pymarten.errors import ConfigurationError, SchemaMismatchError
from pymarten.metadata import Metadata
from pymarten.naming import MAX_IDENTIFIER, column_name, shorten
from pymarten.options import AutoCreate, StoreOptions
from pymarten.partitioning import Hypertable, ManagedTenantPartitions, PartitionOwner
from pymarten.row_security import policy_statements
from pymarten.schema.creation import document_functions, numeric_ids, table_exists
from pymarten.schema.migration import Reference, SchemaPart, bring_up_to_date
from pymarten.schema.parameters import written
from pymarten.schema.partitions import create_partitioned
from pymarten.schema.snapshot import TEMPORARY
from pymarten.schema.tenants import bounds_of, open_registry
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
    registry: DocumentRegistry,
    mapping: DocumentMapping[Any],
    options: StoreOptions,
    serializer: JsonSerializer,
    tenants: Mapping[str, str],
) -> list[SchemaPart]:
    """All that a document type needs in the database, including the tables that it has foreign keys to.

    `tenants` are those with partitions of their own.
    """
    tables = {mapping.location: mapping}
    waiting = [mapping]
    while waiting:
        for found in registry.referenced_by(waiting.pop()):
            if found.location not in tables:
                tables[found.location] = found
                waiting.append(found)
    numbered = any(found.id_type in ("integer", "bigint") or found.identity_key for found in tables.values())
    return [
        document_functions(options),
        *([numeric_ids()] if numbered else []),
        *(document_table(registry, found, serializer, tenants) for found in tables.values()),
    ]


def _reference(
    registry: DocumentRegistry, mapping: DocumentMapping[Any], key: ForeignKey, serializer: JsonSerializer
) -> Reference:
    column = "id" if key.field == mapping.id_field else key.field.replace(".", "_").lower()
    if isinstance(key.references, str):
        moving = None
        *target, linked = key.references.split(".")
        target = target if len(target) > 1 else [mapping.functions_schema, *target]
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
        target, columns, links = list(other.location), [*tenant, column], [*tenant, "id"]
        moving = other.moving_column
        if (
            moving
            and moving not in mapping.duplicated_columns
            and not (moving == "mt_deleted" and mapping.soft_deleted)
        ):
            raise ConfigurationError(f"{both}, whose partitions are by {moving}, because it has no such column")
    actions = [
        f" on {event} {action.value}".upper()
        for event, action in (("update", key.on_update), ("delete", key.on_delete))
        if action is not CascadeAction.NO_ACTION
    ]
    name = key.name or shorten(f"{mapping.table}_{'_'.join(columns)}_fkey")
    if moving:
        columns.append(moving)  # As in .NET, the name does not tell.
        links.append(moving)
    return Reference(name, tuple(columns), tuple(target), tuple(links), "".join(actions))


def document_table(
    registry: DocumentRegistry, mapping: DocumentMapping[Any], serializer: JsonSerializer, tenants: Mapping[str, str]
) -> SchemaPart:
    """The table and its indexes, equivalent to those of .NET Marten."""
    table = f"{TEMPORARY}.{mapping.table}"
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
            column: column_type(mapping, path, serializer)
            + (" not null" if path in mapping.required_columns else " null")
            for column, path in mapping.duplicated_columns.items()
        },
        **({"mt_doc_type": f"varchar null default '{ROOT_TYPE}'"} if mapping.hierarchy else {}),
        **(_SOFT_DELETE if mapping.soft_deleted else {}),
        **({BINARY_COLUMN: "bytea null"} if mapping.binary_field else {}),
    }
    for absent in (*mapping.left_out, *(() if mapping.has_version else ("mt_version",))):
        del columns[absent if isinstance(absent, str) else absent.value]
    key = key_of(mapping)
    if (moving := mapping.moving_column) and " not null" not in columns[moving]:
        columns[moving] = columns[moving].replace(" null", " not null")
    key_name = shorten(f"pkey_{mapping.table}_{'_'.join(key)}")
    body = ", ".join(
        [
            *(f"{column_name(name)} {definition}" for name, definition in columns.items()),
            f"constraint {key_name} primary key ({_names(key)})",
        ]
    )
    own = f" with ({written(mapping.storage_parameters)})" if mapping.storage_parameters else ""
    create: tuple[str, ...] = (f"create table {table} ({body}){own}",)
    partitions = mapping.partitions
    hypertable = partitions if isinstance(partitions, Hypertable) else None
    if partitions and not isinstance(partitions, Hypertable):
        literal = partial(_literal, serializer)
        if isinstance(partitions, ManagedTenantPartitions):
            groups = bounds_of(tenants).items()
            bounds = {name: f"FOR VALUES IN ({', '.join(map(literal, group))})" for name, group in groups}
        else:
            bounds = partitions.bounds(literal)
        if too_long := [name for name in bounds if len(f"{mapping.table}_{name}") > MAX_IDENTIFIER]:
            raise ConfigurationError(f"{mapping.table}_{too_long[0]} is too long for the name of a partition")
        by = f"{partitions.strategy} ({column_name(mapping.partition_column or '')})"
        create = create_partitioned(TEMPORARY, mapping.table, body, by, bounds)

    if mapping.tenant_setting:
        create = (*create, *policy_statements(table, mapping.tenant_setting))
    references = tuple(_reference(registry, mapping, key, serializer) for key in mapping.foreign_keys)
    if len({reference.name for reference in references}) < len(references):
        raise ConfigurationError(f"two foreign keys of {mapping.model.__name__} have the same name; give one another")
    concurrent = concurrent_names(mapping, serializer)
    if concurrent and hypertable:
        raise ConfigurationError("TimescaleDB cannot build the indexes of a hypertable concurrently")
    return SchemaPart(
        (*create, *index_statements(mapping, serializer)),
        schema=mapping.schema,
        table=mapping.table,
        partition_owner=partitions.owner if partitions else PartitionOwner.STORE,
        refills={
            column: copy_sql(mapping, path, serializer, TEMPORARY)
            for column, path in mapping.duplicated_columns.items()
        },
        ignored_indexes=mapping.ignored_indexes,
        concurrent_indexes=concurrent,
        references=references,
        hypertable=(moving, hypertable) if moving and hypertable else None,
        extensions=frozenset(_EXTENSIONS[type(index)] for index in mapping.indexes if type(index) in _EXTENSIONS),
    )


_EXTENSIONS: dict[type, str] = {VectorIndex: "vector", SpatialIndex: "postgis"}


def _names(columns: Iterable[str]) -> str:
    return ", ".join(map(column_name, columns))


def key_of(mapping: DocumentMapping[Any]) -> tuple[str, ...]:
    """The columns of the primary key. PostgreSQL wants the one that decides about partitions in there."""
    key = ("tenant_id", "id") if mapping.conjoined else ("id",)
    return (*key, mapping.moving_column) if mapping.moving_column else key


def _literal(serializer: JsonSerializer, value: object) -> str:
    """A value as it is in the column of a field. PostgreSQL finds out the type."""
    value = plain(value)
    if isinstance(value, Enum):
        value = serializer.enum_in_column(value)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ConfigurationError(f"{value} needs a time zone to be the limit of a partition")
        value = value.isoformat(" ")
    text = str(value).lower() if isinstance(value, bool) else str(value)
    return f"'{text.replace("'", "''")}'"


async def open_table[T: Any](
    connection: AsyncConnection[Any],
    registry: DocumentRegistry,
    mapping: DocumentMapping[T],
    options: StoreOptions,
    serializer: JsonSerializer,
) -> DocumentTable[T]:
    """Find the table, create or update it if the options allow, and check that it fits the mapping."""
    if options.auto_create is not AutoCreate.CREATE_ONLY or not await table_exists(
        connection, mapping.schema, mapping.table
    ):
        tenants = await open_registry(connection, options, options.auto_create)
        parts = document_parts(registry, mapping, options, serializer, tenants)
        await bring_up_to_date(connection, options.schema, parts, options.auto_create, options.schema_role)

    query = """
        select attname, format_type(atttypid, null), pg_get_partkeydef(c.oid), exists (
            select from pg_index i where indrelid = c.oid and indisprimary and attnum = any(indkey)
        ) from pg_attribute
        join pg_class c on c.oid = attrelid join pg_namespace n on n.oid = c.relnamespace
        where n.nspname = %s and c.relname = %s and c.relkind in ('r', 'p') and attnum > 0 and not attisdropped
    """
    cursor = await connection.execute(query, mapping.location)
    rows = await cursor.fetchall()
    columns = {name: column_type for name, column_type, *_ in rows}
    if not columns:
        raise SchemaMismatchError(
            f"schema {mapping.schema!r} has no table {mapping.table}; create it, or let PyMarten do so with"
            " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )
    problems = list(_problems(mapping, columns))
    if isinstance(mapping.partitions, Hypertable):
        # PostgreSQL itself knows nothing of its parts.
        if mapping.moving_column not in {name for name, _, _, in_key in rows if in_key}:
            problems.append(f"{mapping.moving_column} is not in its primary key; see `Hypertable`")
        if problems:
            raise SchemaMismatchError(f"{mapping.table} does not fit {mapping.model.__name__}: {'; '.join(problems)}")
        return DocumentTable(mapping, columns)
    split = re.sub(r'^\w+ \(|\)$|"', "", rows[0][2] or "")
    if (split if split not in ("id", "tenant_id") else "") != (mapping.moving_column or ""):
        problems.append(f"it has {f'partitions by {split}' if split else 'no partitions'}; see `partition_by`")
    if problems:
        raise SchemaMismatchError(f"{mapping.table} does not fit {mapping.model.__name__}: {'; '.join(problems)}")
    return DocumentTable(mapping, columns)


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
    columns: Mapping[str, str]
    """Those that the table has, with their types."""

    @property
    def schema(self) -> str:
        return self.mapping.schema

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
        return ", ".join(f"{column_name(column)} = {value}" for column, value in changes.items())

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

    @property
    def _conflict(self) -> str:
        return f"on conflict ({_names(key_of(self.mapping))})"

    def _merge(self, change: str, *, only_new: bool = False) -> sql.SQL:
        """Copies documents from a temporary table that has them."""
        columns = _names(self.copied)
        where = ""
        if column := self.mapping.moving_column:
            elsewhere = "" if only_new else f" and o.{column} <> s.{column}"
            where = f" s where not exists (select from {self.name} o where {self._same('o', 's')}{elsewhere})"
        query = f"insert into {self.name} ({columns}) select {columns} from {{staging}}{where}"
        return _sql(f"{query} {self._conflict} do {change}")

    # A document can only be in one partition here, although PostgreSQL does not make sure of that. .NET leaves the old
    # row where it was if a document gets another value. Then only the latest one counts.

    def _same(self, one: str, other: str) -> str:
        """Whether two rows are for the same document."""
        tenant = f" and {one}.tenant_id = {other}.tenant_id" if self.mapping.conjoined else ""
        return f"{one}.id = {other}.id{tenant}"

    def latest(self, row: str | None = None) -> str:
        """Whether there is no newer row for the same document."""
        row, column = row or self.name, self.mapping.moving_column
        if column == "mt_deleted":
            later = f"{row}.mt_deleted and not o.mt_deleted"
        else:
            later = f"(o.mt_last_modified, o.{column}) > ({row}.mt_last_modified, {row}.{column})"
        return f"not exists (select from {self.name} o where {self._same('o', row)} and {later})"

    @cached_property
    def forget_old(self) -> sql.SQL | None:
        """Removes what .NET has left of a document in other partitions."""
        if self.mapping.moving_column is None:
            return None
        return _sql(f"delete from {self.name} where {self._key} and not {self.latest()}")

    @cached_property
    def forget_all_old(self) -> sql.SQL | None:
        """The same for all documents in a temporary table."""
        if self.mapping.moving_column is None:
            return None
        same = self._same(self.name, "s")
        return _sql(f"delete from {self.name} using {{staging}} s where {same} and not {self.latest()}")

    def _move(self, target: str, source: str, where: str) -> sql.SQL | None:
        """Brings a document into the partition that it belongs to now."""
        if (column := self.mapping.moving_column) is None:
            return None
        return _sql(
            f"update {self.name} set {column_name(column)} = {target}{source}"
            f" where {where} and {self.name}.{column} <> {target}"
        )

    @cached_property
    def _moved(self) -> str:
        return self._values.get(self.mapping.moving_column or "", "false")

    @cached_property
    def move(self) -> sql.SQL | None:
        """What `upsert` needs first."""
        return self._move(self._moved, "", f"{self._key} and {self._guard}" if self._guard else self._key)

    @cached_property
    def move_always(self) -> sql.SQL | None:
        """What `overwrite` needs first."""
        return self._move(self._moved, "", self._key)

    @cached_property
    def move_all(self) -> sql.SQL | None:
        """What `merge_all` needs first."""
        return self._move(f"s.{self.mapping.moving_column}", " from {staging} s", self._same(self.name, "s"))

    @cached_property
    def move_matching(self) -> sql.SQL | None:
        """What `merge_matching` needs first."""
        if self.mapping.concurrency is Concurrency.NONE:
            return self.move_all
        matching = f"{self._same(self.name, 's')} and {self.name}.mt_version = s.mt_expected_version"
        return self._move(f"s.{self.mapping.moving_column}", " from {staging} s", matching)

    @cached_property
    def find_present(self) -> sql.SQL:
        """Finds an id that a temporary table has twice, or that is taken already."""
        tenant = "tenant_id, " if self.mapping.conjoined else ""
        return _sql(
            f"select s.id from {{staging}} s join {self.name} o on {self._same('o', 's')}"
            f" union all select id from {{staging}} group by {tenant}id having count(*) > 1 limit 1"
        )

    @cached_property
    def merge_new(self) -> sql.SQL:
        return self._merge("nothing", only_new=True)

    @cached_property
    def merge_all(self) -> sql.SQL:
        changes = self._changes(excluded=True)
        return self._merge(f"update set {changes.replace('%(revision)s', '0')}")

    @cached_property
    def merge_matching(self) -> sql.SQL:
        if self.mapping.concurrency is Concurrency.NONE:
            return self.merge_all
        changes = self._changes(excluded=True).replace("%(revision)s", "0")
        # The documents in there are all of the same tenant.
        expected = "select s.mt_expected_version from {staging} s where s.id = excluded.id"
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

    def _insert_unless(self, taken: str) -> str:
        """Without partitions, the primary key takes care of that."""
        if not self.mapping.moving_column:
            return self._insert_into
        values = ", ".join(f"({value})::{self.columns[column]}" for column, value in self._values.items())
        taken = f"select from {self.name} where {self._key}{taken}"
        return f"insert into {self.name} ({_names(self._values)}) select {values} where not exists ({taken})"

    @cached_property
    def _insert_into(self) -> str:
        return f"insert into {self.name} ({_names(self._values)}) values ({', '.join(self._values.values())})"

    @cached_property
    def _key(self) -> str:
        return "tenant_id = %(tenant)s and id = %(id)s" if self.mapping.conjoined else "id = %(id)s"

    def _upsert(self, where: str) -> sql.SQL:
        changes = self._changes(excluded=True)
        insert = self._insert_unless(f" and {column_name(self.mapping.moving_column or '')} <> {self._moved}")
        return _sql(f"{insert} {self._conflict} do update set {changes}{where} {self._returning}")

    @cached_property
    def upsert(self) -> sql.SQL:
        return self._upsert(f" where {self._guard}" if self._guard else "")

    @cached_property
    def overwrite(self) -> sql.SQL:
        return self._upsert("")

    @cached_property
    def insert(self) -> sql.SQL:
        return _sql(f"{self._insert_unless('')} {self._conflict} do nothing {self._returning}")

    @cached_property
    def update(self) -> sql.SQL:
        return self._update(f"{self._key} and {self._guard}" if self._guard else self._key)

    @cached_property
    def replace(self) -> sql.SQL:
        return self._update(self._key)

    def _update(self, where: str) -> sql.SQL:
        return _sql(f"update {self.name} set {self._changes(excluded=False)} where {where} {self._returning}")

    def refresh(self, serializer: JsonSerializer) -> sql.SQL:
        """Copies fields of some documents to their duplicated columns again."""
        changes = ", ".join(
            f"{column_name(column)} = {copy_sql(self.mapping, path, serializer, self.mapping.functions_schema)}"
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
    def check(self) -> sql.SQL:
        """Finds a document at one version, and keeps it there."""
        deleted = " and mt_deleted = false" if self.mapping.soft_deleted else ""
        return _sql(f"select 1 from {self.name} where {self._key} and mt_version = %(expected)s{deleted} for update")

    @cached_property
    def load(self) -> sql.SQL:
        """Documents by id."""
        return self._load_of(f"{DOCUMENT}.tenant_id = %(tenant)s and ")

    @cached_property
    def load_of_some(self) -> sql.SQL:
        """Those of several tenants."""
        return self._load_of(f"{DOCUMENT}.tenant_id = any(%(tenants)s) and ")

    @cached_property
    def load_of_all(self) -> sql.SQL:
        """Those of all tenants."""
        return self._load_of("")

    def _load_of(self, tenant: str) -> sql.SQL:
        tenant = tenant if self.mapping.conjoined else ""
        columns = ", ".join([f"{DOCUMENT}.data::text", *(f"{DOCUMENT}.{column}" for column in self.selected)])
        return _sql(
            f"select {columns} from {self.name} as {DOCUMENT} where {tenant}{DOCUMENT}.id = any(%(ids)s)"
            f"{f' and {self.narrowing}' if self.narrowing else ''}"
            f"{f' and {self.latest(DOCUMENT)}' if self.mapping.moving_column else ''}"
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
