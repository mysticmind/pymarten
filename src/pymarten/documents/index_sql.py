"""The statements that create the indexes of a document table."""

from dataclasses import dataclass
from typing import Any

from pymarten.documents.expressions import (
    column_or_text,
    field_sql,
    is_list_of_text,
    is_text,
    json_sql,
    json_text,
    value_sql,
)
from pymarten.documents.indexes import (
    DocumentIndex,
    FullTextIndex,
    GinIndex,
    Index,
    IndexMethod,
    NgramIndex,
    SpatialIndex,
    VectorDistance,
    VectorIndex,
)
from pymarten.documents.mapping import DocumentMapping
from pymarten.documents.search import vector_sql
from pymarten.errors import ConfigurationError
from pymarten.metadata import Metadata
from pymarten.naming import column_name, shorten
from pymarten.schema.migration import extension_object
from pymarten.schema.snapshot import TEMPORARY
from pymarten.serialization import JsonSerializer

_OPERATORS = {
    VectorDistance.COSINE: "vector_cosine_ops",
    VectorDistance.L2: "vector_l2_ops",
    VectorDistance.INNER_PRODUCT: "vector_ip_ops",
}


@dataclass(frozen=True, slots=True, kw_only=True)
class StoredIndex:
    name: str
    fields: tuple[str | Metadata, ...]
    """What it is over. There are none for one over whole documents."""
    unique: bool
    definition: str
    """What follows the table in ``create index``."""


def index_statements(mapping: DocumentMapping[Any], serializer: JsonSerializer) -> list[str]:
    """Create the indexes in the temporary schema."""
    return [
        f"create {'unique ' if each.unique else ''}index {each.name} on {TEMPORARY}.{mapping.table} {each.definition}"
        for each in stored_indexes(mapping, serializer)
    ]


def stored_indexes(mapping: DocumentMapping[Any], serializer: JsonSerializer) -> list[StoredIndex]:
    """All of them, under the names that .NET gives them, and with functions from the temporary schema."""
    table = mapping.table
    automatic: dict[str, tuple[str, str | Metadata | None]] = {
        shorten(f"{table}_idx_{column}"): (f"({column_name(column)})", path)
        for column, path in mapping.duplicated_columns.items()
        if path not in mapping.not_indexed
    }
    if any(key.field == mapping.id_field and not isinstance(key.references, str) for key in mapping.foreign_keys):
        automatic[f"{table}_idx_id"] = "(id)", mapping.id_field
    if mapping.gin_index:
        automatic[f"{table}_idx_data"] = "using gin (data jsonb_path_ops)", None
    if mapping.hierarchy:
        automatic[f"{table}_idx_mt_doc_type"] = "(mt_doc_type)", Metadata.STORED_TYPE
    if mapping.soft_deleted:
        automatic[f"{table}_idx_mt_deleted"] = "(mt_deleted)", Metadata.DELETED

    chosen: dict[str, StoredIndex] = {}
    for index in mapping.indexes:
        name = shorten(index.name or _default_name(mapping, index, serializer))
        if name in chosen:
            raise ConfigurationError(f"two indexes of {mapping.model.__name__} are called {name}; rename one")
        chosen[name] = StoredIndex(
            name=name,
            fields=tuple(index.fields) if isinstance(index, Index | FullTextIndex) else (index.field,),
            unique=isinstance(index, Index) and index.unique,
            definition=_definition(mapping, index, serializer),
        )
    # An index that the user describes replaces the one that the field would have had.
    indexes = {
        name: StoredIndex(name=name, fields=() if field is None else (field,), unique=False, definition=definition)
        for name, (definition, field) in automatic.items()
    } | chosen
    return list(indexes.values())


def concurrent_names(mapping: DocumentMapping[Any], serializer: JsonSerializer) -> frozenset[str]:
    """The indexes to build without blocking those who write."""
    return frozenset(
        shorten(index.name or _default_name(mapping, index, serializer)).lower()
        for index in mapping.indexes
        if index.concurrent
    )


def _default_name(mapping: DocumentMapping[Any], index: DocumentIndex, serializer: JsonSerializer) -> str:
    match index:
        case Index():
            names = "".join(
                field.value if isinstance(field, Metadata) else field.replace(".", "_") for field in index.fields
            )
            return f"{mapping.table}_{'uidx' if index.unique else 'idx'}_{names}"
        case GinIndex():
            names = "_".join(json_sql(mapping, index.field, serializer).split("'")[1::2])
            return f"{mapping.table}_idx_{names.lower()}_gin"
        case FullTextIndex():
            config = "" if index.config == "english" else f"_{index.config}"
            return f"{mapping.table}{config}_idx_fts"
        case NgramIndex():
            column = mapping.own_column(index.field)
            names = column or "".join(json_sql(mapping, index.field, serializer).split("'")[1::2])
            return f"{mapping.table}_idx_ngram_{names.lower()}"
        case VectorIndex():
            field = index.field.rpartition(".")[2].replace("_", "")
            return f"idx_{mapping.table}_{field}_{index.distance.name.replace('_', '').lower()}"
        case SpatialIndex():
            return f"{mapping.table}_idx_{index.field.replace('.', '_').lower()}_{index.kind.value}"


def _definition(mapping: DocumentMapping[Any], index: DocumentIndex, serializer: JsonSerializer) -> str:
    match index:
        case Index():
            return _columns(mapping, index, serializer)
        case GinIndex():
            return f"using gin (({json_sql(mapping, index.field, serializer)}) jsonb_path_ops)"
        case FullTextIndex():
            for field in index.fields:
                if not is_list_of_text(mapping, field):
                    _require_text(mapping, field)
            return f"using gin (({vector_sql(mapping, index, serializer)}))"
        case NgramIndex():
            _require_text(mapping, index.field)
            text = column_or_text(mapping, index.field, serializer)
            return f"using gin ({TEMPORARY}.mt_grams_vector({text}, {str(mapping.ngrams_without_accents).upper()}))"
        case VectorIndex():
            text = json_text(mapping, index.field, serializer)
            settings = [
                f"{name} = {value:d}"
                for name, value in (("m", index.m), ("ef_construction", index.ef_construction))
                if value is not None
            ]
            vector, operators = (extension_object("vector", name) for name in ("vector", _OPERATORS[index.distance]))
            return " ".join(
                [
                    f"using hnsw ((CAST({text} as {vector}({index.dimensions:d}))) {operators})",
                    *([f"with ({', '.join(settings)})"] if settings else []),
                ]
            )
        case SpatialIndex():
            text = json_text(mapping, index.field, serializer)
            read, kind = (extension_object("postgis", name) for name in ("ST_GeomFromGeoJSON", index.kind.value))
            return f"using gist (CAST({read}({text}) as {kind}))"


def _columns(mapping: DocumentMapping[Any], index: Index, serializer: JsonSerializer) -> str:
    order = " desc" if index.descending else ""
    if index.nulls_first is not None:
        order += f" nulls {'first' if index.nulls_first else 'last'}"
    if index.collation:
        order = f' collate "{index.collation.replace('"', '""')}"{order}'

    columns = []
    for field in index.fields:
        if isinstance(field, Metadata):
            columns.append(f"{field.value}{order}")
        elif index.casing and is_text(mapping, field):
            columns.append(f"{index.casing.value}({_value(mapping, field, serializer)}){order}")
        else:
            columns.append(f"{field_sql(mapping, field, serializer, TEMPORARY)}{order}")
    if index.per_tenant:
        if not mapping.conjoined:
            raise ConfigurationError(f"{mapping.model.__name__} is not multi-tenant, so no index can be `per_tenant`")
        columns.append(f"tenant_id{order}")
    of_fields = not any(isinstance(field, Metadata) for field in index.fields)
    if mapping.tenant_first and of_fields and (index.per_tenant or not index.unique):
        tenant = f"tenant_id{order}"
        columns = [tenant, *(column for column in columns if column != tenant)]
    split = column_name(mapping.partition_column or "")
    if split and index.unique and not {split, f"{split}{order}"} & set(columns):
        columns.append(split)  # PostgreSQL can only keep apart what is in the same partition.

    included = []
    for field in index.include:
        if (column := mapping.own_column(field)) is None:
            raise ConfigurationError(f"{mapping.model.__name__}.{field} has no column that an index could include")
        included.append(column_name(column))

    where = index.where
    if index.fields == (Metadata.DELETED_AT,) and where is None:
        where = "mt_deleted"
    clauses = [
        *([f"using {index.method.value}"] if index.method is not IndexMethod.BTREE else []),
        f"({', '.join(columns)})",
        *([f"include ({', '.join(included)})"] if included else []),
        *([] if index.nulls_distinct else ["nulls not distinct"]),
        *([f"with (fillfactor = {index.fill_factor:d})"] if index.fill_factor is not None else []),
        *([f"where ({where})"] if where else []),
    ]
    return " ".join(clauses)


def _value(mapping: DocumentMapping[Any], field: str, serializer: JsonSerializer) -> str:
    column = mapping.own_column(field)
    return column_name(column) if column else value_sql(mapping, field, serializer, TEMPORARY)


def _require_text(mapping: DocumentMapping[Any], field: str) -> None:
    if not is_text(mapping, field):
        raise ConfigurationError(f"{mapping.model.__name__}.{field} is not text")
