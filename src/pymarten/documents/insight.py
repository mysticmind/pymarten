"""How document types are stored, for tools and pages that show it."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from pydantic import BaseModel

from pymarten.documents.index_sql import StoredIndex, stored_indexes
from pymarten.documents.mapping import Concurrency, DocumentRegistry, ForeignKey
from pymarten.metadata import Metadata
from pymarten.options import TenancyStyle
from pymarten.partitioning import Partitions
from pymarten.schema.snapshot import TEMPORARY
from pymarten.serialization import JsonSerializer


@dataclass(frozen=True, slots=True, kw_only=True)
class DocumentUsage:
    """How the documents of one type are stored."""

    model: type[BaseModel]
    schema: str
    table: str
    id_field: str
    id_type: str
    """The PostgreSQL type of the ids."""
    tenancy: TenancyStyle
    concurrency: Concurrency
    soft_deleted: bool
    metadata: frozenset[Metadata]
    """What is recorded besides that which always is."""
    duplicated: Mapping[str, str]
    """The columns with a copy of a field, and which field that is."""
    indexes: Sequence[StoredIndex]
    foreign_keys: Sequence[ForeignKey]
    partitions: Partitions | None
    subclasses: Mapping[type[BaseModel], str]
    """The classes that share the table, with what is in the column `mt_doc_type` of their rows."""
    projected: bool
    """Whether a projection writes these documents."""


def describe_documents(registry: DocumentRegistry, serializer: JsonSerializer) -> list[DocumentUsage]:
    return [
        DocumentUsage(
            model=mapping.model,
            schema=mapping.schema,
            table=mapping.table,
            id_field=mapping.id_field,
            id_type=mapping.id_type,
            tenancy=mapping.tenancy,
            concurrency=mapping.concurrency,
            soft_deleted=mapping.soft_deleted,
            metadata=mapping.metadata,
            duplicated=mapping.duplicated_columns,
            indexes=[
                StoredIndex(
                    name=each.name,
                    fields=each.fields,
                    unique=each.unique,
                    definition=each.definition.replace(f"{TEMPORARY}.", f"{mapping.functions_schema}."),
                )
                for each in stored_indexes(mapping, serializer)
            ],
            foreign_keys=mapping.foreign_keys,
            partitions=mapping.partitions,
            subclasses=dict((mapping.hierarchy or ())[1:]),
            projected=mapping.projected,
        )
        for mapping in registry.described()
    ]
