"""What Marten records about changes, next to the changes themselves."""

from dataclasses import dataclass, field
from enum import Enum


@dataclass(slots=True)
class SessionMetadata:
    """Recorded only where the database has columns for it, as in .NET."""

    correlation_id: str | None = None
    causation_id: str | None = None
    last_modified_by: str | None = None
    headers: dict[str, object] = field(default_factory=dict)


class Metadata(Enum):
    """What can be recorded about a document. Annotate a field with one of these to have it filled in::

        class Order(BaseModel):
            id: UUID
            changed_by: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None

    That happens when the document is loaded, and for what the session says also when it is saved. Any value that the
    document has of its own is replaced.
    """

    LAST_MODIFIED = "mt_last_modified"
    CREATED_AT = "mt_created_at"
    CORRELATION_ID = "correlation_id"
    CAUSATION_ID = "causation_id"
    LAST_MODIFIED_BY = "last_modified_by"
    HEADERS = "headers"
    TENANT_ID = "tenant_id"
    """Only for multi-tenant types."""
    DELETED = "mt_deleted"
    """Only for types with soft deletes, like `DELETED_AT`."""
    DELETED_AT = "mt_deleted_at"
    STORED_TYPE = "mt_doc_type"
    """What marks the class of the document. Only for types with subclasses."""
    DOTNET_TYPE = "mt_dotnet_type"


INFORMATIONAL = frozenset({Metadata.LAST_MODIFIED, Metadata.DOTNET_TYPE})
"""What a type can do without, together with a version that nothing checks."""

OPTIONAL_METADATA = frozenset(
    {
        Metadata.CREATED_AT,
        Metadata.CORRELATION_ID,
        Metadata.CAUSATION_ID,
        Metadata.LAST_MODIFIED_BY,
        Metadata.HEADERS,
    }
)
"""What is recorded only for the types that ask for it."""

EVENT_METADATA = {
    Metadata.CAUSATION_ID: ("causation_ids", "causation_id"),
    Metadata.CORRELATION_ID: ("correlation_ids", "correlation_id"),
    Metadata.HEADERS: ("headers", "headers"),
    Metadata.LAST_MODIFIED_BY: ("user_names", "user_name"),
}
"""What can be recorded about events, with the parameter of the append function and the column, in their order."""
