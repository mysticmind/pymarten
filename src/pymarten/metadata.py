"""What a session records about the changes it saves."""

from dataclasses import dataclass, field


@dataclass(slots=True)
class SessionMetadata:
    """Recorded only where the database has columns for it, as in .NET."""

    correlation_id: str | None = None
    causation_id: str | None = None
    last_modified_by: str | None = None
    headers: dict[str, object] = field(default_factory=dict)
