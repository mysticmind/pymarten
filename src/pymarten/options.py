"""Store settings, in Marten's own vocabulary."""

import re
from dataclasses import dataclass, field
from enum import Enum, auto

from pymarten.errors import ConfigurationError

DEFAULT_TENANT = "*DEFAULT*"
"""The tenant Marten uses when there is no other."""

_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")


class StreamIdentity(Enum):
    """The type of stream ids."""

    GUID = "uuid"
    STRING = "character varying"


class TenancyStyle(Enum):
    SINGLE = auto()
    CONJOINED = auto()
    """Tenants share tables, separated by a tenant id column."""


class Casing(Enum):
    """How field names are written to JSON."""

    DEFAULT = auto()
    """As .NET declares its members: ``CustomerId``."""
    CAMEL = auto()
    SNAKE = auto()


class EnumStorage(Enum):
    INTEGER = auto()
    STRING = auto()


@dataclass(frozen=True, slots=True, kw_only=True)
class JsonOptions:
    """Must match the serializer settings of any .NET store that shares the database."""

    casing: Casing = Casing.DEFAULT
    enums: EnumStorage = EnumStorage.INTEGER


@dataclass(frozen=True, slots=True, kw_only=True)
class StoreOptions:
    schema: str = "public"
    stream_identity: StreamIdentity = StreamIdentity.GUID
    tenancy: TenancyStyle = TenancyStyle.SINGLE
    json: JsonOptions = field(default_factory=JsonOptions)

    def __post_init__(self) -> None:
        # Marten creates its schemas unquoted, so only plain lower-case names can exist.
        if not _IDENTIFIER.fullmatch(self.schema):
            raise ConfigurationError(f"{self.schema!r} is not a valid schema name")
