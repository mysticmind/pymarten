"""How each document type is stored."""

from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum, auto
from types import NoneType, UnionType
from typing import Annotated, Any, TypeAliasType, Union, get_args, get_origin
from uuid import UUID

from pydantic import BaseModel

from pymarten.errors import ConfigurationError
from pymarten.naming import MAX_IDENTIFIER
from pymarten.options import StoreOptions, TenancyStyle


class _BigInt:
    """Marks an integer that .NET declares as a `long`."""


type_is_bigint = _BigInt()
Int64 = Annotated[int, type_is_bigint]
"""An integer that may not fit in 32 bits: a `long` in .NET, and a `bigint` in PostgreSQL."""


class Concurrency(Enum):
    """What protects a document from being overwritten by someone who had not seen its latest state."""

    NONE = auto()
    OPTIMISTIC = auto()
    """Saving fails if the document has changed since it was loaded."""
    REVISIONS = auto()
    """Documents are numbered from 1. Saving fails if the given revision is not higher than the stored one."""


@dataclass(frozen=True, slots=True, init=False)
class Index:
    """An index on one or more fields. Use dots for nested fields: ``Index("address.city")``."""

    fields: tuple[str, ...]
    unique: bool
    name: str | None

    def __init__(self, *fields: str, unique: bool = False, name: str | None = None) -> None:
        if not fields:
            raise ConfigurationError("an index needs at least one field")
        object.__setattr__(self, "fields", fields)
        object.__setattr__(self, "unique", unique)
        object.__setattr__(self, "name", name)


def unwrap(annotation: Any, metadata: Iterable[Any] = ()) -> tuple[Any, bool]:  # noqa: ANN401
    """The type inside `Annotated`, aliases and `| None`, and whether it is marked as `Int64`."""
    big = any(item is type_is_bigint for item in metadata)
    while True:
        if isinstance(annotation, TypeAliasType):
            annotation = annotation.__value__
        elif get_origin(annotation) is Annotated:
            annotation, *extra = get_args(annotation)
            big = big or any(item is type_is_bigint for item in extra)
        elif get_origin(annotation) in (Union, UnionType):
            options = [option for option in get_args(annotation) if option is not NoneType]
            if len(options) != 1:
                return annotation, big
            [annotation] = options
        else:
            return annotation, big


def field_type(model: type[BaseModel], name: str) -> tuple[Any, bool]:
    info = model.model_fields.get(name)
    if info is None:
        raise ConfigurationError(f"{model.__name__} has no field {name!r}")
    return unwrap(info.annotation, info.metadata)


@dataclass(frozen=True, slots=True, kw_only=True)
class DocumentMapping[T: BaseModel]:
    """The storage of one document type."""

    model: type[T]
    alias: str
    tenancy: TenancyStyle
    soft_deleted: bool
    concurrency: Concurrency
    metadata: bool
    gin_index: bool
    indexes: tuple[Index, ...]
    duplicated: tuple[str, ...]
    id_field: str
    version_field: str | None
    dotnet_type: str | None
    ignored_indexes: frozenset[str] = frozenset()
    projected: bool = False
    """Whether a projection writes these documents, with the version of the stream as their revision."""

    @property
    def table(self) -> str:
        return f"mt_doc_{self.alias}"

    @property
    def conjoined(self) -> bool:
        return self.tenancy is TenancyStyle.CONJOINED

    @property
    def id_type(self) -> str:
        """The PostgreSQL type of the ids."""
        python_type, big = field_type(self.model, self.id_field)
        if python_type is int:
            return "bigint" if big else "integer"
        types = {UUID: "uuid", str: "varchar"}
        if python_type not in types:
            raise ConfigurationError(f"{self.model.__name__}.{self.id_field} must be a UUID, a str or an int")
        return types[python_type]

    @property
    def version_type(self) -> str:
        if self.concurrency is not Concurrency.REVISIONS:
            return "uuid"
        if self.version_field is None or self.projected:
            return "bigint"
        return "bigint" if field_type(self.model, self.version_field)[1] else "integer"

    @property
    def duplicated_columns(self) -> dict[str, str]:
        """The columns that hold a copy of a field, with the path of that field."""
        return {path.replace(".", "_"): path for path in self.duplicated}

    def id_of(self, document: BaseModel) -> Any:  # noqa: ANN401
        return getattr(document, self.id_field)

    def is_own_id(self, value: object) -> bool:
        python_type, _ = field_type(self.model, self.id_field)
        return isinstance(value, python_type) and not isinstance(value, bool)


class DocumentRegistry:
    """The document types of a store. Types that need no settings can be used without registering them."""

    def __init__(self, options: StoreOptions) -> None:
        self._options = options
        self._mappings: dict[type[BaseModel], DocumentMapping[Any]] = {}
        self._projected: dict[type[BaseModel], int] = {}
        """The documents that projections write, with the version of the projection."""

    @property
    def has_tenants(self) -> bool:
        return any(mapping.conjoined for mapping in self._mappings.values())

    @property
    def models(self) -> list[type[BaseModel]]:
        """Every type that is known to be stored."""
        return [*self._mappings, *(self._projected.keys() - self._mappings.keys())]

    def project(self, model: type[BaseModel], version: int = 1) -> None:
        """Note that a projection writes these documents. As in .NET, their revision is the version of the stream.

        Those of later versions of the projection get a table of their own.
        """
        if model in self._mappings or model in self._projected:
            raise ConfigurationError(
                f"{model.__name__} is already registered or in use; call store.projections.snapshot() once, and first"
            )
        self._projected[model] = version

    def register[T: BaseModel](
        self,
        model: type[T],
        *,
        alias: str | None = None,
        tenancy: TenancyStyle | None = None,
        soft_deleted: bool = False,
        concurrency: Concurrency = Concurrency.NONE,
        metadata: bool = False,
        gin_index: bool = False,
        indexes: Iterable[Index] = (),
        duplicated: Iterable[str] = (),
        id_field: str = "id",
        version_field: str = "version",
        dotnet_type: str | None = None,
        ignored_indexes: Iterable[str] = (),
    ) -> None:
        """Choose how a document type is stored. The settings must match those of any .NET store on the same database.

        - `alias` names the table, `mt_doc_<alias>`. It is the lower-case class name by default.
        - `tenancy` is the store's by default.
        - `soft_deleted` marks deleted documents instead of removing them. The model may have the fields `deleted: bool`
          and `deleted_at: datetime | None`, which are then filled in.
        - `version_field` receives the version if there is `concurrency` control and the model has such a field.
        - `metadata` records correlation ids, user names, headers and the creation time.
        - `duplicated` fields are copied to columns of their own.
        - `dotnet_type` is the full name of the .NET class, if .NET needs to see it.
        - `ignored_indexes` are the names of indexes that others have added, and that must stay when tables are updated.
        """
        if model in self._mappings:
            raise ConfigurationError(f"{model.__name__} is already registered or in use")
        if model in self._projected:
            concurrency = Concurrency.REVISIONS
            if soft_deleted:
                raise ConfigurationError(f"{model.__name__} is a snapshot, which cannot use soft deletes")
            if (tenancy or self._options.tenancy) is not self._options.tenancy:
                raise ConfigurationError(f"{model.__name__} is a snapshot, so its tenancy must be that of the events")
        indexes, duplicated = tuple(indexes), tuple(duplicated)
        for path in (*duplicated, *(field for index in indexes for field in index.fields)):
            _check_path(model, path)
        has_version = concurrency is not Concurrency.NONE and version_field in model.model_fields
        if has_version:
            expected = int if concurrency is Concurrency.REVISIONS else UUID
            if field_type(model, version_field)[0] is not expected:
                raise ConfigurationError(f"{model.__name__}.{version_field} must be of type {expected.__name__}")

        # Marten puts the names of enclosing classes first.
        qualified = model.__qualname__.rpartition("<locals>.")[2].replace(".", "_")
        alias = (alias or qualified).lower()
        if (version := self._projected.get(model, 1)) > 1:
            alias = f"{alias.removesuffix(f'_{version}')}_{version}"
        mapping = DocumentMapping(
            model=model,
            alias=alias,
            tenancy=tenancy or self._options.tenancy,
            soft_deleted=soft_deleted,
            concurrency=concurrency,
            metadata=metadata,
            gin_index=gin_index,
            indexes=indexes,
            duplicated=duplicated,
            id_field=id_field,
            version_field=version_field if has_version else None,
            dotnet_type=dotnet_type,
            ignored_indexes=frozenset(ignored_indexes),
            projected=model in self._projected,
        )
        if len(mapping.table) > MAX_IDENTIFIER:
            raise ConfigurationError(f"{mapping.table} is too long for a table name; give {model.__name__} an alias")
        for other in self._mappings.values():
            if other.alias == mapping.alias:
                raise ConfigurationError(f"{model.__name__} and {other.model.__name__} would share {mapping.table}")
        mapping.id_type  # noqa: B018 - checks the id field
        self._mappings[model] = mapping

    def mapping_for[T: BaseModel](self, model: type[T]) -> DocumentMapping[T]:
        if model not in self._mappings:
            self.register(model)
        return self._mappings[model]


def _check_path(model: type[BaseModel], path: str) -> None:
    current: Any = model
    for name in path.split("."):
        if not (isinstance(current, type) and issubclass(current, BaseModel)):
            raise ConfigurationError(f"{model.__name__} has no field {path!r}")
        current, _ = field_type(current, name)
