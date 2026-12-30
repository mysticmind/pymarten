"""How each document type is stored."""

import collections.abc
import re
from collections.abc import Iterable, Mapping, Sequence
from copy import copy
from dataclasses import KW_ONLY, dataclass, field, replace
from datetime import date, datetime
from enum import Enum, auto
from types import NoneType, UnionType
from typing import Annotated, Any, Literal, NewType, TypeAliasType, TypeVar, Union, get_args, get_origin
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ByteSize,
    EmailStr,
    FutureDate,
    FutureDatetime,
    NaiveDatetime,
    PastDate,
    PastDatetime,
    RootModel,
)

from pymarten.documents.indexes import DocumentIndex, FullTextIndex, Index
from pymarten.errors import ConfigurationError, SchemaMismatchError
from pymarten.metadata import INFORMATIONAL, OPTIONAL_METADATA, Metadata
from pymarten.naming import MAX_IDENTIFIER, Location, document_name, runtime_name, type_alias
from pymarten.options import UNNAMED_TENANT, Hilo, StoreOptions, TenancyStyle, check_schema
from pymarten.partitioning import BY_DELETION, Hypertable, ManagedTenantPartitions, Partitions, RollingPartitions
from pymarten.row_security import tenant_setting
from pymarten.schema import parameters
from pymarten.schema.parameters import StorageValue


class _BigInt:
    """Marks an integer that .NET declares as a `long`."""


type_is_bigint = _BigInt()
Int64 = Annotated[int, type_is_bigint]
"""An integer that may not fit in 32 bits: a `long` in .NET, and a `bigint` in PostgreSQL."""


class _Binary:
    """Marks a field that is stored outside of the JSON."""


_stored_as_bytes = _Binary()
BinaryData = Annotated[bytes | None, _stored_as_bytes]
"""The large content of a document, such as a file. It gets a column of its own, `mt_binary`, instead of becoming text
in the JSON::

    class StoredFile(BaseModel):
        id: UUID
        name: str
        content: BinaryData = None

A document can have one such field. In .NET, that is `BinaryData` of an `IBinaryDocument`.
"""

BINARY_COLUMN = "mt_binary"

ROOT_TYPE = "BASE"
"""What the rows of a hierarchy have for documents of its base class."""


class Concurrency(Enum):
    """What protects a document from being overwritten by someone who had not seen its latest state."""

    NONE = auto()
    OPTIMISTIC = auto()
    """Saving fails if the document has changed since it was loaded."""
    REVISIONS = auto()
    """Documents are numbered from 1. Saving fails if the given revision is not higher than the stored one."""


_COLUMN_TYPE = re.compile(r"([a-z_][a-z0-9_]*\.)?[a-z][a-z0-9_ ]*(\(\d+(, ?\d+)?\))?( with(out)? time zone)?(\[\])?")


@dataclass(frozen=True, slots=True)
class Duplicate:
    """A field with a column of its own, when that needs more than the name of the field::

    store.documents.register(Order, duplicated=["total", Duplicate("status", type="varchar(20)", not_null=True)])
    """

    field: str
    _: KW_ONLY
    type: str | None = None
    """That of PostgreSQL. By default, it follows from the annotation of the field: a list of plain values becomes an
    array, and models, dictionaries and other lists become `jsonb`."""
    not_null: bool = False
    """Refuse documents without a value."""
    indexed: bool = True
    """`False` leaves out the plain index that columns get. Do this if an `Index` of your own takes its place."""

    def __post_init__(self) -> None:
        if self.type is not None and not _COLUMN_TYPE.fullmatch(self.type):
            raise ConfigurationError(f"{self.type!r} is not the type of a column")


class CascadeAction(Enum):
    """What happens to a document when the one it refers to is deleted, or gets another id."""

    NO_ACTION = "no action"
    """The database refuses the change."""
    RESTRICT = "restrict"
    CASCADE = "cascade"
    """The document is deleted too, or its column changes too."""
    SET_NULL = "set null"
    """The column is emptied. The field in the JSON is not, so only use this if it does not matter there."""
    SET_DEFAULT = "set default"


@dataclass(frozen=True, slots=True)
class ForeignKey:
    """A field that must hold the id of an existing document, or be `None`::

        store.documents.register(Issue, foreign_keys=[ForeignKey("assignee_id", User)])

    It can also refer to a table that Marten does not know: ``ForeignKey("bug_id", "bugtracker.bugs.id")``.
    """

    field: str
    references: type[BaseModel] | str
    """A document type, or a column as ``schema.table.column``. The schema is the store's if it is left out."""
    on_delete: CascadeAction = CascadeAction.NO_ACTION
    on_update: CascadeAction = CascadeAction.NO_ACTION
    name: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.references, str) and self.references.count(".") not in (1, 2):
            raise ConfigurationError(f"{self.references!r} is not a column; write it as schema.table.column")


_CONCRETE: Mapping[Any, Any] = {
    collections.abc.Mapping: dict,
    collections.abc.MutableMapping: dict,
    collections.defaultdict: dict,
    collections.OrderedDict: dict,
    collections.abc.Sequence: list,
    collections.abc.MutableSequence: list,
    collections.deque: list,
    collections.abc.Set: frozenset,
    collections.abc.MutableSet: set,
}


_OF_PYDANTIC: dict[Any, type] = {
    AwareDatetime: datetime,
    NaiveDatetime: datetime,
    PastDatetime: datetime,
    FutureDatetime: datetime,
    PastDate: date,
    FutureDate: date,
    EmailStr: str,
    ByteSize: int,
}
"""What the values are of types that only say how to check them."""


def unwrap(annotation: Any, metadata: Iterable[Any] = ()) -> tuple[Any, bool]:  # noqa: ANN401
    """The type inside `Annotated`, aliases, `| None` and value types, and whether it is marked as `Int64`.

    Collections are one of the builtin types, because the JSON is the same for all that are alike.
    """
    big = any(item is type_is_bigint for item in metadata)
    while True:
        if isinstance(annotation, TypeAliasType):
            annotation = annotation.__value__
        elif isinstance(annotation, NewType):
            annotation = annotation.__supertype__
        elif is_value_type(annotation):
            root = annotation.model_fields["root"]
            annotation = root.annotation
            big = big or any(item is type_is_bigint for item in root.metadata)
        elif get_origin(annotation) is Annotated:
            annotation, *extra = get_args(annotation)
            big = big or any(item is type_is_bigint for item in extra)
        elif get_origin(annotation) in (Union, UnionType):
            options = [option for option in get_args(annotation) if option is not NoneType]
            if len(options) != 1:
                return annotation, big
            [annotation] = options
        elif concrete := _CONCRETE.get(get_origin(annotation)):
            annotation = concrete[get_args(annotation)]
        elif isinstance(annotation, type) and annotation in _OF_PYDANTIC:
            big = big or annotation is ByteSize
            annotation = _OF_PYDANTIC[annotation]
        else:
            return annotation, big


def may_be_none(annotation: Any) -> bool:  # noqa: ANN401
    """Whether `None` is a value of this type."""
    if isinstance(annotation, TypeAliasType):
        return may_be_none(annotation.__value__)
    if isinstance(annotation, NewType):
        return may_be_none(annotation.__supertype__)
    if is_value_type(annotation):
        return may_be_none(annotation.model_fields["root"].annotation)
    if get_origin(annotation) is Annotated:
        return may_be_none(get_args(annotation)[0])
    if get_origin(annotation) in (Union, UnionType):
        return any(may_be_none(option) for option in get_args(annotation))
    return annotation in (Any, object, None, NoneType) or isinstance(annotation, TypeVar)


def markers(annotation: Any, metadata: Iterable[Any] = ()) -> list[Any]:  # noqa: ANN401
    """Everything that a type is annotated with, also as part of a union."""
    found = list(metadata)
    if get_origin(annotation) is Annotated:
        found += annotation.__metadata__
    if get_origin(annotation) in (Union, UnionType, Annotated):
        for part in get_args(annotation)[: 1 if get_origin(annotation) is Annotated else None]:
            found += markers(part)
    for marker in found:
        if isinstance(marker, type) and marker.__module__.partition(".")[0] == "pymarten":
            raise ConfigurationError(f"a field is marked with {marker.__name__}; write {marker.__name__}() instead")
    return found


_METADATA_TYPES: dict[Metadata, type] = {
    Metadata.LAST_MODIFIED: datetime,
    Metadata.CREATED_AT: datetime,
    Metadata.HEADERS: dict,
    Metadata.DELETED: bool,
    Metadata.DELETED_AT: datetime,
}


def _metadata_fields(models: Iterable[type[BaseModel]]) -> dict[str, Metadata]:
    """The fields of these classes that receive metadata."""
    result: dict[str, Metadata] = {}
    for model in models:
        for name, info in model.model_fields.items():
            for marker in markers(info.annotation, info.metadata):
                if not isinstance(marker, Metadata):
                    continue
                expected = _METADATA_TYPES.get(marker, str)
                found = field_type(model, name)[0]
                if (get_origin(found) or found) is not expected:
                    raise ConfigurationError(f"{model.__name__}.{name} must be of type {expected.__name__}")
                if result.setdefault(name, marker) is not marker:
                    raise ConfigurationError(f"{name} of {model.__name__} is other metadata in another class")
    return result


def _binary_field(models: Sequence[type[BaseModel]]) -> str | None:
    """The field that is stored as bytes. The first class is the base class of the others."""
    found = [
        name
        for model in models
        for name, info in model.model_fields.items()
        if _stored_as_bytes in markers(info.annotation, info.metadata)
    ]
    if len(set(found)) > 1:
        raise ConfigurationError(f"{models[0].__name__} can only have one field of type BinaryData, not {set(found)}")
    if found and len(found) < len(models):
        raise ConfigurationError(f"{models[0].__name__} itself must have the field {found[0]}, not only a subclass")
    return found[0] if found else None


def is_value_type(annotation: object) -> bool:
    """Whether this is a class like ``class OrderId(RootModel[UUID])``, which is stored as the value it holds."""
    return isinstance(annotation, type) and issubclass(annotation, RootModel) and "root" in annotation.model_fields


def value_type_of(annotation: Any) -> type[RootModel[Any]] | None:  # noqa: ANN401
    """The value type that a field is declared with, if any."""
    while not is_value_type(annotation):
        if isinstance(annotation, TypeAliasType):
            annotation = annotation.__value__
        elif get_origin(annotation) is Annotated:
            annotation = get_args(annotation)[0]
        elif get_origin(annotation) in (Union, UnionType):
            options = [option for option in get_args(annotation) if option is not NoneType]
            if len(options) != 1:
                return None
            [annotation] = options
        else:
            return None
    return annotation  # type: ignore[no-any-return]


def plain(value: Any) -> Any:  # noqa: ANN401
    """The value that is stored for one of a value type, and any other value itself."""
    while isinstance(value, RootModel):
        value = value.root
    return value


def as_declared(model: type[BaseModel], field: str, value: object) -> object:
    """A plain value as the field needs it, which may be as a value type."""
    value_type = value_type_of(model.model_fields[field].annotation)
    return value if value_type is None or value is None or isinstance(value, value_type) else value_type(value)


def field_type(model: type[BaseModel], name: str) -> tuple[Any, bool]:
    if computed := model.model_computed_fields.get(name):
        return unwrap(computed.return_type)
    info = model.model_fields.get(name)
    if info is None:
        raise ConfigurationError(f"{model.__name__} has no field {name!r}")
    return unwrap(info.annotation, info.metadata)


@dataclass(frozen=True, slots=True, kw_only=True)
class DocumentMapping[T: BaseModel]:
    """The storage of one document type."""

    model: type[T]
    alias: str
    schema: str
    functions_schema: str
    """Where the functions are that all documents share, which is the schema of the store."""
    tenancy: TenancyStyle
    soft_deleted: bool
    concurrency: Concurrency
    metadata: frozenset[Metadata]
    """What is recorded besides that which always is."""
    gin_index: bool
    indexes: tuple[DocumentIndex, ...]
    duplicated: tuple[str, ...]
    id_field: str
    version_field: str | None
    dotnet_type: str | None
    left_out: frozenset[Metadata] = frozenset()
    """The columns that others have, but not this type."""
    has_version: bool = True
    """Whether there is a column for it, even if nothing checks it."""
    ignored_indexes: frozenset[str] = frozenset()
    projected: bool = False
    """Whether a projection writes these documents, with the version of the stream as their revision."""
    hierarchy: tuple[tuple[type[BaseModel], str], ...] | None = None
    """The classes that share the table, starting with the base class, and what their rows are marked with."""
    foreign_keys: tuple[ForeignKey, ...] = ()
    not_indexed: frozenset[str] = frozenset()
    """Those of the duplicated fields that have no index."""
    column_types: Mapping[str, str] = field(default_factory=dict)
    """Those that were chosen for duplicated fields."""
    required_columns: frozenset[str] = frozenset()
    """The duplicated fields that need a value."""
    tenant_first: bool = False
    """Whether indexes start with the tenant."""
    metadata_fields: Mapping[str, Metadata] = field(default_factory=dict)
    """The fields that are filled in from the columns with metadata."""
    binary_field: str | None = None
    """The field that has a column of its own, and is not in the JSON."""
    partitions: Partitions | None = None
    hilo: Hilo = field(default_factory=Hilo)
    identity_key: bool = False
    """Whether documents without an id get one such as ``invoice/17``."""
    tenant_setting: str | None = None
    """What the policy of the table compares the tenant with, if there is row level security."""
    storage_parameters: Mapping[str, str] = field(default_factory=dict)
    ngrams_without_accents: bool = False

    @property
    def root(self) -> type[BaseModel]:
        """The class whose name the table has."""
        return self.hierarchy[0][0] if self.hierarchy else self.model

    @property
    def stored_type(self) -> str:
        """What marks the rows of documents of this very class."""
        return dict(self.hierarchy or ()).get(self.model, ROOT_TYPE)

    @property
    def narrowed_to(self) -> list[str] | None:
        """The marks of the rows that belong to this class and its subclasses, or `None` if all rows do."""
        if self.model is self.root:
            return None
        return [name for model, name in self.hierarchy or () if issubclass(model, self.model)]

    def class_of(self, stored_type: str) -> type[BaseModel]:
        """The class of a document in a hierarchy."""
        for model, name in self.hierarchy or ():
            if name.lower() == stored_type.lower():
                return model
        raise SchemaMismatchError(
            f"{self.table} has a document of type {stored_type!r}, which is not among the subclasses of"
            f" {self.root.__name__} that were registered"
        )

    def has_fields_of(self, other: type[BaseModel]) -> bool:
        """Whether documents of this class, or some of its subclasses, have the fields of another class."""
        members = [model for model, _ in self.hierarchy or () if issubclass(model, self.model)]
        return any(issubclass(model, other) for model in (self.model, *members))

    def owner_of(self, path: str) -> type[BaseModel]:
        """The first class in the hierarchy that has this field."""
        return _owner_of([model for model, _ in self.hierarchy or ()] or [self.model], path)

    @property
    def table(self) -> str:
        return f"mt_doc_{self.alias}"

    @property
    def location(self) -> Location:
        return self.schema, self.table

    @property
    def conjoined(self) -> bool:
        return self.tenancy is TenancyStyle.CONJOINED

    @property
    def id_type(self) -> str:
        """The PostgreSQL type of the ids."""
        python_type, big = field_type(self.model, self.id_field)
        if python_type is int:
            return "bigint" if big else "integer"
        types = {UUID: "uuid", str: "varchar", date: "date"}
        if python_type not in types:
            raise ConfigurationError(
                f"{self.model.__name__}.{self.id_field} must be a UUID, a str, an int or a date, or a RootModel of one"
            )
        return types[python_type]

    @property
    def sequence_name(self) -> str:
        """What numeric ids are counted under."""
        return self.hilo.sequence_name or runtime_name(self.root)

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

    @property
    def partition_column(self) -> str | None:
        """The column that decides about the partition of a document."""
        if self.partitions is None:
            return None
        by = self.partitions.field
        return by.value if isinstance(by, Metadata) else self.own_column(by)

    @property
    def moving_column(self) -> str | None:
        """The same, if it can change. An id is then only unique together with it, as far as PostgreSQL knows."""
        column = self.partition_column
        return None if column in ("id", "tenant_id") else column

    def own_column(self, path: str) -> str | None:
        """The column that holds a field, unless that is only in the JSON."""
        if path == self.id_field:
            return "id"
        if path == self.binary_field:
            return BINARY_COLUMN
        if path in self.metadata_fields:
            return self.metadata_fields[path].value
        return path.replace(".", "_") if path in self.duplicated else None

    def id_of(self, document: BaseModel) -> Any:  # noqa: ANN401
        """The id as it is stored."""
        return plain(getattr(document, self.id_field))

    @property
    def id_name(self) -> str:
        """The type of the ids in Python."""
        annotation = self.model.model_fields[self.id_field].annotation
        name: str = (value_type_of(annotation) or field_type(self.model, self.id_field)[0]).__name__
        return name

    def is_own_id(self, value: object) -> bool:
        """Whether a stored value can be an id."""
        python_type, _ = field_type(self.model, self.id_field)
        return isinstance(value, python_type) and not isinstance(value, bool | datetime)

    def is_declared_id(self, value: object) -> bool:
        """Whether this is an id of the type that the model has."""
        value_type = value_type_of(self.model.model_fields[self.id_field].annotation)
        return self.is_own_id(plain(value)) and isinstance(value, value_type or object) == (
            value_type is not None or not isinstance(value, RootModel)
        )


class FromStore(Enum):
    """Stands for a setting that the store decides about."""

    VALUE = auto()


def _check_partitions(model: type[BaseModel], partitions: Partitions, requirements: Mapping[Metadata, bool]) -> None:
    by: str | Metadata = partitions.field
    if isinstance(by, Metadata):
        if by not in (Metadata.TENANT_ID, Metadata.DELETED):
            raise ConfigurationError(f"{by.name} cannot decide about partitions")
        if not requirements[by]:
            raise ConfigurationError(f"{model.__name__} has no {by.name}, so it cannot decide about partitions")
        return
    _check_path(model, by)
    owner: type[BaseModel] = model
    *outer, name = by.split(".")
    for step in outer:
        if may_be_none(_declared(owner, step)):
            raise ConfigurationError(f"{model.__name__}.{by} decides about partitions, so {step} cannot be None")
        owner = field_type(owner, step)[0]
    if may_be_none(_declared(owner, name)):
        raise ConfigurationError(f"{model.__name__}.{by} decides about partitions, so it cannot be None")
    if isinstance(partitions, RollingPartitions | Hypertable) and field_type(owner, name)[0] not in (datetime, date):
        raise ConfigurationError(f"{model.__name__}.{by} needs to be a time for partitions of periods")


def _declared(model: type[BaseModel], name: str) -> Any:  # noqa: ANN401
    computed = model.model_computed_fields.get(name)
    return computed.return_type if computed else model.model_fields[name].annotation


class DocumentRegistry:
    """The document types of a store. Types that need no settings can be used without registering them."""

    def __init__(self, options: StoreOptions) -> None:
        self._options = options
        self._mappings: dict[type[BaseModel], DocumentMapping[Any]] = {}
        own = tenant_setting(options.row_level_security)
        self.tenant_settings: set[str] = {own} if own else set()
        """Those that sessions tell PostgreSQL their tenant with."""
        self._subclasses: dict[type[BaseModel], DocumentMapping[Any]] = {}
        self._projected: dict[type[BaseModel], int] = {}
        self._expected: dict[type[BaseModel], int] = {}
        """The documents that projections write, with the version of the projection."""
        self._shared: set[type[BaseModel]] = set()
        """Those of them that all tenants share."""
        self.has_databases = False
        """Whether tenants have databases of their own."""

    def referenced_by(self, mapping: DocumentMapping[Any]) -> list[DocumentMapping[Any]]:
        """The document types that a type has foreign keys to, each with the settings of its table."""
        models = dict.fromkeys(key.references for key in mapping.foreign_keys if not isinstance(key.references, str))
        return list({found.location: found for found in map(self.table_of, models)}.values())

    @property
    def schemas(self) -> list[str]:
        """All that have tables of the store, except for those of projections with a table of their own."""
        own = (self.mapping_for(model).schema for model in self.models)
        return list(dict.fromkeys((self._options.schema, self._options.schema_of_events, *own)))

    def table_of(self, model: type[BaseModel]) -> DocumentMapping[Any]:
        """The settings of the table that a class is in, which are those of its base class."""
        return self.mapping_for(self.mapping_for(model).root)

    def session_tenant(self, tenant: str | None) -> str:
        """The tenant of a session that was asked for with this one."""
        if self._options.tenancy is TenancyStyle.SINGLE and not self.has_databases:
            if tenant is not None and not self.has_tenants:
                raise ConfigurationError("this store has no tenants")
            return self._options.tenant_id_style.correct(tenant) if tenant else UNNAMED_TENANT
        if not tenant:
            raise ConfigurationError("this store is multi-tenant, so a session needs a tenant")
        return self._options.tenant_id_style.correct(tenant)

    @property
    def has_tenants(self) -> bool:
        return any(mapping.conjoined for mapping in self._mappings.values())

    @property
    def models(self) -> list[type[BaseModel]]:
        """Every type that is known to be stored in a table of its own."""
        expected = self._projected | self._expected
        return [*self._mappings, *(expected.keys() - self._mappings.keys() - self._subclasses.keys())]

    @property
    def registered(self) -> Iterable[DocumentMapping[Any]]:
        """Those that are registered or were used, without subclasses in the table of another type."""
        return self._mappings.values()

    def described(self) -> list[DocumentMapping[Any]]:
        """All of them, by name. Those that are not registered yet still can be."""
        scratch = copy(self)
        scratch._mappings, scratch._subclasses = dict(self._mappings), dict(self._subclasses)
        return [scratch.mapping_for(model) for model in sorted(self.models, key=lambda model: model.__name__)]

    def expect(self, models: Iterable[type[BaseModel]]) -> None:
        """Note that these will be stored, so that they have a table from the start. They can still be registered."""
        self._expected.update(dict.fromkeys(models, 1))

    def project(self, model: type[BaseModel], version: int = 1, *, is_shared: bool = False) -> None:
        """Note that a projection writes these documents. As in .NET, their revision is the version of the stream.

        Those of later versions of the projection get a table of their own. Shared ones belong to no tenant.
        """
        if model in self._mappings or model in self._subclasses or model in self._projected:
            raise ConfigurationError(
                f"{model.__name__} is already registered or in use; call store.projections.snapshot() once, and first"
            )
        self._projected[model] = version
        if is_shared:
            self._shared.add(model)

    def register[T: BaseModel](
        self,
        model: type[T],
        *,
        alias: str | None = None,
        schema: str | None = None,
        tenancy: TenancyStyle | None = None,
        soft_deleted: bool | None = None,
        concurrency: Concurrency | None = None,
        metadata: bool | Iterable[Metadata] | None = None,
        informational: bool | None = None,
        start_indexes_by_tenant: bool | None = None,
        gin_index: bool = False,
        indexes: Iterable[DocumentIndex] = (),
        duplicated: Iterable[str | Duplicate] = (),
        id_field: str = "id",
        version_field: str = "version",
        dotnet_type: str | None = None,
        ignored_indexes: Iterable[str] = (),
        subclasses: Iterable[type[T]] | Mapping[type[T], str | None] | None = None,
        foreign_keys: Iterable[ForeignKey] = (),
        partition_by: Partitions | Literal[Metadata.DELETED] | FromStore | None = FromStore.VALUE,
        row_level_security: bool | str | None = None,
        storage_parameters: Mapping[str, StorageValue] | None = None,
        hilo: Hilo | None = None,
        identity_key: bool = False,
    ) -> None:
        """Choose how a document type is stored. The settings must match those of any .NET store on the same database.

        - `alias` names the table, `mt_doc_<alias>`. It is the lower-case class name by default.
        - `schema` is where the table is, if that is not the schema of the store.
        - `tenancy` is the store's by default.
        - `soft_deleted` marks deleted documents instead of removing them. The model may have the fields `deleted: bool`
          and `deleted_at: datetime | None`, which are then filled in.
        - `version_field` receives the version if there is `concurrency` control and the model has such a field.
        - `metadata` records correlation ids, user names, headers and the creation time, or only those that are given.
          Fields of the model that are annotated with `Metadata` do this too.
        - `informational` can be `False` to do without the time of the last change, the .NET type, and a version that
          nothing checks. What fields, indexes and `concurrency` need is still there.
        - `start_indexes_by_tenant` puts the tenant first in each `Index` on fields of a multi-tenant type, unless it is
          `unique` for all tenants. Queries for one tenant need this if there are many documents.
        - Without these, and `soft_deleted`, `StoreOptions.document_defaults` decides.
        - `duplicated` fields are copied to columns of their own. With `Duplicate`, these can have another type.
        - `dotnet_type` is the full name of the .NET class, if .NET needs to see it.
        - `ignored_indexes` are the names of indexes that are up to others, and are not created, changed or dropped.
        - `subclasses` are stored in the same table. Loading or querying one class also finds its subclasses, each
          document as what it was stored as. A mapping can give them other names than those .NET would.
        - `foreign_keys` are fields that refer to other documents. They are duplicated as well. `save_changes` writes
          documents after those that they refer to.
        - `partition_by` splits the table, so that queries for some values only look at a part of it. The field gets a
          column of its own. `Metadata.DELETED` keeps deleted documents apart. For multi-tenant types, the default is
          what `StoreOptions.partition_tenants` says, and `None` makes an exception.
        - `row_level_security` makes an exception from `StoreOptions.row_level_security`.
        - `storage_parameters` are those of PostgreSQL for the table, such as ``{"fillfactor": 90}``. The fill factor
          only affects what is written from then on. Parameters that you do not name stay as they are in the database.
        - `hilo` says how numeric ids are assigned, if not as in `StoreOptions.hilo`.
        - `identity_key` gives documents with a `str` as their id one that is made of the alias and a number, such as
          ``invoice/17``, if they have none when they are saved.
        """
        if model in self._mappings or model in self._subclasses:
            raise ConfigurationError(f"{model.__name__} is already registered or in use")
        if schema is not None:
            check_schema(schema)
        defaults = self._options.document_defaults
        soft_deleted = defaults.soft_deleted if soft_deleted is None else soft_deleted
        if concurrency is Concurrency.OPTIMISTIC and model in self._projected:
            raise ConfigurationError(
                f"{model.__name__} is written by a projection, which stores the version of the events as a revision, so"
                " it cannot have Concurrency.OPTIMISTIC"
            )
        concurrency = concurrency or defaults.concurrency or Concurrency.NONE
        metadata = defaults.metadata if metadata is None else metadata
        if start_indexes_by_tenant is None:
            start_indexes_by_tenant = defaults.start_indexes_by_tenant
        informational = defaults.informational if informational is None else informational
        if model in self._projected:
            concurrency = Concurrency.REVISIONS
            required = TenancyStyle.SINGLE if model in self._shared else self._options.tenancy
            if (tenancy or required) is not required:
                raise ConfigurationError(f"{model.__name__} is a snapshot, so its tenancy must be {required.name}")
            tenancy = required
        hierarchy = None if subclasses is None else self._hierarchy(model, subclasses)
        models = [member for member, _ in hierarchy or ()] or [model]
        for member in models:
            if member is not model and member in self._projected:
                self._check_projected(member, model, concurrency, tenancy or self._options.tenancy)
        indexes, foreign_keys = tuple(indexes), tuple(dict.fromkeys(foreign_keys))
        chosen = [Duplicate(given) if isinstance(given, str) else given for given in duplicated]
        copied = tuple(given.field for given in chosen)
        referring = [key.field for key in foreign_keys if key.field != id_field]
        external = {key.field for key in foreign_keys if isinstance(key.references, str)}
        internal = {key.field for key in foreign_keys if not isinstance(key.references, str)}
        partitions = self._partitions(partition_by, tenancy or self._options.tenancy)
        if partitions is None and partition_by is FromStore.VALUE and soft_deleted and defaults.partition_by_deletion:
            partitions = BY_DELETION
        if partitions and isinstance(partitions.field, str) and partitions.field != id_field:
            referring.append(partitions.field)
            external.add(partitions.field)
        not_indexed = external - internal - set(copied) | {given.field for given in chosen if not given.indexed}
        copied = tuple(dict.fromkeys((*copied, *referring)))
        metadata_fields = _metadata_fields(models)
        requirements = {
            Metadata.TENANT_ID: (tenancy or self._options.tenancy) is TenancyStyle.CONJOINED,
            Metadata.DELETED: soft_deleted,
            Metadata.DELETED_AT: soft_deleted,
            Metadata.STORED_TYPE: hierarchy is not None,
        }
        if partitions:
            _check_partitions(model, partitions, requirements)
            if storage_parameters and not isinstance(partitions, Hypertable):
                raise ConfigurationError(
                    f"PostgreSQL has no storage parameters for tables with partitions, such as {model.__name__}"
                )
        for marker in (path for index in indexes for path in _fields_of(index) if isinstance(path, Metadata)):
            if not requirements.get(marker, True):
                raise ConfigurationError(f"{model.__name__} has no {marker.name} to put in an index; see `Metadata`")
        for name, marker in metadata_fields.items():
            if not requirements.get(marker, True):
                raise ConfigurationError(f"{model.__name__} has no {marker.name} for {name}; see `Metadata`")
            if name in copied:
                raise ConfigurationError(f"{model.__name__}.{name} has a column already, so it cannot be duplicated")
        if not isinstance(metadata, bool):
            recorded = frozenset(metadata)
            if others := recorded - OPTIONAL_METADATA:
                names = ", ".join(sorted(other.name for other in others))
                raise ConfigurationError(f"{names} cannot be chosen; see the other settings of {model.__name__}")
        else:
            recorded = OPTIONAL_METADATA if metadata else frozenset()
        indexed = [path for index in indexes for path in _fields_of(index)]
        recorded |= OPTIONAL_METADATA & {*metadata_fields.values(), *indexed}
        for path in (*copied, *(path for path in indexed if not isinstance(path, Metadata))):
            _check_path(_owner_of(models, path), path)
        for given in chosen:
            if given.field == id_field:
                raise ConfigurationError(
                    f"{model.__name__}.{id_field} has a column already, so it cannot be duplicated"
                )
            if _check_path(_owner_of(models, given.field), given.field) is bytes:
                raise ConfigurationError(f"{model.__name__}.{given.field} is binary, so it cannot be duplicated")
        binary_field = _binary_field(models)
        if binary_field in (*copied, *indexed):
            raise ConfigurationError(
                f"{model.__name__}.{binary_field} is binary, so it cannot be duplicated or indexed"
            )
        left_out: frozenset[Metadata] = (
            frozenset() if informational else INFORMATIONAL - {*metadata_fields.values(), *indexed}
        )
        if (
            Metadata.LAST_MODIFIED in left_out
            and partitions
            and partitions.field
            not in {
                id_field,
                Metadata.TENANT_ID,
                Metadata.DELETED,
            }
        ):
            # Otherwise nothing tells which copy of a document counts, if .NET has moved it.
            raise ConfigurationError(
                f"the partitions of {model.__name__} need the time of the last change, so it must be `informational`"
            )
        has_version = concurrency is not Concurrency.NONE and version_field in model.model_fields
        if has_version:
            expected = int if concurrency is Concurrency.REVISIONS else UUID
            if field_type(model, version_field)[0] is not expected:
                raise ConfigurationError(f"{model.__name__}.{version_field} must be of type {expected.__name__}")

        alias = (alias or document_name(model)).lower()
        if not re.fullmatch(r"\w+", alias):
            raise ConfigurationError(f"{alias!r} cannot be the name of a table; give {model.__name__} an alias")
        if (version := self._projected.get(model, 1)) > 1:
            alias = f"{alias.removesuffix(f'_{version}')}_{version}"
        mapping = DocumentMapping(
            model=model,
            alias=alias,
            schema=schema or self._options.schema,
            functions_schema=self._options.schema,
            tenancy=tenancy or self._options.tenancy,
            soft_deleted=soft_deleted,
            concurrency=concurrency,
            metadata=recorded,
            left_out=left_out,
            has_version=informational or concurrency is not Concurrency.NONE,
            metadata_fields=metadata_fields,
            binary_field=binary_field,
            gin_index=gin_index,
            indexes=indexes,
            duplicated=copied,
            id_field=id_field,
            version_field=version_field if has_version else None,
            dotnet_type=dotnet_type,
            ignored_indexes=frozenset(ignored_indexes),
            projected=model in self._projected,
            hierarchy=hierarchy,
            foreign_keys=foreign_keys,
            not_indexed=frozenset(not_indexed),
            column_types={given.field: given.type for given in chosen if given.type},
            required_columns=frozenset(given.field for given in chosen if given.not_null),
            tenant_first=start_indexes_by_tenant and (tenancy or self._options.tenancy) is TenancyStyle.CONJOINED,
            partitions=partitions,
            hilo=hilo or self._options.hilo,
            identity_key=identity_key,
            storage_parameters=parameters.storage_parameters(storage_parameters or {}),
            ngrams_without_accents=self._options.ngrams_without_accents,
            tenant_setting=self._tenant_setting(model, row_level_security, tenancy or self._options.tenancy),
        )
        if mapping.tenant_setting:
            self.tenant_settings.add(mapping.tenant_setting)
        if len(mapping.table) > MAX_IDENTIFIER:
            raise ConfigurationError(f"{mapping.table} is too long for a table name; give {model.__name__} an alias")
        for other in self._mappings.values():
            if other.location == mapping.location:
                raise ConfigurationError(f"{model.__name__} and {other.model.__name__} would share {mapping.table}")
        id_type = mapping.id_type  # This also checks the id field.
        if identity_key and id_type != "varchar":
            raise ConfigurationError(f"{model.__name__} needs a str as its id for `identity_key`")
        if hilo and not identity_key and id_type not in ("integer", "bigint"):
            raise ConfigurationError(f"{model.__name__} does not count its ids, so `hilo` has no meaning for it")
        self._mappings[model] = mapping
        shared: DocumentMapping[Any] = mapping
        self._subclasses |= {
            member: replace(
                shared, model=member, dotnet_type=None, projected=shared.projected or member in self._projected
            )
            for member in models
            if member is not model
        }

    def _check_projected(
        self, member: type[BaseModel], root: type[BaseModel], concurrency: Concurrency, tenancy: TenancyStyle
    ) -> None:
        """Whether what a projection writes can share the table of this type."""
        if concurrency is not Concurrency.REVISIONS:
            # As in .NET, the base class decides. Without revisions, nothing tells which events a document has seen.
            raise ConfigurationError(
                f"{member.__name__} is a snapshot, so register {root.__name__} with Concurrency.REVISIONS"
            )
        required = TenancyStyle.SINGLE if member in self._shared else self._options.tenancy
        if tenancy is not required:
            raise ConfigurationError(
                f"{member.__name__} is a snapshot, so the tenancy of {root.__name__} must be {required.name}"
            )
        if self._projected[member] > 1:
            raise ConfigurationError(
                f"version {self._projected[member]} of the snapshot {member.__name__} needs a table of its own, so it"
                f" cannot be a subclass of {root.__name__}"
            )

    def _partitions(
        self, given: Partitions | Literal[Metadata.DELETED] | FromStore | None, tenancy: TenancyStyle
    ) -> Partitions | None:
        if isinstance(given, FromStore):
            return self._options.partition_tenants if tenancy is TenancyStyle.CONJOINED else None
        if isinstance(given, ManagedTenantPartitions) and given != self._options.partition_tenants:
            raise ConfigurationError("ManagedTenantPartitions are for StoreOptions.partition_tenants")
        return BY_DELETION if given is Metadata.DELETED else given

    def _tenant_setting(self, model: type[BaseModel], given: bool | str | None, tenancy: TenancyStyle) -> str | None:
        if tenancy is not TenancyStyle.CONJOINED:
            if given:
                raise ConfigurationError(f"{model.__name__} is not multi-tenant, so it has no row level security")
            return None
        if given is None or given is True:
            return tenant_setting(self._options.row_level_security) or tenant_setting(given or False)
        return tenant_setting(given)

    def _hierarchy[T: BaseModel](
        self, model: type[T], subclasses: Iterable[type[T]] | Mapping[type[T], str | None]
    ) -> tuple[tuple[type[BaseModel], str], ...]:
        given = subclasses if isinstance(subclasses, Mapping) else dict.fromkeys(subclasses)
        members: list[tuple[type[BaseModel], str]] = [(model, ROOT_TYPE)]
        for member, given_name in given.items():
            if not issubclass(member, model) or member is model:
                raise ConfigurationError(f"{member.__name__} is not a subclass of {model.__name__}")
            if member in self._mappings or member in self._subclasses:
                raise ConfigurationError(f"{member.__name__} is already registered or in use")
            name = given_name or type_alias(member.__name__ if "[" in member.__name__ else document_name(member))
            if not re.fullmatch(r"\w+", name):
                raise ConfigurationError(f"{name!r} cannot be the name of a subclass")
            if name.lower() in {other.lower() for _, other in members}:
                raise ConfigurationError(f"two classes of the hierarchy of {model.__name__} are called {name!r}")
            members.append((member, name))
        return tuple(members)

    def id_field_of(self, model: type[BaseModel]) -> str:
        """The name of the id, without deciding yet how the type is stored."""
        return self._mappings[model].id_field if model in self._mappings else "id"

    def mapping_for[T: BaseModel](self, model: type[T]) -> DocumentMapping[T]:
        if model in self._subclasses:
            return self._subclasses[model]
        if model not in self._mappings:
            for base in model.__mro__[1:]:
                if base in self._subclasses or (base in self._mappings and self._mappings[base].hierarchy):
                    raise ConfigurationError(
                        f"{model.__name__} is not among the registered subclasses of {base.__name__}; add it to them,"
                        " or register it to give it a table of its own"
                    )
            self.register(model)
        return self._mappings[model]


def _owner_of(models: Iterable[type[BaseModel]], path: str) -> type[BaseModel]:
    first, *others = models
    name = path.partition(".")[0]
    return next(
        (model for model in (first, *others) if name in model.model_fields | model.model_computed_fields), first
    )


def _fields_of(index: DocumentIndex) -> tuple[str | Metadata, ...]:
    if isinstance(index, Index):
        return (*index.fields, *index.include)
    return index.fields if isinstance(index, FullTextIndex) else (index.field,)


def _check_path(model: type[BaseModel], path: str) -> Any:  # noqa: ANN401
    """The type of a field, which can be within another."""
    current: Any = model
    for name in path.split("."):
        if not (isinstance(current, type) and issubclass(current, BaseModel)):
            raise ConfigurationError(f"{model.__name__} has no field {path!r}")
        current, _ = field_type(current, name)
    return current
