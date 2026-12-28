"""The indexes that a document type can have."""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from enum import Enum

from pymarten.errors import ConfigurationError
from pymarten.metadata import Metadata

# PostgreSQL gets these as part of the SQL, where only plain names can do no harm.
_CONFIGURATION = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]{0,62}(\.[a-zA-Z_][a-zA-Z0-9_]{0,62})?")
_NAME = re.compile(r"[a-z_][a-z0-9_]*")


class IndexMethod(Enum):
    """How PostgreSQL organises an index."""

    BTREE = "btree"
    HASH = "hash"
    GIST = "gist"
    GIN = "gin"
    BRIN = "brin"


class IndexCasing(Enum):
    """How the text in an index is changed."""

    LOWER = "lower"
    """For conditions such as `istartswith`, which compare the text in lower case."""
    UPPER = "upper"


@dataclass(frozen=True, slots=True, init=False)
class Index:
    """An index on one or more fields::

        Index("address.city")
        Index("name", unique=True, casing=IndexCasing.LOWER)
        Index(Metadata.LAST_MODIFIED)

    - `per_tenant` lets documents of different tenants have the same `unique` values.
    - `where` is SQL that limits the index to some rows: ``where="(data ->> 'Total')::int > 100"``.
    - `include` are duplicated fields that are copied to the index.
    - `nulls_distinct=False` allows only one document without a value in a `unique` index.
    - `concurrent` builds it without blocking those who write, if the table exists already. That takes longer, and only
      `store.storage.apply_all_configured_changes_to_database()` does it, not the first use of the table.
    """

    fields: tuple[str | Metadata, ...]
    unique: bool
    name: str | None
    casing: IndexCasing | None
    method: IndexMethod
    descending: bool
    nulls_first: bool | None
    nulls_distinct: bool
    per_tenant: bool
    where: str | None
    include: tuple[str, ...]
    collation: str | None
    fill_factor: int | None
    concurrent: bool

    def __init__(
        self,
        *fields: str | Metadata,
        unique: bool = False,
        name: str | None = None,
        casing: IndexCasing | None = None,
        method: IndexMethod = IndexMethod.BTREE,
        descending: bool = False,
        nulls_first: bool | None = None,
        nulls_distinct: bool = True,
        per_tenant: bool = False,
        where: str | None = None,
        include: Iterable[str] = (),
        collation: str | None = None,
        fill_factor: int | None = None,
        concurrent: bool = False,
    ) -> None:
        if not fields:
            raise ConfigurationError("an index needs at least one field")
        if method is not IndexMethod.BTREE and (unique or descending or nulls_first is not None):
            raise ConfigurationError(f"a {method.value} index has no order and cannot be unique")
        _check_name(name)
        values = {
            "fields": fields,
            "unique": unique,
            "name": name,
            "casing": casing,
            "method": method,
            "descending": descending,
            "nulls_first": nulls_first,
            "nulls_distinct": nulls_distinct,
            "per_tenant": per_tenant,
            "where": where,
            "include": tuple(include),
            "collation": collation,
            "fill_factor": fill_factor,
            "concurrent": concurrent,
        }
        for key, value in values.items():
            object.__setattr__(self, key, value)


@dataclass(frozen=True, slots=True)
class GinIndex:
    """A GIN index on one list or object in the documents, which finds what it contains.

    It helps `contains`, `contains_all`, and what `any` compares with ``==``, as in .NET. The option `gin_index` covers
    whole documents instead, which takes more space.
    """

    field: str
    name: str | None = None
    concurrent: bool = False

    def __post_init__(self) -> None:
        _check_name(self.name)


class TextWeight(Enum):
    """How much a match in a field counts for the rank of a document, from `A` for the most to `D` for the least."""

    A = "A"
    B = "B"
    C = "C"
    D = "D"


@dataclass(frozen=True, slots=True, init=False)
class FullTextIndex:
    """An index for `text_search`, on some fields or on all text of the documents::

        FullTextIndex("title", "body")
        FullTextIndex({"title": TextWeight.A, "body": TextWeight.B})
        FullTextIndex("titolo", config="italian")
        FullTextIndex(sql="(data ->> 'Title') || ' ' || (data -> 'Author' ->> 'Name')")

    Searches with the same `config`, which is a text search configuration of PostgreSQL, then look at these fields only.
    As in .NET, documents where one of the fields is null are not found, unless the fields have weights.

    `sql` is an expression of your own for the text, with the columns of the table. It becomes part of the SQL as it is,
    so it must not come from outside.
    """

    fields: tuple[str, ...]
    weights: Mapping[str, TextWeight] = dataclass_field(hash=False)
    sql: str | None
    config: str
    name: str | None
    concurrent: bool

    def __init__(
        self,
        *fields: str | Mapping[str, TextWeight],
        sql: str | None = None,
        config: str = "english",
        name: str | None = None,
        concurrent: bool = False,
    ) -> None:
        check_configuration(config)
        _check_name(name)
        if sql is not None and (fields or not sql.strip()):
            raise ConfigurationError("a full-text index is over fields or an SQL expression, not both")
        weights: dict[str, TextWeight] = {}
        names = [given for given in fields if isinstance(given, str)]
        if len(names) < len(fields):
            weights = {key: weight for given in fields if not isinstance(given, str) for key, weight in given.items()}
            if names:
                raise ConfigurationError("either all fields of a full-text index have weights, or none")
            if len(set(weights.values())) < 2:
                raise ConfigurationError("weights only matter if there are at least two different ones")
        values = {"fields": (*names, *weights), "weights": weights, "sql": sql, "config": config, "name": name}
        for key, value in {**values, "concurrent": concurrent}.items():
            object.__setattr__(self, key, value)


@dataclass(frozen=True, slots=True)
class NgramIndex:
    """An index for `ngram_search`, which finds parts of words in a field."""

    field: str
    name: str | None = None
    concurrent: bool = False

    def __post_init__(self) -> None:
        _check_name(self.name)


class VectorDistance(Enum):
    """How far apart two vectors are. Use the kind that the model which makes them was trained for."""

    COSINE = "<=>"
    L2 = "<->"
    INNER_PRODUCT = "<#>"
    """The negative inner product, so that smaller is closer here too."""


@dataclass(frozen=True, slots=True, kw_only=True)
class VectorIndex:
    """An HNSW index for `vector_search`, on a field with a list of numbers. All must have the same `dimensions`.

    `m` and `ef_construction` are the settings of pgvector: higher values find more and cost more.
    """

    field: str = dataclass_field(kw_only=False)
    dimensions: int
    distance: VectorDistance = VectorDistance.COSINE
    m: int | None = None
    ef_construction: int | None = None
    name: str | None = None
    concurrent: bool = False

    def __post_init__(self) -> None:
        _check_name(self.name)
        if self.dimensions < 1:
            raise ConfigurationError("a vector index needs the number of dimensions")


class SpatialType(Enum):
    """How PostGIS measures."""

    GEOGRAPHY = "geography"
    """On the globe, in metres."""
    GEOMETRY = "geometry"
    """On a plane, in the units of the coordinates. This is faster, but degrees are not equally long everywhere."""


@dataclass(frozen=True, slots=True, kw_only=True)
class SpatialIndex:
    """A GiST index for the conditions of `spatial`, on a field with a shape. It only helps those of the same `kind`."""

    field: str = dataclass_field(kw_only=False)
    kind: SpatialType = SpatialType.GEOGRAPHY
    name: str | None = None
    concurrent: bool = False

    def __post_init__(self) -> None:
        _check_name(self.name)


type DocumentIndex = Index | GinIndex | FullTextIndex | NgramIndex | VectorIndex | SpatialIndex


def check_configuration(name: str) -> None:
    if not _CONFIGURATION.fullmatch(name):
        raise ConfigurationError(f"{name!r} cannot be the name of a text search configuration")


def _check_name(name: str | None) -> None:
    if name is not None and not _NAME.fullmatch(name):
        raise ConfigurationError(f"{name!r} cannot be the name of an index; use lower-case letters, digits and _")
