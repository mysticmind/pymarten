"""Search for documents with similar meaning, by vectors that stand for it. This needs the extension pgvector."""

from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, override

import sqlalchemy as sa
from sqlalchemy.sql.compiler import SQLCompiler

from pymarten.documents.expressions import Expression, Field
from pymarten.documents.indexes import VectorDistance, VectorIndex
from pymarten.documents.mapping import DocumentMapping
from pymarten.errors import ConfigurationError

_LEAST_CANDIDATES = 40
"""How many candidates pgvector considers unless told otherwise."""
_MOST_CANDIDATES = 1000


@dataclass(frozen=True, slots=True)
class VectorMatch[T]:
    document: T
    distance: float
    """How far away it is. Smaller is closer, whatever the kind of distance."""


@dataclass(frozen=True, slots=True)
class HybridMatch[T]:
    document: T
    score: float
    """Larger is better. It only means something in comparison to others of the same search."""


class DistanceTo(Expression):
    """The distance between a vector in a document and another one."""

    inherit_cache = False
    type: sa.types.TypeEngine[Any] = sa.Float()

    def __init__(self, stored: Field, vector: Sequence[float], distance: VectorDistance) -> None:
        self._stored = stored
        self._vector = sa.literal(vector_text(vector), sa.Text())
        self._size = len(vector)
        self._distance = distance

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        stored, vector = (compiler.process(part, **kw) for part in (self._stored, self._vector))
        # Exactly as in the index, or PostgreSQL would not use that.
        return f"(CAST({stored} as vector({self._size})) {self._distance.value} CAST({vector} as vector({self._size})))"


def vector_text(vector: Iterable[float]) -> str:
    """A vector as pgvector reads it."""
    return f"[{','.join(repr(float(number)) for number in vector)}]"


def distance_to(
    mapping: DocumentMapping[Any], stored: Field, vector: Iterable[float], distance: VectorDistance | None
) -> tuple[DistanceTo, bool]:
    """The distance that a search sorts by, and whether there is an index on the field."""
    numbers = [float(number) for number in vector]
    path = ".".join(str(step.key) for step in stored.path)
    indexes = [index for index in mapping.indexes if isinstance(index, VectorIndex) and index.field == path]
    sizes = {index.dimensions for index in indexes}
    if not numbers or (sizes and len(numbers) not in sizes):
        expected = " or ".join(map(str, sorted(sizes))) or "at least one"
        raise ConfigurationError(
            f"the vector has {len(numbers)} dimensions, but {mapping.model.__name__}.{path} has {expected}; use the"
            " model that the stored vectors are from"
        )
    if distance is None:
        distances = {index.distance for index in indexes} or {VectorDistance.COSINE}
        if len(distances) > 1:
            raise ConfigurationError(
                f"{mapping.model.__name__}.{path} has indexes for several kinds of distance, so the search has to say"
                " which one it needs"
            )
        [distance] = distances
    return DistanceTo(stored, numbers, distance), bool(indexes)


def scan_settings(count: int) -> sa.ColumnElement[Any]:
    """Make the index consider enough candidates, until the transaction ends.

    By default, it gives up after 40, and that is before any other conditions.
    """
    candidates = min(max(count, _LEAST_CANDIDATES), _MOST_CANDIDATES)
    can_continue = "string_to_array(extversion, '.')::int[] >= array[0, 8]"
    return sa.select(
        sa.func.set_config("hnsw.ef_search", str(candidates), sa.true()),
        sa.case(
            (
                sa.literal_column(can_continue, sa.Boolean()),
                sa.func.set_config("hnsw.iterative_scan", "strict_order", sa.true()),
            )
        ),
    ).select_from(sa.text("pg_extension where extname = 'vector'"))  # type: ignore[return-value]


def fuse[T](rankings: Iterable[Sequence[T]], identify: Callable[[T], Any], k: int) -> list[HybridMatch[T]]:
    """Combine rankings: a document gets ``1 / (k + rank)`` from each that has it."""
    scores: dict[Any, float] = defaultdict(float)
    best: dict[Any, tuple[int, T]] = {}
    for ranking in rankings:
        for rank, document in enumerate(ranking, 1):
            key = identify(document)
            scores[key] += 1 / (k + rank)
            if key not in best or rank < best[key][0]:
                best[key] = rank, document
    order = sorted(scores, key=lambda key: (-scores[key], best[key][0], key))
    return [HybridMatch(best[key][1], scores[key]) for key in order]
