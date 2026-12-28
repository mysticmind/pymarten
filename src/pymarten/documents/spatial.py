"""Conditions about places and areas. This needs the extension PostGIS."""

from typing import Any, override

import sqlalchemy as sa
from pydantic import BaseModel
from sqlalchemy.sql.compiler import SQLCompiler

from pymarten.documents.expressions import Cases, Condition, Expression, Field, Fields, whole
from pymarten.documents.indexes import SpatialType


class _Shape(Expression):
    """What PostGIS makes of GeoJSON. The index has exactly the same expression, or PostgreSQL would not use it."""

    inherit_cache = False

    def __init__(self, text: sa.ColumnElement[Any], kind: SpatialType) -> None:
        self._text = text
        self._kind = kind

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        return f"CAST(ST_GeomFromGeoJSON({compiler.process(self._text, **kw)}) as {self._kind.value})"


class _Distance(Expression):
    inherit_cache = False
    type: sa.types.TypeEngine[Any] = sa.Float()

    def __init__(self, stored: _Shape, other: _Shape) -> None:
        self._stored = stored
        self._other = other

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        return f"({compiler.process(self._stored, **kw)} <-> {compiler.process(self._other, **kw)})"


class Spatial:
    """A shape in a document, in conditions. See `spatial`."""

    def __init__(self, field: Field, kind: SpatialType) -> None:
        self._field = field
        self._kind = kind

    def distance_to(self, shape: BaseModel) -> sa.ColumnElement[float]:
        """How far away something is, to sort by or to select. It is null for documents without a shape."""
        return _Distance(self._stored(self._kind), _given(shape, self._kind))

    def is_within(self, distance: float, of: BaseModel) -> Condition:
        """Whether something is at most this far away."""
        limit = sa.literal(distance, sa.Float())
        return Condition("ST_DWithin({}, {}, {})", self._stored(self._kind), _given(of, self._kind), limit)

    def contains(self, shape: BaseModel) -> Condition:
        """Whether all of something is inside, and not only on the border.

        PostGIS only knows this on a plane, so it takes an index for `SpatialType.GEOMETRY`.
        """
        kind = SpatialType.GEOMETRY
        return Condition("ST_Contains({}, {})", self._stored(kind), _given(shape, kind))

    def intersects(self, shape: BaseModel) -> Condition:
        """Whether the two have any place in common."""
        return Condition("ST_Intersects({}, {})", self._stored(self._kind), _given(shape, self._kind))

    def _stored(self, kind: SpatialType) -> _Shape:
        return _Shape(self._field, kind)


def spatial(field: Fields | Cases, kind: SpatialType = SpatialType.GEOGRAPHY) -> Spatial:
    """Ask where the shape in a field is, such as a `Point`::

        here = Point.at(-122.33, 47.61)
        place = spatial(s.location)
        await session.query(Shop).where(place.is_within(5000, of=here)).order_by(place.distance_to(here)).to_list()

    Distances are in metres, or in degrees with `SpatialType.GEOMETRY`. The field can have any type that is stored as
    GeoJSON. This needs the extension `postgis`, which comes with a `SpatialIndex` or
    ``StoreOptions(extensions={"postgis"})``.
    """
    return Spatial(whole(field), kind)


def _given(shape: BaseModel, kind: SpatialType) -> _Shape:
    return _Shape(sa.literal(shape.model_dump_json(by_alias=True, exclude_none=True), sa.Text()), kind)
