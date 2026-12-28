"""Shapes on a map, as documents store them: in GeoJSON. .NET writes those of NetTopologySuite in the same way."""

from typing import Literal, Self

from pydantic import BaseModel, Field

type Position = tuple[float, float] | tuple[float, float, float]
"""Longitude and latitude, in this order, and maybe a height."""


# The names of GeoJSON never change, whatever the casing of the store.
class Point(BaseModel, frozen=True):
    """One place: ``Point.at(-122.33, 47.61)``."""

    type: Literal["Point"] = Field(default="Point", alias="type")
    coordinates: Position = Field(alias="coordinates")

    @classmethod
    def at(cls, longitude: float, latitude: float) -> Self:
        return cls(coordinates=(longitude, latitude))


class MultiPoint(BaseModel, frozen=True):
    type: Literal["MultiPoint"] = Field(default="MultiPoint", alias="type")
    coordinates: list[Position] = Field(alias="coordinates")


class LineString(BaseModel, frozen=True):
    type: Literal["LineString"] = Field(default="LineString", alias="type")
    coordinates: list[Position] = Field(alias="coordinates")


class MultiLineString(BaseModel, frozen=True):
    type: Literal["MultiLineString"] = Field(default="MultiLineString", alias="type")
    coordinates: list[list[Position]] = Field(alias="coordinates")


class Polygon(BaseModel, frozen=True):
    """An area: its border, and then those of its holes. Each one ends where it starts."""

    type: Literal["Polygon"] = Field(default="Polygon", alias="type")
    coordinates: list[list[Position]] = Field(alias="coordinates")


class MultiPolygon(BaseModel, frozen=True):
    type: Literal["MultiPolygon"] = Field(default="MultiPolygon", alias="type")
    coordinates: list[list[list[Position]]] = Field(alias="coordinates")


type Geometry = Point | MultiPoint | LineString | MultiLineString | Polygon | MultiPolygon
"""For fields that can have any of these shapes."""
