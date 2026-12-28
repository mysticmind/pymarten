"""Shapes are stored and found in the same way on both sides."""

from uuid import uuid4

import psycopg
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, SpatialIndex, StoreOptions, spatial
from pymarten.geometry import Geometry, LineString, MultiPoint, MultiPolygon, Point, Polygon
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases
from tests.loose import fields


class Landmark(BaseModel):
    id: str
    shape: Geometry | None = None


THEIRS = {
    "area": Polygon(coordinates=[[(-122.5, 47.5), (-122.1, 47.5), (-122.1, 47.9), (-122.5, 47.5)]]),
    "line": LineString(coordinates=[(-123, 47.6), (-122, 47.6)]),
    "point": Point.at(-122.33, 47.61),
    "points": MultiPoint(coordinates=[(1, 2), (3, 4)]),
}


async def test_shapes(dotnet_marten: DotnetMarten, spatial_databases: MartenDatabases) -> None:
    conninfo = spatial_databases.empty()
    options = StoreOptions(schema=f"maps_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    with psycopg.connect(conninfo) as connection:
        connection.execute("create extension if not exists postgis")
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Landmark, indexes=[SpatialIndex("shape")])
        async with store.lightweight_session() as session:
            session.store(
                Landmark(id="python-point", shape=Point.at(-122.31, 47.6)),
                Landmark(id="python-areas", shape=MultiPolygon(coordinates=[[[(8, 0), (9, 0), (9, 1), (8, 0)]]])),
            )
            await session.save_changes()
            # Not with documents that have no shape: the searches of .NET fail at those.
            theirs = dotnet_marten("maps", conninfo, options, schema=options.schema)
            assert theirs["shapes"] == {
                "python-point": "POINT (-122.31 47.6)",
                "python-areas": "MULTIPOLYGON (((8 0, 9 0, 9 1, 8 0)))",
            }
            m, here = fields(Landmark), Point.at(-122.3, 47.6)
            query = session.query(Landmark)
            found = await query.where(m.id.not_in(["python-point", "python-areas"])).order_by(m.id).to_list()
            assert {each.id: each.shape for each in found} == THEIRS
            place = spatial(m.shape)
            near = await query.where(place.is_within(5000, of=here)).select(m.id).to_list()
            assert sorted(near) == sorted(theirs["near"])
            nearest = await query.order_by(place.distance_to(here)).limit(3).select(m.id).to_list()
            assert {*nearest} == {*theirs["nearest"]}
