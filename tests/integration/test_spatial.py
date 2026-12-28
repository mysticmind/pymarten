"""Places and areas, with PostGIS."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Casing,
    DocumentStore,
    JsonOptions,
    SpatialIndex,
    SpatialType,
    StoreOptions,
    TenancyStyle,
    fields,
    spatial,
)
from pymarten.geometry import Geometry, LineString, MultiPolygon, Point, Polygon
from tests.database import MartenDatabases

TESTS = "Marten.PostGIS.Tests.spatial_query_tests"


class Shop(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    location: Point | None = None


class Area(BaseModel):
    id: str
    boundary: Geometry


SEATTLE = Shop(name="Seattle", location=Point.at(-122.33, 47.61))
BELLEVUE = Shop(name="Bellevue", location=Point.at(-122.20, 47.61))
PORTLAND = Shop(name="Portland", location=Point.at(-122.68, 45.52))
NOWHERE = Shop(name="Nowhere")

s, a = fields(Shop), fields(Area)


def square(west: float, south: float, size: float) -> Polygon:
    east, north = west + size, south + size
    return Polygon(coordinates=[[(west, south), (east, south), (east, north), (west, north), (west, south)]])


@pytest.fixture(params=Casing)
async def store(spatial_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"spatial_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(casing=request.param),
        extensions=frozenset({"postgis"}),
        tenancy=TenancyStyle.CONJOINED,
    )
    async with DocumentStore(spatial_databases.empty(), options) as store:
        store.documents.register(Shop, indexes=[SpatialIndex("location")], soft_deleted=True)
        async with store.lightweight_session(tenant="here") as session:
            session.store(SEATTLE, BELLEVUE, PORTLAND, NOWHERE)
            await session.save_changes()
        yield store


@pytest.mark.baseline(f"{TESTS}.can_store_and_load_document_with_point")
async def test_points_are_geojson(store: DocumentStore) -> None:
    async with store.query_session(tenant="here") as session:
        assert await session.load(Shop, SEATTLE.id) == SEATTLE
        assert await session.query(Shop).where(s.location == None).to_list() == [NOWHERE]  # noqa: E711
        text = await session.load_json(Shop, SEATTLE.id)
        assert text is not None
        assert '{"type": "Point", "coordinates": [-122.33, 47.61]}' in text


@pytest.mark.baseline(
    f"{TESTS}.postgis_extension_is_created",
    f"{TESTS}.nearest_to_returns_ordered_by_distance",
    f"{TESTS}.within_distance_filters_correctly",
)
async def test_distances(store: DocumentStore) -> None:
    assert SEATTLE.location is not None
    place = spatial(s.location)
    async with store.query_session(tenant="here") as session:
        query = session.query(Shop).where(place.is_within(300_000, of=SEATTLE.location))
        nearest = query.order_by(place.distance_to(SEATTLE.location))
        assert await nearest.to_list() == [SEATTLE, BELLEVUE, PORTLAND]
        assert await nearest.limit(2).to_list() == [SEATTLE, BELLEVUE]
        assert await query.where(place.is_within(20_000, of=SEATTLE.location)).count() == 2
        metres = await nearest.select(place.distance_to(SEATTLE.location)).to_list()
        assert metres == pytest.approx([0, 9_778, 233_700], rel=0.01)
        flat = spatial(s.location, SpatialType.GEOMETRY)
        assert await session.query(Shop).where(flat.is_within(0.2, of=SEATTLE.location)).count() == 2
        assert await session.query(Shop).order_by(place.distance_to(SEATTLE.location)).to_list() == [
            SEATTLE,
            BELLEVUE,
            PORTLAND,
            NOWHERE,
        ]
    async with store.query_session(tenant="elsewhere") as session:
        assert await session.query(Shop).where(place.is_within(300_000, of=SEATTLE.location)).to_list() == []


async def test_the_index_is_used(store: DocumentStore) -> None:
    assert SEATTLE.location is not None
    async with store.lightweight_session(tenant="here") as session, session.query(Shop)._reader.connection() as raw:
        await raw.execute("set enable_seqscan = off")
        await raw.execute("set enable_bitmapscan = off")
        await raw.execute("set enable_sort = off")
        place = spatial(s.location)
        for query in (
            session.query(Shop).where(place.is_within(5_000, of=SEATTLE.location)),
            session.query(Shop).order_by(place.distance_to(SEATTLE.location)).limit(1),
        ):
            source = await query._open()
            statement, values = query._reader.compile(query._statement(source, source.columns), source.contents)
            plan = await (await raw.execute(b"explain " + statement.as_bytes(raw), values)).fetchall()
            assert any("mt_doc_shop_idx_location_geography" in line for (line,) in plan)
    # The index is not made again each time.
    assert not await store.storage.create_migration()


@pytest.mark.baseline(
    f"{TESTS}.can_store_and_load_document_with_polygon", f"{TESTS}.containing_finds_polygons_that_contain_a_point"
)
async def test_areas(store: DocumentStore) -> None:
    areas = [
        Area(id="city", boundary=square(-122.5, 47.5, 0.4)),
        Area(id="ocean", boundary=MultiPolygon(coordinates=[square(-130, 40, 1).coordinates])),
        Area(id="road", boundary=LineString(coordinates=[(-123, 47.6), (-122, 47.6)])),
    ]
    async with store.lightweight_session(tenant="here") as session:
        session.store(*areas)
        await session.save_changes()

    def found(condition: Any) -> Any:  # noqa: ANN401
        return session.query(Area).where(condition).order_by(a.id).select(a.id).to_list()

    async with store.lightweight_session(tenant="here") as session:
        assert await session.query(Area).order_by(a.id).to_list() == areas
        boundary = spatial(a.boundary)
        assert await found(boundary.contains(Point.at(-122.33, 47.61))) == ["city"]
        assert await found(boundary.contains(Point.at(-129.5, 40.5))) == ["ocean"]
        assert await found(boundary.contains(Point.at(0, 0))) == []
        assert await found(boundary.intersects(square(-122.6, 47.55, 0.2))) == ["city", "road"]
        assert await found(~boundary.intersects(square(-122.6, 47.55, 0.2))) == ["ocean"]
