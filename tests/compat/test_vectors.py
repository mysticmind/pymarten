"""Vector indexes and searches are the same on both sides."""

from typing import Any

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    FullTextIndex,
    StoreOptions,
    VectorDistance,
    VectorIndex,
    fields,
    text_search,
)
from tests.compat.bridge import DotnetMarten
from tests.compat.test_migrations import Schemas
from tests.database import MartenDatabases


class Melody(BaseModel):
    id: str
    lyrics: str = ""
    main_theme: list[float] | None = None


@pytest.mark.parametrize("dotnet_first", [False, True])
async def test_vectors(dotnet_marten: DotnetMarten, vector_databases: MartenDatabases, dotnet_first: bool) -> None:
    schemas = Schemas(dotnet_marten, vector_databases.empty())
    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE)

    def dotnet(schema: str, step: str | None = None) -> Any:  # noqa: ANN401
        settings: Any = {"start": step} if step else {}
        return dotnet_marten("vectors", schemas.conninfo, options, schema=schema, **settings)

    if dotnet_first:
        dotnet(schemas.ours, "store")
    async with DocumentStore(schemas.conninfo, options) as store:
        store.documents.register(
            Melody,
            soft_deleted=True,
            indexes=[
                FullTextIndex("lyrics"),
                VectorIndex("main_theme", dimensions=3, m=8, ef_construction=32),
                VectorIndex("main_theme", dimensions=3, distance=VectorDistance.L2),
                VectorIndex("main_theme", dimensions=3, distance=VectorDistance.INNER_PRODUCT),
            ],
        )
        m = fields(Melody)
        async with store.lightweight_session() as session:
            session.store(
                Melody(id="fox", lyrics="the fox in the snow", main_theme=[1, 0, 0]),
                Melody(id="weather", lyrics="weather notes", main_theme=[0, 0.1, 1]),
                Melody(id="silence", lyrics="a silent fox"),
                Melody(id="gone", lyrics="fox", main_theme=[1, 0.5, 0]),
            )
            session.delete(Melody, "gone")
            await session.save_changes()
            theirs = dotnet(schemas.ours, "store")
            for distance, name in (
                (VectorDistance.COSINE, "Cosine"),
                (VectorDistance.L2, "L2"),
                (VectorDistance.INNER_PRODUCT, "InnerProduct"),
            ):
                found = await session.query(Melody).vector_search(m.main_theme, [1, 0.5, 0], distance=distance)
                assert len(found) == 3
                assert [match.document.id for match in found] == [match["Id"] for match in theirs[name]]
                distances = [float(match["Distance"]) for match in theirs[name]]
                assert [match.distance for match in found] == pytest.approx(distances)
            hybrid = await session.query(Melody).hybrid_search(
                text_search(m, "fox"), m.main_theme, [0, 0, 1], distance=VectorDistance.COSINE
            )
            assert [match.document.id for match in hybrid] == [match["Id"] for match in theirs["hybrid"]]
            scores = [float(match["Distance"]) for match in theirs["hybrid"]]
            assert [match.score for match in hybrid] == pytest.approx(scores)
        await store.storage.assert_database_matches_configuration()
    dotnet(schemas.theirs, "store")
    assert schemas.describe(schemas.ours) == schemas.describe(schemas.theirs)
