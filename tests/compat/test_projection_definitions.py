"""How a projection was defined, in a table that .NET and PyMarten share."""

from uuid import UUID

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DefinitionTracking,
    DocumentStore,
    ProjectionLifecycle,
    SingleStreamProjection,
    StoreOptions,
    applies,
)
from tests.compat.bridge import DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_inline_projections import OrderShipped
from tests.database import MartenDatabases


class Haul(BaseModel):
    id: UUID
    carriers: list[str] = []


class HaulProjection(SingleStreamProjection[Haul]):
    @applies
    def on_shipped(self, event: OrderShipped, haul: Haul) -> None:
        haul.carriers.append(event.carrier)


@pytest.mark.parametrize("first", ["dotnet", "python"])
async def test_both_remember_definitions(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, first: str, caplog: pytest.LogCaptureFixture
) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, track_definitions=DefinitionTracking.REFUSE)
    conninfo = marten_databases.new(StoreOptions())
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(HaulProjection(), ProjectionLifecycle.ASYNC)
        await store.storage.apply_all_configured_changes_to_database()  # .NET asserts that this is its schema.
        async with store.lightweight_session() as session:
            session.events.append(new_stream_id(options), OrderShipped(carrier="Alice"))
            await session.save_changes()
        if first == "dotnet":
            [[name, version, mixed, components, _]] = dotnet_marten("definitions", conninfo, options, start="run")[
                "states"
            ]
            assert (name, version, mixed) == ("Haul", 1, False)
            assert components["kind"] == "SingleStreamProjection"
        await store.projection_daemon().catch_up()
        [state] = await store.projection_definitions()
        assert (state.name, state.version, state.is_mixed) == ("Haul", 1, False)
        assert state.stored.current.is_from_python
        assert "changed" not in caplog.text

        [[_, _, mixed, components, _]] = dotnet_marten("definitions", conninfo, options, start="read")["states"]
        assert (mixed, components["runtime"]) == (False, "python")
        [[_, _, mixed, components, history]] = dotnet_marten("definitions", conninfo, options, start="run")["states"]
        assert mixed  # It only sees that the words are others.
        assert "runtime" not in components
        assert history == 1
        [state] = await store.projection_definitions()
        assert state.is_mixed
        [[_, _, mixed, _, _]] = dotnet_marten("definitions", conninfo, options, start="accept")["states"]
        assert not mixed

        await store.projection_daemon().rebuild("Haul")
        [state] = await store.projection_definitions()
        assert not state.is_mixed
        assert state.stored.current.is_from_python
    with psycopg.connect(conninfo) as connection:
        assert connection.execute("select count(*) from mt_projection_definitions").fetchone() == (1,)
