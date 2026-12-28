"""Neither side wants to change the hypertables that the other one made."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, ContinuousAggregate, DocumentStore, Hypertable, StoreOptions, fields
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases


class Observation(BaseModel):
    id: str
    seen_at: datetime
    amount: float


@pytest.mark.parametrize("dotnet_first", [False, True])
async def test_hypertables(dotnet_marten: DotnetMarten, time_databases: MartenDatabases, dotnet_first: bool) -> None:
    conninfo = time_databases.empty()
    options = StoreOptions(schema=f"times_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    with psycopg.connect(conninfo) as connection:
        connection.execute("create extension if not exists timescaledb")
    if dotnet_first:
        created = dotnet_marten("times", conninfo, options, schema=options.schema, start="create")
        assert created["changes"] == []
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(
            Observation,
            partition_by=Hypertable(
                "seen_at",
                chunk=timedelta(days=1),
                compress_after=timedelta(days=30),
                retain_for=timedelta(days=36500),
                aggregates=[ContinuousAggregate(name="each_day", every="1 day", select="count(*) as seen")],
            ),
        )
        assert bool(await store.storage.create_migration()) is not dotnet_first
        async with store.lightweight_session() as session:
            session.store(Observation(id="python", seen_at=datetime(2026, 3, 2, tzinfo=UTC), amount=2))
            await session.save_changes()
            theirs = dotnet_marten("times", conninfo, options, schema=options.schema)
            assert theirs == {"changes": [], "found": ["dotnet", "python"]}
            o = fields(Observation)
            found = await session.query(Observation).order_by(o.seen_at).select(o.id).to_list()
            assert found == ["dotnet", "python"]
        assert not await store.storage.create_migration()
