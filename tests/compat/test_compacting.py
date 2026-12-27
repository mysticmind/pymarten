"""Streams that either side has compacted go on at the other."""

from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from pydantic import BaseModel

from pymarten import DocumentStore, StoreOptions, StreamIdentity, applies
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten


class TankFilled(BaseModel):
    litres: int


class _Tank(BaseModel):
    litres: int = 0
    fillings: int = 0

    @applies
    def on_filled(self, event: TankFilled) -> None:
        self.litres += event.litres
        self.fillings += 1


class Tank(_Tank):
    id: UUID


class KeyedTank(_Tank):
    id: str


def _model(options: StoreOptions) -> type[Tank | KeyedTank]:
    return Tank if options.stream_identity is StreamIdentity.GUID else KeyedTank


def _stored(conninfo: str, stream_id: StreamId) -> list[dict[str, Any]]:
    """The events, without what differs each time."""
    with psycopg.connect(conninfo, row_factory=dict_row) as connection:
        rows = connection.execute(
            "select * from mt_events where stream_id = %s order by version", (stream_id,)
        ).fetchall()
    ignored = ("id", "timestamp", "mt_dotnet_type", "seq_id", "stream_id", "headers")
    return [{name: value for name, value in row.items() if name not in ignored} for row in rows]


async def test_python_continues_a_stream_that_dotnet_compacted(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    dotnet_marten("compact", conninfo, options, tenant=tenant, stream=stream_id, start="fill")
    dotnet_marten("compact", conninfo, options, tenant=tenant, stream=stream_id, start="compact", number=2)
    async with DocumentStore(conninfo, options) as store, store.query_session(tenant=tenant) as session:
        tank = await session.events.aggregate_stream(_model(options), stream_id)
        assert tank == _model(options).model_validate({"id": stream_id, "litres": 60, "fillings": 3})
        state = await session.events.fetch_stream_state(stream_id)
        assert state is not None
        assert state.compacted_version == 2


async def test_dotnet_continues_a_stream_that_python_compacted(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    dotnet_marten("compact", conninfo, options, tenant=tenant, stream=stream_id, start="fill")
    async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
        assert await session.events.compact_stream(_model(options), stream_id, version=2)
        await session.save_changes()
    from_python = _stored(conninfo, stream_id)
    answer = dotnet_marten("compact", conninfo, options, tenant=tenant, stream=stream_id)
    assert answer == {
        "tank": {"Id": str(stream_id), "Litres": 60, "Fillings": 3},
        "Version": 3,
        "CompactedVersion": 2,
    }

    other: StreamId = uuid4() if isinstance(stream_id, UUID) else f"{stream_id}-2"
    dotnet_marten("compact", conninfo, options, tenant=tenant, stream=other, start="fill")
    dotnet_marten("compact", conninfo, options, tenant=tenant, stream=other, start="compact", number=2)
    from_dotnet = _stored(conninfo, other)
    # .NET does not give the snapshot its id until it is read.
    assert from_python[0]["data"]["Snapshot"].pop("Id") == str(stream_id)
    del from_dotnet[0]["data"]["Snapshot"]["Id"]
    for rows, stream in ((from_python, stream_id), (from_dotnet, other)):
        previous = {rows[0]["data"].pop(name) for name in ("PreviousStreamId", "PreviousStreamKey")}
        assert previous == {str(stream), "" if isinstance(stream_id, UUID) else str(UUID(int=0))}
    assert from_python == from_dotnet
