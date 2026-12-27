"""Binary events that both sides write and read, with the same format."""

import gzip
import json
from typing import Any

import psycopg
from pydantic import BaseModel, ConfigDict
from pydantic.alias_generators import to_pascal

from pymarten import DocumentStore, StoreOptions
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten


class EngineSampled(BaseModel):
    model_config = ConfigDict(alias_generator=to_pascal, validate_by_name=True)

    sensor: str
    samples: list[int]


class GzipEvents:
    def serialize(self, data: BaseModel) -> bytes:
        return gzip.compress(json.dumps(data.model_dump(by_alias=True)).encode())

    def deserialize(self, event_type: type[Any], data: bytes) -> BaseModel:
        event: BaseModel = event_type.model_validate_json(gzip.decompress(data))
        return event


async def test_both_sides_read_binary_events(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
        store.events.use_binary_serializer(EngineSampled, GzipEvents())
        session.events.append(stream_id, EngineSampled(sensor="python", samples=[4, 5]))
        await session.save_changes()
        answer: object = dotnet_marten("binary", conninfo, options, tenant=tenant, stream=stream_id)
        assert answer == [{"Sensor": "python", "Samples": [4, 5]}, {"Sensor": "dotnet", "Samples": [1, 2, 3]}]
        assert [event.data for event in await session.events.fetch_stream(stream_id)] == [
            EngineSampled(sensor="python", samples=[4, 5]),
            EngineSampled(sensor="dotnet", samples=[1, 2, 3]),
        ]
    with psycopg.connect(conninfo) as connection:
        rows = connection.execute(
            "select type, data::text, bdata is null from mt_events where stream_id = %s", (stream_id,)
        ).fetchall()
    assert rows == [("engine_sampled", "{}", False)] * 2
