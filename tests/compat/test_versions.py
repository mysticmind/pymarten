"""New versions of projections use the same tables and names on both sides, and stay silent for the same events."""

from dataclasses import replace
from itertools import product
from typing import Any

import psycopg
import pytest

from pymarten import AutoCreate, DocumentStore, ProjectionLifecycle, StoreOptions
from tests.compat.bridge import DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_archiving import _event, _for_dotnet
from tests.compat.test_side_effects import Outbox, Tracking
from tests.database import MartenDatabases


@pytest.mark.parametrize("turns", ["".join(turns) for turns in product("np", repeat=3)])
async def test_taking_turns(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, turns: str) -> None:
    """Each side runs some of the versions, in one database."""
    outbox = Outbox()
    options = replace(StoreOptions(), auto_create=AutoCreate.CREATE_ONLY, message_outbox=outbox, event_metadata=True)
    conninfo = marten_databases.new(options, metadata=True)
    stream, other = new_stream_id(options), new_stream_id(options)
    seen: list[Any] = []
    for side, version, words in zip(turns, (1, 2, 3), ("a b", "c", "d own"), strict=True):
        if side == "n":
            messages = dotnet_marten(
                "side_effects",
                conninfo,
                options,
                stream=stream,
                taken=other,
                events=[_for_dotnet(word) for word in words.split()],
                start="append save daemon",
                setup=["Tracker"],
                number=version,
                timeoutSeconds=20,
            )["messages"]
        else:
            projection = Tracking(other)
            projection.version = version
            outbox.log.clear()
            async with DocumentStore(conninfo, options) as store:
                store.projections.add(projection, ProjectionLifecycle.ASYNC)
                async with store.lightweight_session() as session:
                    session.metadata.correlation_id = "correlation"
                    session.events.append(stream, *map(_event, words.split()))
                    await session.save_changes()
                for _ in range(2):  # because it can append events itself
                    await store.projection_daemon().catch_up()
            messages = [*outbox.log]
        seen.append([[carriers, versions] for _, _, carriers, versions, _ in messages])
    assert seen == [
        [["a,b", [1, 2]]],
        [["a,b,c", [3]]],
        [["a,b,c,d,own", [4, 5]], ["a,b,c,d,own,raised", [6]]],
    ]
    with psycopg.connect(conninfo) as connection:
        progress = connection.execute(
            "select name, last_seq_id from mt_event_progression where name like 'Tracker%' order by name"
        ).fetchall()
        assert progress == [("Tracker:All", 2), ("Tracker:V2:All", 3), ("Tracker:V3:All", 6)]
        documents = [
            connection.execute(f"select data ->> 'Carriers' from mt_doc_tracker{suffix}".encode()).fetchall()  # noqa: S608
            for suffix in ("", "_2", "_3")
        ]
    assert documents == [
        [('["a", "b"]',)],
        [('["a", "b", "c"]',)],
        [('["a", "b", "c", "d", "own", "raised"]',)],
    ]
