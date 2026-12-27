"""Parking documents of many streams, by .NET, by PyMarten, or by both in turns, with the same slice index."""

from dataclasses import replace
from itertools import cycle
from typing import Any

import psycopg
import pytest
from psycopg.rows import scalar_row
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    DocumentStore,
    MultiStreamProjection,
    ProjectionLifecycle,
    StoreOptions,
    applies,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.compat.test_inline_projections import OrderShipped
from tests.database import MartenDatabases


class Fleet(BaseModel):
    id: int
    carriers: list[str] = []


class FleetProjection(MultiStreamProjection[Fleet]):
    """The same as in Fleets.cs: only fleet 1 cannot handle the "x"."""

    name = "My Fleets"

    def __init__(self) -> None:
        super().__init__()
        self.broken = True
        self.identities(OrderShipped, lambda event: [int(each) for each in event.carrier if each.isdigit()])
        self.use_slice_index(retention=None)

    @applies
    def on_shipped(self, event: OrderShipped, fleet: Fleet) -> None:
        if self.broken and fleet.id == 1 and event.carrier.endswith("x"):
            raise ValueError("no such carrier")
        fleet.carriers.append(event.carrier)


STEPS = [
    ("run", "1a 2a 12a"),
    ("run", "12b 1x 12c"),
    ("run", "2d 12e"),
    ("replay", ""),
    ("discard", "1f"),
    ("run", "12x 1g"),
    ("rebuild one fixed", ""),
    ("run", "12h"),
    ("run", "1x 12i"),
    ("replay fixed", ""),
    ("rebuild fixed", "3a"),
    ("rebuild one fixed", "1j"),
]

STATE = {
    "documents": "select jsonb_build_array(id, data -> 'Carriers', mt_version) from mt_doc_fleet order by id",
    "index": "select to_jsonb(i) from mt_slice_index_my_fleets_v1 i order by seq_id, identity",
    "progress": "select last_seq_id from mt_event_progression where name = 'My Fleets:All'",
    "marks": "select jsonb_build_array(name, mark) from mt_event_range_marks",
    "letters": "select (data ->> 'EventSequence')::int from mt_doc_deadletterevent order by 1",
    "parked": "select to_jsonb(p) - '{parked_at,event_id,exception_type,last_attempt_at,failing_stream}'::text[]"
    " from mt_parked_identities p",
}


def state(conninfo: str) -> dict[str, list[Any]]:
    found = {}
    with psycopg.connect(conninfo, row_factory=scalar_row, autocommit=True) as connection:
        for name, query in STATE.items():
            [exists] = connection.execute("select to_regclass('mt_doc_deadletterevent') is not null").fetchall()
            found[name] = connection.execute(query.encode()).fetchall() if exists or name != "letters" else []
    return found


async def test_both_sides_do_the_same(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
) -> None:
    options = replace(options, auto_create=AutoCreate.CREATE_OR_UPDATE)
    expected: list[dict[str, list[Any]]] = []
    for turns in ("n", "p", "np", "pn"):
        conninfo = marten_databases.new(options)
        async with DocumentStore(conninfo, options) as store:
            store.projections.add(projection := FleetProjection(), ProjectionLifecycle.ASYNC)
            outcomes = []
            for number, ((action, carriers), side) in enumerate(zip(STEPS, cycle(turns), strict=False)):
                async with store.lightweight_session(tenant=tenant) as session:
                    session.events.append(stream_id, *[OrderShipped(carrier=name) for name in carriers.split()])
                    await session.save_changes()
                projection.broken = "fixed" not in action
                action = action.removesuffix(" fixed")
                if side == "n":
                    settings: dict[str, Any] = {"broken": projection.broken, "timeoutSeconds": 20, "number": 1}
                    answer = dotnet_marten("fleets", conninfo, options, tenant=tenant, start=action, **settings)
                    outcome = answer["outcome"]
                else:
                    daemon, own = store.projection_daemon(), tenant or DEFAULT_TENANT
                    await daemon.catch_up()
                    outcome = None
                    match action:
                        case "replay":
                            outcome = (await daemon.replay_parked_identity(Fleet, 1, tenant=own)).outcome.value
                        case "discard":
                            outcome = (await daemon.discard_parked_identity(Fleet, 1, tenant=own)).outcome.value
                        case "rebuild":
                            await daemon.rebuild(Fleet)
                        case "rebuild one":
                            await daemon.rebuild_identity(Fleet, 1, tenant=own)
                outcomes.append(outcome)
                found = state(conninfo)
                if turns == "n":
                    expected.append(found)
                assert found == expected[number], (turns, number)
            assert [each for each in outcomes if each] == ["FailedAgain", "Discarded", "Replayed"], turns
            dotnet_marten("fleets", conninfo, options, tenant=tenant, start="check")
    assert [len(found["parked"]) for found in expected] == [0, 1, 1, 1, 0, 1, 0, 0, 1, 0, 0, 0]


@pytest.mark.parametrize("creator", ["n", "p"])
async def test_the_table_is_the_same(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    creator: str,
) -> None:
    options = replace(options, auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(FleetProjection(), ProjectionLifecycle.ASYNC)
        if creator == "n":
            dotnet_marten("fleets", conninfo, options, tenant=tenant, start="check")
            await store.storage.assert_database_matches_configuration()
        else:
            await store.storage.apply_all_configured_changes_to_database()
            dotnet_marten("fleets", conninfo, options, tenant=tenant, start="check")
