"""Documents that one side parks can be replayed or discarded by the other."""

from dataclasses import replace
from itertools import cycle
from typing import Any, LiteralString, NamedTuple
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import scalar_row
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    Archived,
    AutoCreate,
    DocumentStore,
    ParkedOutcome,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.compat.test_inline_projections import OrderShipped
from tests.database import MartenDatabases

_BROKEN = False


class _Route(BaseModel):
    version: int = 0
    carriers: list[str] = []

    @applies
    def on_shipped(self, event: OrderShipped) -> None:
        if _BROKEN and event.carrier == "x":
            raise ValueError("no such carrier")
        self.carriers.append(event.carrier)


class Route(_Route):
    id: UUID


class KeyedRoute(_Route):
    id: str


class Step(NamedTuple):
    action: str
    carriers: str
    """What is appended first, one letter each. The projection cannot handle "x"."""
    outcome: str | None
    parked: tuple[int, int, int] | None
    """The first event that failed, the last one before that batch, and the failed replays."""
    version: int
    stored: str
    letters: list[int]
    position: int


STEPS = [
    Step("run", "a", None, None, 1, "a", [], 1),
    Step("run", "bxc", None, (3, 1, 0), 1, "a", [], 4),
    Step("run", "d", None, (3, 1, 0), 1, "a", [], 5),
    Step("replay", "", "FailedAgain", (3, 1, 1), 1, "a", [], 5),
    Step("discard", "", "Discarded", None, 5, "abcd", [3], 5),
    Step("run", "x", None, (6, 5, 0), 5, "abcd", [3], 6),
    Step("discard", "", "Discarded", None, 5, "abcd", [3, 3, 6], 6),
    Step("run", "exf", None, (8, 6, 0), 5, "abcd", [3, 3, 6], 9),
    Step("replay fixed", "", "Replayed", None, 9, "abxcdxexf", [3, 3, 6], 9),
    Step("run", "g", None, None, 10, "abxcdxexfg", [3, 3, 6], 10),
]


@pytest.mark.parametrize("turns", ["n", "p", "np", "pn"])
async def test_both_sides_do_the_same(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
    monkeypatch: pytest.MonkeyPatch,
    turns: str,
) -> None:
    """The same steps, done by .NET, by PyMarten, or by both in turns."""
    options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
    model = Route if options.stream_identity is StreamIdentity.GUID else KeyedRoute
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
        for number, (step, side) in enumerate(zip(STEPS, cycle(turns), strict=False), start=1):
            if step.carriers:
                async with store.lightweight_session(tenant=tenant) as session:
                    session.events.append(stream_id, *[OrderShipped(carrier=name) for name in step.carriers])
                    await session.save_changes()
            action, _, fixed = step.action.partition(" ")
            if side == "n":
                settings: dict[str, Any] = {"start": action, "broken": not fixed, "timeoutSeconds": 20}
                answer = dotnet_marten("routes", conninfo, options, tenant=tenant, stream=stream_id, **settings)
                outcome = answer["outcome"]
            else:
                monkeypatch.setattr(f"{__name__}._BROKEN", not fixed)
                daemon = store.projection_daemon()
                await daemon.catch_up()
                outcome = None
                if action != "run":
                    settle = daemon.replay_parked_identity if action == "replay" else daemon.discard_parked_identity
                    outcome = (await settle(model, stream_id, tenant=tenant or DEFAULT_TENANT)).outcome.value

            assert outcome == step.outcome, number
            with psycopg.connect(conninfo, row_factory=scalar_row) as connection:

                def fetch(query: LiteralString) -> list[Any]:
                    table = sql.Identifier(f"mt_doc_{model.__name__.lower()}")
                    return connection.execute(sql.SQL(query).format(table=table)).fetchall()

                [document] = fetch("select data from {table}")
                assert document["Version"] == step.version, number
                assert document["Carriers"] == list(step.stored), number
                letters = "select (data ->> 'EventSequence')::int from mt_doc_deadletterevent order by 1"
                assert fetch(letters) == step.letters, number
                progress = "select last_seq_id || ' ' || coalesce(parked_count, 0) from mt_event_progression"
                [row] = fetch(progress + " where name like '%Route:All'")
                assert row == f"{step.position} {int(step.parked is not None)}", number
                rows = fetch("select to_jsonb(p) from mt_parked_identities p")
            assert len(rows) == int(step.parked is not None), number
            if step.parked is not None:
                [parked] = rows
                failing, resume_after, attempts = step.parked
                assert parked.pop("exception_type") in ("System.InvalidOperationException", "builtins.ValueError")
                assert parked.pop("event_id")
                assert parked.pop("parked_at")
                assert (parked.pop("last_attempt_at") is not None) == (attempts > 0)
                assert parked == {
                    "projection_name": model.__name__,
                    "projection_version": 1,
                    "shard_key": "All",
                    "tenant_id": tenant or DEFAULT_TENANT,
                    "identity": str(stream_id),
                    "identity_type": "guid" if model is Route else "string",
                    "first_failing_seq": failing,
                    "resume_after": resume_after,
                    "failure_category": "ApplyEvent",
                    "exception_message": "no such carrier",
                    "event_type": "order_shipped",
                    "failing_stream": str(stream_id),
                    "replay_attempts": attempts,
                    "last_attempt_error": "no such carrier" if attempts else None,
                    "requested_action": None,
                    "requested_at": None,
                }, number


async def test_a_daemon_of_dotnet_answers_requests(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
) -> None:
    options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
    model = Route if options.stream_identity is StreamIdentity.GUID else KeyedRoute
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream_id, OrderShipped(carrier="a"), OrderShipped(carrier="x"))
            await session.save_changes()
        settings: dict[str, Any] = {"tenant": tenant, "stream": stream_id, "timeoutSeconds": 20}
        dotnet_marten("routes", conninfo, options, broken=True, **settings)
        daemon = store.projection_daemon()
        with psycopg.connect(conninfo, autocommit=True) as other:
            other.execute("select pg_advisory_lock(%s)", (daemon._shards[0].lock_id,))
            result = await daemon.replay_parked_identity(model, stream_id, tenant=tenant or DEFAULT_TENANT)
        assert result.outcome is ParkedOutcome.REQUESTED
        dotnet_marten("routes", conninfo, options, runSeconds=2, **settings)
        assert await daemon.parked_identities() == []
        async with store.query_session(tenant=tenant) as query:
            route = await query.load(model, stream_id)
    assert route is not None
    assert route.carriers == ["a", "x"]


@pytest.mark.parametrize("side", ["n", "p"])
async def test_a_replay_archives_the_stream(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, monkeypatch: pytest.MonkeyPatch, side: str
) -> None:
    options, stream_id = StoreOptions(auto_create=AutoCreate.CREATE_ONLY), uuid4()
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(Route, SnapshotLifecycle.ASYNC)
        daemon = store.projection_daemon()

        async def is_archived() -> bool:
            async with store.query_session() as session:
                state = await session.events.fetch_stream_state(stream_id)
            assert state is not None
            return state.is_archived

        async with store.lightweight_session() as session:
            session.events.append(stream_id, OrderShipped(carrier="x"), Archived(reason="done"))
            await session.save_changes()
        settings: dict[str, Any] = {"stream": stream_id, "timeoutSeconds": 20}
        for broken in (True, False):
            if side == "n":
                start = "run" if broken else "replay"
                dotnet_marten("routes", conninfo, options, start=start, broken=broken, **settings)
            else:
                monkeypatch.setattr(f"{__name__}._BROKEN", broken)
                await daemon.catch_up()
                if not broken:
                    result = await daemon.replay_parked_identity(Route, stream_id)
                    assert result.outcome is ParkedOutcome.REPLAYED
            assert await is_archived() is not broken
