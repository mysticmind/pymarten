"""Archiving, un-archiving and deleting streams has the same effect on both sides."""

from dataclasses import replace
from itertools import cycle
from typing import Any, LiteralString
from uuid import UUID

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    Archived,
    ArchivedStreamError,
    AutoCreate,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_inline_projections import OrderShipped
from tests.compat.test_views import OrderCancelled
from tests.database import MartenDatabases

type Step = tuple[str, str]
"""What to do, and the events for "append": A is `Archived`, X cancels the order, and other letters are carriers."""

SCENARIOS: dict[str, list[Step]] = {
    "archive before append": [("append save", "a"), ("archive append save", "b"), ("daemon", "")],
    "append before archive": [("append save", "a"), ("append archive save", "b"), ("daemon", "")],
    "new stream": [("append archive save", "a"), ("daemon", "")],
    "unarchive and append": [
        ("append save", "a"),
        ("archive save", ""),
        ("unarchive append save", "b"),
        ("daemon", ""),
    ],
    "tombstone and append": [
        ("append save", "a"),
        ("daemon", ""),
        ("tombstone append save", "b"),
    ],
    "tombstone archived": [("append save", "a"), ("daemon", ""), ("archive save", ""), ("tombstone save", "")],
    "marker": [("append save", "a"), ("append save", "bA"), ("daemon", ""), ("append save", "c"), ("daemon", "")],
    "marker alone": [("append save", "a"), ("daemon", ""), ("append save", "A"), ("daemon", "")],
    "marker in the middle": [("append save", "aAb"), ("daemon", "")],
    "marker without a document": [("append save", "A"), ("append save", "a"), ("daemon", "")],
    "marker after deletion": [("append save", "aXA"), ("daemon", "")],
    "marker and deletion": [("append save", "a"), ("daemon", ""), ("append save", "XA"), ("daemon", "")],
    "marker long after deletion": [
        ("append save", "a"),
        ("daemon", ""),
        ("append save", "X"),
        ("daemon", ""),
        ("append save", "A"),
        ("daemon", ""),
    ],
    "rebuild with marker": [
        ("append save", "aA"),
        ("daemon", ""),
        ("unarchive save", ""),
        ("append save", "b"),
        ("daemon", ""),
        ("rebuild", ""),
    ],
    "rebuild without archived": [("append save", "a"), ("daemon", ""), ("archive save", ""), ("rebuild", "")],
    "unarchive what the daemon passed": [
        ("append save", "a"),
        ("daemon", ""),
        ("append save", "b"),
        ("archive save", ""),
        ("daemon", ""),
        ("unarchive save", ""),
        ("append save", "c"),
        ("daemon", ""),
    ],
}


class _Route(BaseModel):
    version: int = 0
    carriers: list[str] = []

    @applies
    def on_shipped(self, event: OrderShipped) -> None:
        self.carriers.append(event.carrier)

    def should_delete(self, _: OrderCancelled) -> bool:
        return True


class Route(_Route):
    id: UUID


class KeyedRoute(_Route):
    id: str


def _event(letter: str) -> BaseModel:
    match letter:
        case "A":
            return Archived(reason="done")
        case "X":
            return OrderCancelled()
        case _:
            return OrderShipped(carrier=letter)


class Replay:
    """Does a scenario in a database of its own, and notes what is stored after each step."""

    def __init__(
        self,
        dotnet: DotnetMarten,
        databases: MartenDatabases,
        options: StoreOptions,
        lifecycle: SnapshotLifecycle,
        tenant: str | None = None,
    ) -> None:
        self._dotnet = dotnet
        self._databases = databases
        self._options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
        self._lifecycle = lifecycle
        self._tenant = tenant
        self._model = Route if options.stream_identity is StreamIdentity.GUID else KeyedRoute

    async def run(self, steps: list[Step], turns: str) -> list[Any]:
        """The turns say who does each step: "n" for .NET, "p" for PyMarten."""
        conninfo, stream_id = self._databases.new(self._options), new_stream_id(self._options)
        trace: list[Any] = []
        async with DocumentStore(conninfo, self._options) as store:
            store.projections.snapshot(self._model, self._lifecycle)
            async with store.query_session(tenant=self._tenant) as session:
                assert await session.query(self._model).count() == 0  # which creates the table
            for (actions, letters), side in zip(steps, cycle(turns), strict=False):
                refused = False
                try:
                    if side == "n":
                        self._ask_dotnet(conninfo, stream_id, actions, letters)
                    else:
                        await self._act(store, stream_id, actions, letters)
                except ArchivedStreamError:
                    refused = True
                except DotnetError as error:
                    if error.name != "ArchivedStreamException":
                        raise
                    refused = True
                trace.append((actions, letters, refused, *self._stored(conninfo, stream_id)))
        return trace

    def _ask_dotnet(self, conninfo: str, stream_id: StreamId, actions: str, letters: str) -> None:
        self._dotnet(
            "archive",
            conninfo,
            self._options,
            tenant=self._tenant,
            stream=stream_id,
            events=[_for_dotnet(letter) for letter in letters],
            start=actions,
            inline=self._lifecycle is SnapshotLifecycle.INLINE,
            timeoutSeconds=20,
        )

    async def _act(self, store: DocumentStore, stream_id: StreamId, actions: str, letters: str) -> None:
        async with store.lightweight_session(tenant=self._tenant) as session:
            for action in actions.split():
                match action:
                    case "append":
                        session.events.append(stream_id, *map(_event, letters))
                    case "archive":
                        session.events.archive_stream(stream_id)
                    case "unarchive":
                        session.events.unarchive_stream(stream_id)
                    case "tombstone":
                        session.events.tombstone_stream(stream_id)
                    case "save":
                        await session.save_changes()
                    case "daemon":
                        await store.projection_daemon().catch_up()
                    case "rebuild":
                        await store.projection_daemon().rebuild(self._model)
                    case _:
                        raise ValueError(action)

    def _stored(self, conninfo: str, stream_id: StreamId) -> tuple[Any, ...]:
        with psycopg.connect(conninfo) as connection:

            def fetch(query: LiteralString) -> list[Any]:
                table = sql.Identifier(f"mt_doc_{self._model.__name__.lower()}")
                return connection.execute(sql.SQL(query).format(table=table), {"id": stream_id}).fetchall()

            return (
                fetch("select version, is_archived from mt_streams where id = %(id)s"),
                fetch("select version, type, is_archived from mt_events where stream_id = %(id)s order by version"),
                fetch("select data ->> 'Carriers', mt_version from {table} where id = %(id)s"),
            )


def _for_dotnet(letter: str) -> tuple[str, dict[str, Any]]:
    match letter:
        case "A":
            return "archived", {"Reason": "done"}
        case "X":
            return "order_cancelled", {"Reason": "none"}
        case _:
            return "order_shipped", {"Carrier": letter}


@pytest.mark.parametrize("lifecycle", SnapshotLifecycle, ids=lambda each: each.name.lower())
@pytest.mark.parametrize("scenario", SCENARIOS)
async def test_both_sides_do_the_same(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, lifecycle: SnapshotLifecycle, scenario: str
) -> None:
    replay = Replay(dotnet_marten, marten_databases, StoreOptions(), lifecycle)
    steps = SCENARIOS[scenario]
    assert await replay.run(steps, "p") == await replay.run(steps, "n")


@pytest.mark.parametrize("lifecycle", SnapshotLifecycle, ids=lambda each: each.name.lower())
async def test_both_sides_share_a_stream(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    lifecycle: SnapshotLifecycle,
) -> None:
    replay = Replay(dotnet_marten, marten_databases, options, lifecycle, tenant)
    steps = [
        ("append save", "a"),
        ("daemon", ""),
        ("archive save", ""),
        ("append save", "b"),
        ("unarchive save", ""),
        ("append save", "bA"),
        ("daemon", ""),
        ("append save", "c"),
        ("tombstone save", ""),
    ]
    expected = await replay.run(steps, "n")
    assert [refused for _, _, refused, *_ in expected].count(True) == 2
    for turns in ("p", "np", "pn"):
        assert await replay.run(steps, turns) == expected, turns
