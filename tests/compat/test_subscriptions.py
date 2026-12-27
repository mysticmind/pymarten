"""Subscriptions of .NET and PyMarten under the same name continue each other's work."""

from datetime import timedelta
from typing import Any
from uuid import UUID

import psycopg

from pymarten import (
    DeadLetterEvent,
    DocumentStore,
    EventRange,
    StartFrom,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.compat.test_inline_projections import OrderShipped
from tests.database import MartenDatabases


class Recorder(Subscription):
    def __init__(self, version: int, start_from: StartFrom) -> None:
        self.version, self.start_from = version, start_from
        self.received: list[int] = []

    async def process_events(
        self, page: EventRange, controller: SubscriptionController, _: SubscriptionSession
    ) -> None:
        for event in page.events:
            if event.data.carrier == "bad":
                controller.record_dead_letter_event(event, ValueError("no such carrier"))
            else:
                self.received.append(event.sequence)


TIMEOUT = timedelta(seconds=20)
STARTS = {
    "beginning": StartFrom.beginning(),
    "present": StartFrom.present(),
    "first_run": StartFrom.first_run(),
    "2": StartFrom.sequence(2),
    "after_inline": StartFrom.after_inline(),
    "prior_version": StartFrom.prior_version("history"),
}


async def test_both_sides_do_the_same(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
) -> None:
    """The same work in four databases: by each side alone, and by both in turns."""

    async def run(turns: str) -> tuple[list[object], list[Any]]:
        conninfo = marten_databases.new(options)
        results: list[object] = []

        async def subscribe(side: str, version: int, start: str) -> list[int]:
            if side == "n":
                answer = dotnet_marten(
                    "subscribe", conninfo, options, tenant=tenant, number=version, start=start, timeoutSeconds=20
                )
                received: list[int] = answer["received"]
                return received
            recorder = Recorder(version, STARTS[start])
            async with DocumentStore(conninfo, options) as store:
                store.projections.subscribe(recorder)
                store.events.register(OrderShipped)
                # Not `catch_up`, where the present is something else.
                async with store.projection_daemon():
                    await store.wait_for_non_stale_projection_data(TIMEOUT)
            return recorder.received

        for turn, side in enumerate(turns):
            async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
                session.events.append(stream_id, *[OrderShipped(carrier=name) for name in ("a", "bad", "c")])
                await session.save_changes()
            for version, start in enumerate(("beginning", "present", "2"), start=1):
                results.append((turn, start, await subscribe(side, version, start)))
            if turn > 0:  # Later, the floor in the database also affects the other versions.
                results.append((turn, "first_run", await subscribe(side, 4, "first_run")))

        with psycopg.connect(conninfo) as connection:
            results += connection.execute(
                "select name, last_seq_id from mt_event_progression where name like 'Recorder%' order by name"
            ).fetchall()
            results += connection.execute("select name, tenant_id, floor from mt_event_projection_floors").fetchall()
            letters = connection.execute("select data, mt_dotnet_type from mt_doc_deadletterevent").fetchall()
        return results, letters

    (expected, dotnet_letters), *others = [await run(turns) for turns in ("nnn", "ppp", "npn")]
    assert ("Recorder", "", 6) in expected
    for results, letters in others:
        assert results == expected
        assert len(letters) == len(dotnet_letters) > 0
        for letter, dotnet_type in letters:
            assert (letter.keys(), dotnet_type) == (dotnet_letters[0][0].keys(), dotnet_letters[0][1])


async def test_starting_after_others(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
) -> None:
    """Where the version before was, or an inline projection, also if the other side has noted that."""

    async def run(turns: str) -> list[object]:
        conninfo = marten_databases.new(options)
        results: list[object] = []

        async def save() -> None:
            async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
                session.events.append(stream_id, OrderShipped(carrier="a"), OrderShipped(carrier="b"))
                await session.save_changes()

        async def subscribe(side: str, version: int, start: str) -> None:
            if side == "n":
                answer = dotnet_marten(
                    "subscribe", conninfo, options, tenant=tenant, number=version, start=start, timeoutSeconds=20
                )
                results.append((version, start, answer["received"]))
                return
            recorder = Recorder(version, STARTS[start])
            async with DocumentStore(conninfo, options) as store:
                store.projections.subscribe(recorder)
                store.events.register(OrderShipped)
                async with store.projection_daemon():
                    await store.wait_for_non_stale_projection_data(TIMEOUT)
            results.append((version, start, recorder.received))

        await save()
        await subscribe(turns[0], 1, "beginning")
        await save()
        await subscribe(turns[1], 2, "prior_version")
        await subscribe(turns[1], 3, "after_inline")
        await save()
        # The mark of version 2 also counts for this one.
        await subscribe(turns[2], 4, "prior_version")
        await subscribe(turns[2], 3, "after_inline")
        with psycopg.connect(conninfo) as connection:
            results += connection.execute(
                "select name, last_seq_id from mt_event_progression where name like 'Recorder%' order by name"
            ).fetchall()
            results += connection.execute("select name, tenant_id, mark from mt_event_range_marks").fetchall()
        return results

    expected, *others = [await run(turns) for turns in ("nnn", "ppp", "npn", "pnp")]
    assert (2, "prior_version", [3, 4]) in expected
    assert (4, "prior_version", [3, 4, 5, 6]) in expected
    assert (3, "after_inline", [5, 6]) in expected
    assert others == [expected] * 3


async def test_reading_a_dead_letter_of_dotnet(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, options: StoreOptions, tenant: str | None
) -> None:
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        async with store.lightweight_session(tenant=tenant) as session:
            stream: StreamId = "bad" if options.stream_identity.value != "uuid" else UUID(int=1)
            session.events.append(stream, OrderShipped(carrier="bad"))
            await session.save_changes()
        dotnet_marten("subscribe", conninfo, options, tenant=tenant, number=1, timeoutSeconds=20)
        async with store.query_session(tenant=tenant) as query:
            [letter] = await query.query(DeadLetterEvent).to_list()
    assert (letter.projection_name, letter.shard_name, letter.event_sequence) == ("Recorder", "All", 1)
    assert (letter.tenant_id, letter.exception_type) == (tenant or "*DEFAULT*", "InvalidOperationException")
