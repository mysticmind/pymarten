"""A failed save must not leave a gap in the event sequence, because the .NET async daemon stops at gaps."""

import asyncio
from collections.abc import Iterator
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import scalar_row
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    DocumentSession,
    DocumentStore,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases


class CargoLoaded(BaseModel):
    crates: int


LOADED = CargoLoaded(crates=1)

CONFIGURATIONS = [
    pytest.param(StoreOptions(stream_identity=identity, tenancy=tenancy), id=f"{identity.name}-{tenancy.name}".lower())
    for identity in StreamIdentity
    for tenancy in TenancyStyle
]


class Sequence:
    """What happened to the event sequence since the test began."""

    def __init__(self, connection: psycopg.Connection[Any]) -> None:
        self._connection = connection
        self._start = self._last()

    def _last(self) -> int:
        [last] = self._connection.execute(
            "select case when is_called then last_value else 0 end from mt_events_sequence"
        ).fetchall()
        return int(last)

    def drawn(self) -> list[int]:
        return list(range(self._start + 1, self._last() + 1))

    def tombstones(self) -> list[dict[str, Any]]:
        return self._connection.execute(
            "select to_jsonb(e) - 'id' from mt_events e where type = 'tombstone' and seq_id > %s order by seq_id",
            (self._start,),
        ).fetchall()


@pytest.fixture(params=CONFIGURATIONS)
def options(request: pytest.FixtureRequest) -> StoreOptions:
    options: StoreOptions = request.param
    return options


@pytest.fixture
def conninfo(marten_databases: MartenDatabases, options: StoreOptions) -> str:
    return marten_databases.for_options(options)


@pytest.fixture
def sequence(conninfo: str) -> Iterator[Sequence]:
    with psycopg.connect(conninfo, autocommit=True, row_factory=scalar_row) as connection:
        yield Sequence(connection)


@pytest.fixture
def tenant(options: StoreOptions) -> str | None:
    return "acme" if options.tenancy is TenancyStyle.CONJOINED else None


@pytest.fixture
def ids(options: StoreOptions) -> tuple[StreamId, StreamId]:
    first, second = uuid4(), uuid4()
    return (first, second) if options.stream_identity is StreamIdentity.GUID else (str(first), str(second))


async def start(session: DocumentSession, stream_id: StreamId) -> None:
    session.events.start_stream(stream_id, LOADED)
    await session.save_changes()


@pytest.mark.baseline(
    "EventSourcingTests.event_append_concurrency_regressions.a_start_stream_whose_batch_fails_afterwards_leaves_no_unfilled_sequence_number_5454"
)
@pytest.mark.baseline(
    "EventSourcingTests.event_append_concurrency_regressions.disposing_the_store_right_after_a_failed_save_keeps_the_tombstones"
)
@pytest.mark.baseline(
    "EventSourcingTests.appending_events_shared_store_regressions.subsequent_tombstone_events_increment_tombstone_stream_version"
)
async def test_a_failed_save_fills_the_numbers_it_drew(
    conninfo: str, options: StoreOptions, tenant: str | None, ids: tuple[StreamId, StreamId], sequence: Sequence
) -> None:
    taken, other = ids
    async with DocumentStore(conninfo, options) as store:
        async with store.lightweight_session(tenant=tenant) as session:
            await start(session, taken)
        for _ in range(2):  # The second time, the tombstone stream exists.
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(other, LOADED, LOADED)
                with pytest.raises(StreamAlreadyExistsError):
                    await start(session, taken)

    # Closing the store waited for the tombstones.
    _, *lost = sequence.drawn()
    tombstones = sequence.tombstones()
    assert len(lost) == 4
    assert [row["seq_id"] for row in tombstones] == lost
    # Exactly what Marten 10.7.0 writes, apart from the ids.
    stream_ids = {row.pop("stream_id") for row in tombstones}
    assert tombstones == [
        {
            "seq_id": number,
            "version": number,
            "data": {},
            "bdata": None,
            "type": "tombstone",
            "timestamp": "-infinity",
            "tenant_id": tenant or DEFAULT_TENANT,
            "mt_dotnet_type": "JasperFx.Events.Tombstone, JasperFx.Events",
            "correlation_id": None,
            "causation_id": None,
            "headers": None,
            "user_name": None,
            "is_skipped": False,
            "is_archived": False,
        }
        for number in lost
    ]
    [stream_id] = stream_ids
    assert stream_id == "mt_tombstone" if options.stream_identity is StreamIdentity.STRING else UUID(stream_id)


@pytest.mark.baseline(
    "EventSourcingTests.event_append_concurrency_regressions.a_start_stream_on_an_id_already_in_use_still_collides_and_draws_no_sequence"
)
@pytest.mark.baseline(
    "EventSourcingTests.event_append_concurrency_regressions.a_failed_save_with_no_sequenced_events_writes_no_tombstone_stream"
)
async def test_a_save_refused_before_drawing_numbers_writes_nothing(
    conninfo: str, options: StoreOptions, tenant: str | None, ids: tuple[StreamId, StreamId], sequence: Sequence
) -> None:
    async with DocumentStore(conninfo, options) as store:
        for expected in (None, StreamAlreadyExistsError):
            async with store.lightweight_session(tenant=tenant) as session:
                if expected is None:
                    await start(session, ids[0])
                else:
                    with pytest.raises(expected):
                        await start(session, ids[0])

    assert len(sequence.drawn()) == 1
    assert sequence.tombstones() == []


async def test_a_cancelled_save_fills_the_numbers_it_drew(
    conninfo: str, options: StoreOptions, tenant: str | None, ids: tuple[StreamId, StreamId], sequence: Sequence
) -> None:
    held, other = ids
    # Another transaction starts the same stream and stays open, so the save has to wait for it.
    async with (
        DocumentStore(conninfo, options) as store,
        asyncio.timeout(10),
        store.lightweight_session(tenant=tenant) as session,
        await psycopg.AsyncConnection.connect(conninfo) as blocker,
    ):
        await blocker.execute(
            "insert into mt_streams (id, tenant_id, version) values (%s, %s, 1)",
            (held, tenant or DEFAULT_TENANT),
        )
        session.events.append(other, LOADED, LOADED)
        session.events.start_stream(held, LOADED)
        save = asyncio.create_task(session.save_changes())
        while len(sequence.drawn()) < 2:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.1)
        save.cancel()
        with pytest.raises(asyncio.CancelledError):
            await save
        await blocker.rollback()

    assert [row["seq_id"] for row in sequence.tombstones()] == sequence.drawn()
    assert len(sequence.drawn()) == 2
