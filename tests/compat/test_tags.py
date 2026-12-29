"""Both sides find each other's events by tags, and notice each other's changes."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import date
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    Int64,
    NewEvent,
    StoreOptions,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    applies,
    fields,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_migrations import Schemas
from tests.database import MartenDatabases

e = fields(Event)


class GuestId(RootModel[UUID]):
    pass


class RoomCode(RootModel[str]):
    pass


class SeatNumber(RootModel[int]):
    pass


class TicketNumber(RootModel[Int64]):
    pass


class NightOf(RootModel[date]):
    pass


class RoomBooked(BaseModel):
    name: str


class RoomLeft(BaseModel):
    name: str


class Stay(BaseModel):
    count: int = 0

    @applies
    def on_booked(self, _: RoomBooked) -> None:
        self.count += 1

    @applies
    def on_left(self, _: RoomLeft) -> None:
        self.count += 1


@pytest.fixture(params=list(TagStorage), ids=lambda storage: storage.name.lower())
def tag_storage(request: pytest.FixtureRequest) -> TagStorage:
    storage: TagStorage = request.param
    return storage


def open_store(conninfo: str, options: StoreOptions) -> DocumentStore:
    store = DocumentStore(conninfo, options)
    store.events.register(RoomBooked)
    store.events.register(RoomLeft)
    store.events.register_tag(GuestId, "guest")
    for tag_type in (RoomCode, SeatNumber, TicketNumber, NightOf):
        store.events.register_tag(tag_type)
    return store


class Dotnet:
    """The same store in .NET."""

    def __init__(self, bridge: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None) -> None:
        self._bridge = bridge
        self._conninfo = conninfo
        self._options = options
        self._tenant = tenant
        self._setup = ["hstore"] if options.tag_storage is TagStorage.HSTORE else []
        self._setup += ["metadata"] if options.event_metadata else []
        self._setup += ["partitions"] if options.partition_archived_streams else []

    def __call__(
        self,
        start: str,
        guest: GuestId | None = None,
        *,
        schema: str | None = None,
        stream: StreamId | None = None,
        tags: dict[str, Any] | None = None,
        event_type: str = "room_booked",
        number: int = 0,
        **settings: int,
    ) -> dict[str, Any]:
        data = {"name": "Ann", **(tags or {})} | ({"guest": str(guest.root)} if guest else {})
        return self._bridge(
            "tags",
            self._conninfo,
            self._options,
            tenant=self._tenant,
            schema=schema or self._options.schema,
            setup=self._setup,
            start=start,
            stream=stream,
            taken=str(guest.root) if guest else None,
            events=[(event_type, data)],
            number=number,
            **settings,
        )


@pytest.fixture
def schemas(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> Schemas:
    return Schemas(dotnet_marten, marten_databases.empty())


@pytest.mark.parametrize("partitioned", [True, False])
@pytest.mark.parametrize("metadata", [True, False])
async def test_the_schema_is_the_same(
    dotnet_marten: DotnetMarten,
    schemas: Schemas,
    options: StoreOptions,
    tenant: str | None,
    tag_storage: TagStorage,
    metadata: bool,
    partitioned: bool,
) -> None:
    options = replace(
        options,
        schema=schemas.ours,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tag_storage=tag_storage,
        event_metadata=metadata,
        partition_archived_streams=partitioned,
    )
    dotnet = Dotnet(dotnet_marten, schemas.conninfo, options, tenant)
    dotnet("setup", schema=schemas.theirs)
    async with open_store(schemas.conninfo, options) as store:
        await store.storage.apply_all_configured_changes_to_database()
        ours, theirs = schemas.describe(schemas.ours), schemas.describe(schemas.theirs)
        for kind in ("columns", "constraints", "functions", "sequences", "indexes"):
            assert only_tags(ours[kind]) == only_tags(theirs[kind])
            assert only_tags(ours[kind])
        dotnet("check")
        await store.storage.assert_database_matches_configuration()
    async with open_store(schemas.conninfo, replace(options, schema=schemas.theirs)) as store:
        await store.storage.assert_database_matches_configuration()


def only_tags(rows: list[Any]) -> list[Any]:
    """.NET may have created other things already, such as tables for documents."""
    return [
        row
        for row in rows
        if any(name in str(row) for name in ("tag", "mt_quick_append_events", "mt_events", "mt_streams"))
    ]


@pytest.fixture(params=[False, True], ids=["whole", "partitions"])
async def store(
    schemas: Schemas, options: StoreOptions, tag_storage: TagStorage, request: pytest.FixtureRequest
) -> AsyncIterator[DocumentStore]:
    options = replace(
        options,
        schema=schemas.ours,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tag_storage=tag_storage,
        partition_archived_streams=request.param,
    )
    async with open_store(schemas.conninfo, options) as store:
        await store.storage.apply_all_configured_changes_to_database()
        yield store


@pytest.fixture
def dotnet(dotnet_marten: DotnetMarten, schemas: Schemas, store: DocumentStore, tenant: str | None) -> Dotnet:
    return Dotnet(dotnet_marten, schemas.conninfo, store.options, tenant)


async def test_events_are_found_by_tags_of_the_other_side(
    store: DocumentStore, dotnet: Dotnet, tenant: str | None, options: StoreOptions
) -> None:
    guest, room = GuestId(uuid4()), RoomCode('7 "suite" \\ é')
    seat, ticket, night = SeatNumber(12), TicketNumber(2**40), NightOf(date(2031, 2, 3))
    values = {"room": room.root, "seat": 12, "ticket": 2**40, "night": "2031-02-03"}
    dotnet("append", guest, stream=new_stream_id(options), tags=values)
    async with store.lightweight_session(tenant=tenant) as session:
        tags: list[RootModel[Any]] = [guest, room, seat, ticket, night]
        session.events.append(new_stream_id(options), NewEvent(RoomBooked(name="Ann"), tags=tags))
        await session.save_changes()
        for tag in tags:
            found = await session.events.query_by_tags(TagQuery(tag), include_tags=True)
            assert [set(map(repr, event.tags or ())) for event in found] == [set(map(repr, tags))] * 2
    first, second = dotnet("read", guest)["events"]
    assert first == second
    assert len(first["tags"]) == 5


@pytest.mark.parametrize("by_type", [True, False])
@pytest.mark.parametrize("action", ["append", "tombstone", "archive", "assign"])
async def test_each_side_notices_changes_of_the_other(
    store: DocumentStore, dotnet: Dotnet, tenant: str | None, options: StoreOptions, action: str, by_type: bool
) -> None:
    async def change(guest: GuestId, stream: StreamId, other: StreamId) -> None:
        async with store.lightweight_session(tenant=tenant) as session:
            match action:
                case "append":
                    session.events.append(stream, NewEvent(RoomBooked(name="Bob"), tags=[guest]))
                case "tombstone":
                    session.events.tombstone_stream(stream)
                case "archive":
                    session.events.archive_stream(stream)
                case _:
                    session.events.assign_tag_where(guest, e.stream_id == other)
            await session.save_changes()

    for ours in (True, False):
        guest, stream, other = GuestId(uuid4()), new_stream_id(options), new_stream_id(options)
        dotnet("append", guest, stream=stream)
        dotnet("append", stream=other)
        if ours:
            async with store.lightweight_session(tenant=tenant) as session:
                query = TagQuery(guest, types=[RoomBooked] if by_type else [])
                boundary = await session.events.fetch_for_writing_by_tags(Stay, query)
                assert boundary.aggregate == Stay(count=1)
                dotnet(action, guest, stream=other if action == "assign" else stream)
                boundary.append(NewEvent(RoomLeft(name="Ann"), tags=[guest]))
                with pytest.raises(TagConcurrencyError):
                    await session.save_changes()
        else:
            assert dotnet("fetch", guest, number=int(by_type)) == {"count": 1}
            await change(guest, stream, other)
            with pytest.raises(DotnetError, match="DcbConcurrencyException"):
                dotnet("save", guest, event_type="room_left")


async def test_each_side_can_go_on_after_the_other(store: DocumentStore, dotnet: Dotnet, tenant: str | None) -> None:
    guest = GuestId(uuid4())
    for expected in (0, 2):
        assert dotnet("fetch", guest) == {"count": expected}
        dotnet("save", guest)
        async with store.lightweight_session(tenant=tenant) as session:
            boundary = await session.events.fetch_for_writing_by_tags(Stay, TagQuery(guest))
            assert boundary.aggregate == Stay(count=expected + 1)
            boundary.append(NewEvent(RoomBooked(name="Ann"), tags=[guest]))
            await session.save_changes()


async def test_archived_streams_move_with_their_tags(
    store: DocumentStore, dotnet: Dotnet, tenant: str | None, options: StoreOptions
) -> None:
    guest, stream = GuestId(uuid4()), new_stream_id(options)
    dotnet("append", guest, stream=stream)
    for ours in (True, False):
        for start in ("archive", "unarchive"):
            if ours:
                async with store.lightweight_session(tenant=tenant) as session:
                    change = session.events.archive_stream if start == "archive" else session.events.unarchive_stream
                    change(stream)
                    await session.save_changes()
            else:
                dotnet(start, guest, stream=stream)
            async with store.query_session(tenant=tenant) as session:
                events = await session.events.query_by_tags(TagQuery(guest), include_tags=True)
                assert [event.tags for event in events] == ([] if start == "archive" else [(guest,)])
            assert len(dotnet("read", guest)["events"]) == (start == "unarchive")


async def test_each_side_adds_partitions_to_what_the_other_has_made(
    dotnet_marten: DotnetMarten, schemas: Schemas, options: StoreOptions, tenant: str | None, tag_storage: TagStorage
) -> None:
    whole = replace(options, auto_create=AutoCreate.CREATE_OR_UPDATE, tag_storage=tag_storage)
    split = replace(whole, partition_archived_streams=True)
    guest, stream = GuestId(uuid4()), new_stream_id(options)

    ours = replace(split, schema=schemas.ours)
    Dotnet(dotnet_marten, schemas.conninfo, replace(whole, schema=schemas.ours), tenant)("append", guest, stream=stream)
    async with open_store(schemas.conninfo, ours) as store:
        await store.storage.apply_all_configured_changes_to_database()
        dotnet = Dotnet(dotnet_marten, schemas.conninfo, ours, tenant)
        dotnet("check")
        dotnet("append", guest, stream=stream)
        assert len(dotnet("read", guest)["events"]) == 2

    theirs = replace(split, schema=schemas.theirs)
    async with (
        open_store(schemas.conninfo, replace(whole, schema=schemas.theirs)) as store,
        store.lightweight_session(tenant=tenant) as session,
    ):
        session.events.append(stream, NewEvent(RoomBooked(name="Ann"), tags=[guest]))
        await session.save_changes()
    Dotnet(dotnet_marten, schemas.conninfo, theirs, tenant)("setup")
    async with open_store(schemas.conninfo, theirs) as store, store.query_session(tenant=tenant) as session:
        await store.storage.assert_database_matches_configuration()
        assert len(await session.events.query_by_tags(TagQuery(guest))) == 1


async def test_decisions_at_the_same_moment(
    schemas: Schemas, store: DocumentStore, dotnet: Dotnet, tenant: str | None
) -> None:
    """Workers on both sides book as long as there is room. If one missed what another does, there would be too many."""
    guest, room, workers, start_lock = GuestId(uuid4()), 60, 5, 42

    async def work() -> tuple[int, int]:
        saved = refused = 0
        while True:
            async with store.lightweight_session(tenant=tenant) as session:
                boundary = await session.events.fetch_for_writing_by_tags(Stay, TagQuery(guest))
                if boundary.aggregate and boundary.aggregate.count >= room:
                    return saved, refused
                boundary.append(NewEvent(RoomBooked(name="Bob"), tags=[guest]))
                try:
                    await session.save_changes()
                    saved += 1
                except TagConcurrencyError:
                    refused += 1

    async with (
        await psycopg.AsyncConnection.connect(schemas.conninfo, autocommit=True) as control,
        asyncio.timeout(60),
    ):
        await control.execute("select pg_advisory_lock(%s)", (start_lock,))
        theirs = asyncio.create_task(
            asyncio.to_thread(dotnet, "race", guest, number=room, workers=workers, startLock=start_lock)
        )
        waiting = "select count(*) from pg_locks where locktype = 'advisory' and not granted and objid = %s"
        while (await (await control.execute(waiting, (start_lock,))).fetchone()) == (0,):
            assert not theirs.done(), theirs.exception()
            await asyncio.sleep(0.01)
        await control.execute("select pg_advisory_unlock(%s)", (start_lock,))
        ours = await asyncio.gather(*(work() for _ in range(workers)))
        result = await theirs

    async with store.query_session(tenant=tenant) as session:
        events = await session.events.query_by_tags(TagQuery(guest))
    saved, refused = (sum(numbers) for numbers in zip(*ours, strict=True))
    assert len(events) == saved + result["saved"] == room
    # They really did get in each other's way.
    assert min(refused, result["refused"]) > 0
