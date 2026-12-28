"""Projections that note something about every event. From ``EventSourcingTests``."""

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    ActionType,
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    StoreOptions,
    applies,
)
from tests.database import MartenDatabases

SUITE = "EventSourcingTests.using_apply_metadata"


class Started(BaseModel):
    pass


class Worked(BaseModel):
    pass


class Finished(BaseModel):
    pass


class Unrelated(BaseModel):
    """Not among the events of the projections."""


type ItemEvent = Started | Worked | Finished


class Item(BaseModel):
    id: UUID
    version: int = 0
    work: int = 0
    noted: int = 0
    last_user: str | None = None
    last_source: object = None
    changed_at: datetime | None = None


class _Notes:
    def apply_metadata(self, item: Item, event: Event[Any], /) -> Item:
        return item.model_copy(
            update={
                "noted": item.noted + 1,
                "last_user": event.user_name,
                "last_source": (event.headers or {}).get("source"),
                "changed_at": event.timestamp,
            }
        )


class ByMethods(_Notes, SingleStreamProjection[Item]):
    def create(self, event: Event[Started]) -> Item:
        return Item(id=event.stream_id)  # type: ignore[arg-type]

    @applies
    def on_worked(self, _: Worked, item: Item) -> None:
        item.work += 1

    def should_delete(self, _: Finished) -> bool:
        return True


class ByStream(_Notes, MultiStreamProjection[Item]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_stream(BaseModel)

    def create(self, event: Event[Started]) -> Item:
        return Item(id=event.stream_id)  # type: ignore[arg-type]

    @applies
    def on_worked(self, _: Worked, item: Item) -> None:
        item.work += 1

    def should_delete(self, _: Finished) -> bool:
        return True


def evolved(item: Item | None, item_id: UUID, data: ItemEvent) -> Item | None:
    match data:
        case Started():
            return Item(id=item_id)
        case Worked() if item:
            item.work += 1
        case Finished():
            return None
    return item


class ByEvolve(_Notes, SingleStreamProjection[Item]):
    def evolve(self, item: Item | None, item_id: UUID, event: Event[ItemEvent], /) -> Item | None:
        return evolved(item, item_id, event.data)


class ByEvolveAsync(_Notes, SingleStreamProjection[Item]):
    async def evolve_async(
        self, item: Item | None, item_id: UUID, _: object, event: Event[ItemEvent], /
    ) -> Item | None:
        return evolved(item, item_id, event.data)


class ByAction(_Notes, SingleStreamProjection[Item]):
    def determine_action(
        self, item: Item | None, item_id: UUID, events: Sequence[Event[ItemEvent]], /
    ) -> tuple[Item | None, ActionType]:
        for event in events:
            item = evolved(item, item_id, event.data)
        return item, ActionType.STORE if item else ActionType.DELETE


def options() -> StoreOptions:
    return StoreOptions(schema=f"annotated_{uuid4().hex}", event_metadata=True, auto_create=AutoCreate.CREATE_OR_UPDATE)


@pytest.mark.baseline(
    f"{SUITE}.apply_metadata",
    f"{SUITE}.apply_metadata_on_record",
    f"{SUITE}.use_with_fetch_latest",
    f"{SUITE}.use_with_fetch_for_writing",
    f"{SUITE}.use_with_fetch_for_writing_for_specific_version",
)
@pytest.mark.parametrize("lifecycle", ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
@pytest.mark.parametrize("projection", [ByMethods, ByStream, ByEvolve, ByEvolveAsync, ByAction])
async def test_every_event_is_noted(
    marten_databases: MartenDatabases, projection: type[Any], lifecycle: ProjectionLifecycle
) -> None:
    single = projection is not ByStream
    if lifecycle is ProjectionLifecycle.LIVE and not single:
        pytest.skip("nothing builds these live")
    store = DocumentStore(marten_databases.empty(), options())
    store.projections.add(projection(), lifecycle)
    store.events.register(Unrelated)
    moment = datetime(2024, 5, 6, 7, 8, tzinfo=UTC)
    stream = uuid4()

    async def save(user: str, *events: BaseModel | NewEvent[Any]) -> None:
        async with store.lightweight_session() as session:
            session.metadata.last_modified_by = user
            session.metadata.headers["source"] = f"desk of {user}"
            session.events.append(stream, *events)
            await session.save_changes()

    def comparable(item: Item | None, *, restarted: bool) -> dict[str, Any] | None:
        left_out = set() if single else {"version"}
        if restarted and projection is ByAction:
            # This takes all events of a batch at once, which can be some from before the end.
            left_out.add("noted")
        return item.model_dump(exclude=left_out) if item else None

    async def check(expected: Item | None, *, restarted: bool = False) -> None:
        if lifecycle is ProjectionLifecycle.ASYNC:
            await store.projection_daemon().catch_up()
        found: list[Item | None] = []
        async with store.lightweight_session() as session:
            if lifecycle is not ProjectionLifecycle.LIVE:
                found.append(await session.load(Item, stream))
            if single:
                found.append(await session.events.fetch_latest(Item, stream))
                found.append(await session.events.aggregate_stream(Item, stream))
                found.append((await session.events.fetch_for_writing(Item, stream)).aggregate)
        for each in found:
            assert comparable(each, restarted=restarted) == comparable(expected, restarted=restarted)

    async with store:
        await save("Ann", Unrelated(), Started(), Worked())
        await save("Bob", Worked(), NewEvent(Worked(), timestamp=moment))
        await save("Cid", Unrelated(), NewEvent(Worked(), timestamp=moment))
        noted = Item(id=stream, version=7, work=4, noted=5, last_user="Cid", changed_at=moment)
        noted.last_source = "desk of Cid"
        await check(noted)
        if lifecycle is not ProjectionLifecycle.LIVE:
            await store.projection_daemon().rebuild(Item)
            await check(noted)
        await save("Dan", Finished())
        await check(None)
        await save("Eve", Started(), NewEvent(Worked(), timestamp=moment))
        again = Item(id=stream, version=10, work=1, noted=2, last_user="Eve", changed_at=moment)
        again.last_source = "desk of Eve"
        await check(again, restarted=True)


async def test_compacting_is_no_change(marten_databases: MartenDatabases) -> None:
    store = DocumentStore(marten_databases.empty(), options())
    store.projections.add(ByMethods(), ProjectionLifecycle.INLINE)
    async with store, store.lightweight_session() as session:
        session.metadata.last_modified_by = "Ann"
        stream = session.events.start_stream(None, Started(), Worked())
        await session.save_changes()
        before = await session.events.aggregate_stream(Item, stream)
        session.metadata.last_modified_by = "Bob"
        await session.events.compact_stream(Item, stream)
        await session.save_changes()
        assert before is not None
        assert (before.noted, before.last_user) == (2, "Ann")
        assert await session.events.aggregate_stream(Item, stream) == before


async def test_the_document_must_come_back(marten_databases: MartenDatabases) -> None:
    class Forgetful(ByMethods):
        def apply_metadata(self, item: Item, event: Event[Any], /) -> None:  # type: ignore[override]
            item.changed_at = event.timestamp

    store = DocumentStore(marten_databases.empty(), options())
    store.projections.add(Forgetful(), ProjectionLifecycle.INLINE)
    async with store, store.lightweight_session() as session:
        session.events.start_stream(None, Started())
        with pytest.raises(ConfigurationError, match=r"Forgetful\.apply_metadata must return the document"):
            await session.save_changes()
