"""Event stores that record only some of the metadata of events."""

from itertools import combinations
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    Metadata,
    NewEvent,
    NewStream,
    SchemaMismatchError,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    fields,
)
from tests.database import MartenDatabases

BULK = "EventSourcingTests.BulkEventAppendTests"
KINDS = {
    Metadata.CORRELATION_ID: "correlation_id",
    Metadata.CAUSATION_ID: "causation_id",
    Metadata.LAST_MODIFIED_BY: "user_name",
    Metadata.HEADERS: "headers",
}
GIVEN: dict[str, Any] = {
    "correlation_id": "correlation",
    "causation_id": "cause",
    "user_name": "Ann",
    "headers": {"source": "test"},
}
SOME = [frozenset(chosen) for size in range(5) for chosen in combinations(KINDS, size)]


class Said(BaseModel):
    words: str


class Speech(BaseModel):
    id: UUID
    seen: list[dict[str, Any]] = []

    @applies
    def on_said(self, event: Event[Said]) -> None:
        self.seen.append(metadata_of(event))


def metadata_of(event: Event[Any]) -> dict[str, Any]:
    return {name: getattr(event, name) for name in KINDS.values()}


def options(chosen: frozenset[Metadata], **changes: Any) -> StoreOptions:  # noqa: ANN401
    return StoreOptions(event_metadata=chosen, **{"auto_create": AutoCreate.CREATE_OR_UPDATE, **changes})


@pytest.mark.baseline(
    f"{BULK}.metadata_correlation_id_only",
    f"{BULK}.metadata_causation_id_only",
    f"{BULK}.metadata_user_name_only",
    f"{BULK}.metadata_headers_only",
)
@pytest.mark.parametrize("partitioned", [False, True], ids=["whole", "partitioned"])
@pytest.mark.parametrize("chosen", SOME, ids=lambda chosen: "-".join(KINDS[kind] for kind in KINDS if kind in chosen))
async def test_only_what_is_chosen_is_recorded(
    marten_databases: MartenDatabases, chosen: frozenset[Metadata], *, partitioned: bool
) -> None:
    schema = f"chosen_{uuid4().hex}"
    recorded = {name: GIVEN[name] if kind in chosen else None for kind, name in KINDS.items()}
    settings = options(chosen, schema=schema, partition_archived_streams=partitioned)
    store = DocumentStore(marten_databases.empty(), settings)
    store.projections.snapshot(Speech, SnapshotLifecycle.INLINE)
    async with store:
        async with store.lightweight_session() as session:
            session.metadata.correlation_id, session.metadata.causation_id = "correlation", "cause"
            session.metadata.last_modified_by = "Ann"
            session.metadata.headers["source"] = "test"
            stream = session.events.start_stream(None, Said(words="one"))
            await session.save_changes()
        many = uuid4()
        await store.bulk_insert_streams([NewStream(id=many, events=[NewEvent(Said(words="two"), **GIVEN)])])
        async with store.lightweight_session() as session:
            for each in stream, many:
                [event] = await session.events.fetch_stream(each)
                assert metadata_of(event) == recorded
            speech = await session.load(Speech, stream)
            assert speech is not None
            assert speech.seen == [recorded]
            e = fields(Event)
            for kind in chosen - {Metadata.HEADERS}:
                name = KINDS[kind]
                query = session.events.query_all_raw_events().where(getattr(e, name) == GIVEN[name])
                assert await query.count() == 2
            if Metadata.CAUSATION_ID not in chosen:
                with pytest.raises(ConfigurationError, match="does not record"):
                    await session.events.query_all_raw_events().where(e.causation_id == "cause").to_list()
            # With partitions, this copies the row.
            session.events.archive_stream(stream)
            await session.save_changes()
            [event] = await session.events.query_all_raw_events().only_archived().to_list()
            assert metadata_of(event) == recorded
    await store.storage.assert_database_matches_configuration()


async def test_changing_the_choice(marten_databases: MartenDatabases) -> None:
    schema, conninfo = f"chosen_{uuid4().hex}", marten_databases.empty()
    ids = frozenset({Metadata.CORRELATION_ID, Metadata.CAUSATION_ID})

    async def store(chosen: frozenset[Metadata] | bool, auto_create: AutoCreate = AutoCreate.NONE) -> list[str | None]:
        settings = StoreOptions(schema=schema, event_metadata=chosen, auto_create=auto_create)
        async with DocumentStore(conninfo, settings) as store, store.lightweight_session() as session:
            session.metadata.correlation_id, session.metadata.last_modified_by = "correlation", "Ann"
            stream = session.events.start_stream(None, Said(words="one"))
            await session.save_changes()
            [event] = await session.events.fetch_stream(stream)
            return [event.correlation_id, event.user_name]

    update = AutoCreate.CREATE_OR_UPDATE
    assert await store(ids, update) == ["correlation", None]
    # Without a wish of its own, or with a smaller one, a store does what the database can.
    assert await store(chosen=False) == ["correlation", None]
    assert await store(frozenset({Metadata.CORRELATION_ID})) == ["correlation", None]
    with pytest.raises(SchemaMismatchError, match="does not record the headers, user_name of events"):
        await store(chosen=True)
    assert await store(chosen=True, auto_create=update) == ["correlation", "Ann"]


def test_only_some_metadata_can_be_chosen() -> None:
    with pytest.raises(ConfigurationError, match="TENANT_ID cannot be chosen"):
        StoreOptions(event_metadata=frozenset({Metadata.TENANT_ID, Metadata.HEADERS}))
