"""Which types can be tags, and what happens if the database does not have the same ones."""

from collections.abc import Callable
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    EventTag,
    NewEvent,
    SchemaMismatchError,
    SnapshotLifecycle,
    StoreOptions,
    TagQuery,
    TagStorage,
    applies,
)
from tests.database import MartenDatabases


class ParcelId(RootModel[UUID]):
    pass


class DepotCode(RootModel[str]):
    pass


class Weight(RootModel[float]):
    pass


class Shelf(RootModel[int]):
    pass


class Packed(BaseModel):
    by: str = ""


class Parcel(BaseModel):
    id: ParcelId
    packed: int = 0

    @applies
    def on_packed(self, _: Packed) -> None:
        self.packed += 1


class Misplaced(BaseModel):
    depot: Annotated[str, EventTag()]


def nothing(_: DocumentStore) -> None:
    pass


class Database:
    """One schema, for stores that are configured in different ways."""

    def __init__(self, conninfo: str) -> None:
        self._conninfo = conninfo
        self._schema = f"tag_types_{uuid4().hex}"

    def store(
        self,
        register: Callable[[DocumentStore], object] = nothing,
        auto_create: AutoCreate = AutoCreate.CREATE_OR_UPDATE,
        tag_storage: TagStorage = TagStorage.TABLES,
        *,
        discover: bool = True,
    ) -> DocumentStore:
        options = StoreOptions(
            schema=self._schema,
            auto_create=auto_create,
            tag_storage=tag_storage,
            auto_discover_tag_types=discover,
        )
        store = DocumentStore(self._conninfo, options)
        register(store)
        return store


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


async def pack(store: DocumentStore, *tags: RootModel[Any]) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream_id, NewEvent(Packed(), tags=tags))
        await session.save_changes()
    return stream_id


async def exists(store: DocumentStore, tag: RootModel[Any]) -> bool:
    async with store.query_session() as session:
        return await session.events.events_exist(TagQuery(tag))


@pytest.mark.baseline(
    "EventSourcingTests.explicit_tag_type_registration.an_empty_table_suffix_is_refused_on_the_inferring_overload_too",
)
@pytest.mark.parametrize(
    ("register", "message"),
    [
        (lambda events: events.register_tag(Packed), "Packed is no tag type"),
        (lambda events: events.register_tag(Weight), "holds a float"),
        (lambda events: events.register_tag(DepotCode, ""), "cannot be a part of the name"),
        (lambda events: events.register_tag(DepotCode, "x; drop table"), "cannot be a part of the name"),
        (lambda events: events.register_tag(DepotCode, primary=True), "can be the primary"),
        (lambda events: events.register_tag(Shelf, stream_identity=True), "cannot identify streams"),
        (lambda events: [events.register_tag(ParcelId), events.register_tag(ParcelId, "other")], "already registered"),
        (lambda events: [events.register_tag(ParcelId, "x"), events.register_tag(DepotCode, "x")], "with the suffix"),
    ],
)
def test_refuses_what_cannot_be_a_tag_type(database: Database, register: Callable[[Any], object], message: str) -> None:
    with pytest.raises(ConfigurationError, match=message):
        register(database.store().events)


async def test_a_marked_field_must_have_a_type_of_its_own(database: Database) -> None:
    async with database.store() as store, store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match=r"Misplaced\.depot is no tag"):
            session.events.append(uuid4(), Misplaced(depot="north"))


async def test_tag_types_can_be_added_to_a_store_with_events(database: Database) -> None:
    async with database.store() as store:
        await pack(store)
    parcel, depot = ParcelId(uuid4()), DepotCode("north")
    async with database.store(lambda store: store.events.register_tag(ParcelId)) as store:
        await pack(store, parcel)

    def register(store: DocumentStore) -> None:
        store.events.register_tag(ParcelId)
        store.events.register_tag(DepotCode)

    async with database.store(register) as store:
        await pack(store, parcel, depot)
        await store.storage.assert_database_matches_configuration()
        assert await exists(store, parcel)
        assert await exists(store, depot)


@pytest.mark.parametrize("auto_create", [AutoCreate.NONE, AutoCreate.CREATE_OR_UPDATE])
async def test_does_not_append_without_the_tags_that_others_expect(database: Database, auto_create: AutoCreate) -> None:
    async with database.store(lambda store: store.events.register_tag(ParcelId, "parcel")) as store:
        stream_id = await pack(store, ParcelId(uuid4()))
    async with database.store(lambda store: store.events.register(Packed), auto_create) as store:
        with pytest.raises(SchemaMismatchError, match=r"register_tag\(\.\.\., 'parcel'\)"):
            await pack(store)
        if auto_create is AutoCreate.NONE:
            async with store.query_session() as session:
                assert len(await session.events.fetch_stream(stream_id)) == 1


async def test_a_registered_type_must_be_in_the_database(database: Database) -> None:
    async with database.store() as store:
        await pack(store)
    async with database.store(lambda store: store.events.register_tag(ParcelId), AutoCreate.NONE) as store:
        with pytest.raises(SchemaMismatchError, match="no place for tags of type ParcelId"):
            await pack(store)


async def test_a_discovered_type_can_be_missing(database: Database) -> None:
    """Otherwise a typed id would keep PyMarten from using stores that exist already."""

    def register(store: DocumentStore) -> None:
        store.projections.snapshot(Parcel, SnapshotLifecycle.INLINE)

    async with database.store(register, discover=False) as store:
        await pack(store)
    async with database.store(register, AutoCreate.NONE) as store:
        stream_id = await pack(store)
        async with store.query_session() as session:
            assert await session.load(Parcel, ParcelId(stream_id)) == Parcel(id=ParcelId(stream_id), packed=1)
        with pytest.raises(ConfigurationError, match="not a registered tag type"):
            await pack(store, ParcelId(uuid4()))


@pytest.mark.parametrize("first", list(TagStorage))
@pytest.mark.parametrize("auto_create", [AutoCreate.NONE, AutoCreate.CREATE_OR_UPDATE])
async def test_the_storage_of_tags_cannot_be_changed(
    database: Database, first: TagStorage, auto_create: AutoCreate
) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(ParcelId)

    async with database.store(register, tag_storage=first) as store:
        await pack(store, ParcelId(uuid4()))
    [second] = set(TagStorage) - {first}
    async with database.store(register, auto_create, second) as store:
        with pytest.raises(SchemaMismatchError):
            await pack(store, ParcelId(uuid4()))


async def test_hstore_has_one_tag_of_each_type(database: Database) -> None:
    async with database.store(
        lambda store: store.events.register_tag(ParcelId), tag_storage=TagStorage.HSTORE
    ) as store:
        parcel = ParcelId(uuid4())
        await pack(store, parcel, parcel)
        with pytest.raises(ConfigurationError, match=r"several tags of type ParcelId, which TagStorage\.HSTORE"):
            await pack(store, parcel, ParcelId(uuid4()))


async def test_tables_have_any_number_of_tags(database: Database) -> None:
    async with database.store(lambda store: store.events.register_tag(ParcelId)) as store:
        parcels = [ParcelId(uuid4()) for _ in range(3)]
        await pack(store, *parcels)
        for parcel in parcels:
            assert await exists(store, parcel)


async def test_cleaning_deletes_tags(database: Database) -> None:
    async with database.store(lambda store: store.events.register_tag(ParcelId)) as store:
        parcel = ParcelId(uuid4())
        await pack(store, parcel)
        await store.clean.delete_all_event_data()
        assert not await exists(store, parcel)
        await store.clean.completely_remove_all()
        await pack(store, parcel)
        assert await exists(store, parcel)


async def test_a_marker_needs_brackets(database: Database) -> None:
    class Labelled(BaseModel):
        depot: Annotated[DepotCode, EventTag]

    async with database.store() as store, store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match=r"write EventTag\(\) instead"):
            session.events.append(uuid4(), Labelled(depot=DepotCode("north")))
