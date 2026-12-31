"""Ports ``DocumentHierarchyCompliance``: classes that share a table."""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Index,
    SchemaMismatchError,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.compliance.widgets import Widget, persist
from tests.database import MartenDatabases


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentHierarchyCompliance.{name}" for name in names))


class Vehicle(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    make: str = ""


class Truck(Vehicle):
    axles: int = 0


class Bus(Vehicle):
    seats: int = 0


class SchoolBus(Bus):
    school: str = ""


class Tram(Vehicle):
    line: int = 0


class TrackLaid(BaseModel):
    pass


class Track(Vehicle):
    @classmethod
    def create(cls, _: TrackLaid) -> Track:
        return cls()


class Tunnel(Track):
    pass


v, t, b = fields(Vehicle), fields(Truck), fields(Bus)
FORD, HONDA = Vehicle(make="Ford"), Vehicle(make="Honda")
DAF, VOLVO = Truck(make="Daf", axles=3), Truck(make="Volvo", axles=2)
DENNIS, VOLVO_BUS = Bus(make="Dennis", seats=70), Bus(make="Volvo", seats=50)
BLUEBIRD = SchoolBus(make="Blue Bird", seats=40, school="Hill")
ALL = [FORD, HONDA, DAF, VOLVO, DENNIS, VOLVO_BUS, BLUEBIRD]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY)) as store:
        store.documents.register(Vehicle, subclasses=[Truck, Bus, SchoolBus])
        yield store


async def makes(store: DocumentStore, model: type[Vehicle]) -> list[str]:
    async with store.query_session() as session:
        return await session.query(model).order_by(v.make).select(v.make).to_list()


@ports(
    "persist_and_load_subclass",
    "persist_and_load_top_level",
    "loading_a_subclass_by_another_subclass_id_returns_null",
    "load_many_through_the_root_returns_mixed_types",
)
async def test_loading(store: DocumentStore) -> None:
    await persist(store, *ALL)
    async with store.query_session() as session:
        assert await session.load(Vehicle, DAF.id) == DAF
        assert await session.load(Truck, DAF.id) == DAF
        assert await session.load(Vehicle, FORD.id) == FORD
        assert type(await session.load(Bus, BLUEBIRD.id)) is SchoolBus
        for model, document in ((Bus, DAF), (Truck, FORD), (SchoolBus, DENNIS)):
            assert await session.load(model, document.id) is None
            assert not await session.check_exists(model, document.id)
        assert await session.check_exists(Bus, BLUEBIRD.id)
        mixed = [FORD, DAF, DENNIS]
        assert await session.load_many(Vehicle, [document.id for document in mixed]) == mixed
        assert await session.load_many(Truck, [document.id for document in mixed]) == [DAF]
        metadata = await session.metadata_for(BLUEBIRD)
        assert metadata is not None
        assert metadata.stored_type == "school_bus"


@ports(
    "querying_the_root_returns_every_subclass_as_its_own_type",
    "querying_a_subclass_narrows_to_it",
    "a_predicate_composes_with_the_subclass_narrowing",
    "an_or_predicate_stays_inside_the_subclass_narrowing",
)
async def test_querying(store: DocumentStore) -> None:
    await persist(store, *ALL)
    async with store.query_session() as session:
        assert {d.id: d for d in await session.query(Vehicle).to_list()} == {d.id: d for d in ALL}
        assert await session.query(Truck).order_by(t.axles).to_list() == [VOLVO, DAF]
        assert await session.query(Bus).order_by(b.seats).to_list() == [BLUEBIRD, VOLVO_BUS, DENNIS]
        assert await session.query(SchoolBus).to_list() == [BLUEBIRD]
        assert await session.query(Bus).where(v.make == "Volvo").to_list() == [VOLVO_BUS]
        either = (v.make == "Volvo") | (v.make == "Daf")
        assert await session.query(Truck).where(either).count() == 2
        assert await session.query(Bus).where(either).count() == 1
        # A condition on a field that only some of the classes have.
        assert await session.query(Vehicle).where(t.axles > 2).to_list() == [DAF]
        assert await session.query_sql(Truck, t"where d.data ->> 'Make' <> {'Daf'}") == [VOLVO]
        assert len(await session.query_sql(Vehicle)) == len(ALL)
        with pytest.raises(ConfigurationError, match="a query for Bus cannot use a field of Truck"):
            await session.query(Bus).where(t.axles > 2).to_list()


@ports("storing_a_subclass_again_keeps_it_that_subclass")
async def test_storing_again(store: DocumentStore) -> None:
    await persist(store, DAF, VOLVO)
    more = DAF.model_copy(update={"axles": 4})
    await persist(store, more)
    async with store.lightweight_session() as session:
        assert await session.query(Truck).count() == 2
        assert await session.load(Vehicle, DAF.id) == more
        session.update(more.model_copy(update={"axles": 5}))
        await session.save_changes()
        loaded = await session.load(Truck, DAF.id)
        assert loaded is not None
        assert loaded.axles == 5


@ports("persist_and_delete_subclass_by_document", "persist_and_delete_subclass_by_id", "persist_and_delete_top_level")
async def test_deleting(store: DocumentStore) -> None:
    await persist(store, *ALL)
    async with store.lightweight_session() as session:
        session.delete(DAF)
        session.delete(Truck, VOLVO.id)
        session.delete(Vehicle, DENNIS.id)
        session.delete(FORD)
        await session.save_changes()
    assert await makes(store, Vehicle) == ["Blue Bird", "Honda", "Volvo"]
    assert await makes(store, Truck) == []


@ports("can_delete_all_of_a_subclass")
async def test_deleting_all_of_a_subclass(store: DocumentStore) -> None:
    await persist(store, *ALL)
    async with store.lightweight_session() as session:
        session.delete_where(Bus, v.make != "")
        await session.save_changes()
    assert await makes(store, Vehicle) == ["Daf", "Ford", "Honda", "Volvo"]


@ports("can_delete_by_subclass", "can_delete_by_the_hierarchy")
async def test_deleting_by_a_condition(store: DocumentStore) -> None:
    await persist(store, *ALL)
    async with store.lightweight_session() as session:
        session.delete_where(Bus, v.make == "Volvo")
        await session.save_changes()
        assert await makes(store, Truck) == ["Daf", "Volvo"]
        assert await makes(store, Bus) == ["Blue Bird", "Dennis"]
        session.delete_where(Vehicle, v.make == "Volvo")
        await session.save_changes()
    assert await makes(store, Vehicle) == ["Blue Bird", "Daf", "Dennis", "Ford", "Honda"]


@ports("an_identity_session_hands_back_the_stored_instance_through_the_root_and_the_subclass")
async def test_a_session_that_remembers_documents(store: DocumentStore) -> None:
    truck, car = Truck(make="Daf", axles=3), Vehicle(make="Ford")
    async with store.identity_session() as session:
        session.store(truck, car)
        await session.save_changes()
        assert await session.load(Vehicle, truck.id) is truck
        assert await session.load(Truck, truck.id) is truck
        assert await session.load(Vehicle, car.id) is car
    async with store.query_session() as query:
        for model in Truck, Vehicle:
            found = await query.load(model, truck.id)
            assert found == truck
            assert found is not truck


@ports("an_identity_session_forgets_a_deleted_subclass", "an_identity_session_forgets_a_deleted_root_type_document")
@pytest.mark.parametrize("by_id", [False, True])
@pytest.mark.parametrize("model", [Truck, Vehicle])
async def test_a_session_forgets_what_it_deletes(store: DocumentStore, model: type[Vehicle], *, by_id: bool) -> None:
    async with store.identity_session() as session:
        session.store(vehicle := model(make="Daf"))
        await session.save_changes()
        if by_id:
            session.delete(model, vehicle.id)
        else:
            session.delete(vehicle)
        await session.save_changes()
        assert await session.load(Vehicle, vehicle.id) is None
        assert await session.load(model, vehicle.id) is None


async def test_the_settings_are_shared(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.documents.register(
            Vehicle,
            subclasses=[Truck, Bus],
            soft_deleted=True,
            concurrency=Concurrency.OPTIMISTIC,
            duplicated=["axles"],
            indexes=[Index("seats")],
        )
        await persist(store, DAF, DENNIS, tenant="a")
        await persist(store, VOLVO, tenant="b")
        async with store.lightweight_session(tenant="a") as session, store.lightweight_session(tenant="a") as other:
            assert await session.query(Truck).where(t.axles >= 2).to_list() == [DAF]
            assert await session.query_sql(Truck) == [DAF]
            truck, stale = await session.load(Vehicle, DAF.id), await other.load(Truck, DAF.id)
            assert truck is not None
            assert stale is not None
            session.store(truck)
            await session.save_changes()
            other.store(stale)
            with pytest.raises(Exception, match="changed"):
                await other.save_changes()
            session.delete(truck)
            await session.save_changes()
            assert await session.query(Truck).count() == 0
            assert await session.query(Truck).only_deleted().count() == 1
            assert await session.query(Bus).only_deleted().count() == 0


async def test_numeric_ids_come_from_one_sequence(store: DocumentStore) -> None:
    class Animal(BaseModel):
        id: int = 0

    class Cat(Animal):
        pass

    store.documents.register(Animal, subclasses=[Cat])
    animals = [Animal(), Cat(), Animal(), Cat()]
    await persist(store, *animals)
    assert [animal.id for animal in animals] == [1, 2, 3, 4]


async def test_an_abstract_base_class(store: DocumentStore) -> None:
    class Shape(BaseModel, ABC):
        id: UUID = Field(default_factory=uuid4)

        @abstractmethod
        def area(self) -> int: ...

    class Square(Shape):
        side: int

        def area(self) -> int:
            return self.side**2

    store.documents.register(Shape, subclasses=[Square])  # type: ignore[type-abstract]
    await persist(store, square := Square(side=3))
    async with store.query_session() as session:
        [shape] = await session.query(Shape).to_list()  # type: ignore[type-abstract]
    assert shape == square
    assert shape.area() == 9


async def test_other_classes(store: DocumentStore, conninfo: str) -> None:
    """A class that was forgotten gets no table of its own by accident."""
    await persist(store, *ALL)
    async with store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="Tram is not among the registered subclasses of Vehicle"):
            session.store(Tram())
    async with DocumentStore(conninfo) as other, other.query_session() as session:
        other.documents.register(Vehicle, subclasses=[Truck])
        assert await session.query(Truck).count() == 2
        with pytest.raises(SchemaMismatchError, match="which is not among the subclasses of Vehicle"):
            await session.query(Vehicle).to_list()
    async with DocumentStore(conninfo) as other, other.query_session() as session:
        with pytest.raises(SchemaMismatchError, match="has a column for subclasses"):
            await session.query(Vehicle).to_list()
    store.documents.register(Tram)
    await persist(store, tram := Tram(line=1))
    with psycopg.connect(conninfo) as connection:
        assert connection.execute("select id from mt_doc_tram").fetchall() == [(tram.id,)]


async def test_wrong_registrations(conninfo: str) -> None:
    async with DocumentStore(conninfo) as store:
        with pytest.raises(ConfigurationError, match="Widget is not a subclass of Vehicle"):
            store.documents.register(Vehicle, subclasses=[Widget])
        with pytest.raises(ConfigurationError, match="are called 'Truck'"):
            store.documents.register(Vehicle, subclasses={Bus: "truck", Truck: "Truck"})
        with pytest.raises(ConfigurationError, match="cannot be the name"):
            store.documents.register(Vehicle, subclasses={Bus: "a bus'"})
        with pytest.raises(ConfigurationError, match="Vehicle has no field 'wings'"):
            store.documents.register(Vehicle, subclasses=[Bus], duplicated=["wings"])
        store.projections.snapshot(Track, SnapshotLifecycle.INLINE)
        with pytest.raises(ConfigurationError, match=r"register Vehicle with Concurrency\.REVISIONS"):
            store.documents.register(Vehicle, subclasses=[Track])
        with pytest.raises(ConfigurationError, match="the tenancy of Vehicle must be SINGLE"):
            store.documents.register(
                Vehicle, subclasses=[Track], concurrency=Concurrency.REVISIONS, tenancy=TenancyStyle.CONJOINED
            )
        store.documents.register(Vehicle, subclasses=[Bus, Tunnel])
        for model in (Vehicle, Bus):
            with pytest.raises(ConfigurationError, match="already registered"):
                store.documents.register(model)
        with pytest.raises(ConfigurationError, match="already registered"):
            store.projections.snapshot(Tunnel, SnapshotLifecycle.INLINE)
