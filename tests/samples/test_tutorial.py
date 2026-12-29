"""The freight and delivery system of the tutorial."""

from datetime import UTC, date, datetime
from enum import Enum
from uuid import UUID, uuid7

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    fields,
)


# region sample_tutorial_documents
class ShipmentStatus(Enum):
    SCHEDULED = 0
    IN_TRANSIT = 1
    DELIVERED = 2


class Driver(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    license_number: str


class FreightShipment(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    origin: str
    destination: str
    status: ShipmentStatus = ShipmentStatus.SCHEDULED
    driver_id: UUID | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None


# endregion


async def test_documents(dsn: str) -> None:
    # region sample_tutorial_store_documents
    async with DocumentStore(dsn, StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)) as store:
        shipment = FreightShipment(origin="Rotterdam", destination="Chennai")
        async with store.lightweight_session() as session:
            session.store(Driver(name="Asha", license_number="TN-0420"), shipment)
            await session.save_changes()

        async with store.lightweight_session() as session:
            loaded = await session.load(FreightShipment, shipment.id)
            assert loaded is not None
            loaded.status, loaded.picked_up_at = ShipmentStatus.IN_TRANSIT, datetime.now(UTC)
            session.store(loaded)
            await session.save_changes()

            s = fields(FreightShipment)
            under_way = await session.query(FreightShipment).where(s.status == ShipmentStatus.IN_TRANSIT).to_list()
            print(under_way)
    # endregion
    assert under_way == [loaded]


# region sample_tutorial_events
class ShipmentScheduled(BaseModel):
    origin: str
    destination: str


class ShipmentPickedUp(BaseModel):
    at: datetime


class ShipmentDelivered(BaseModel):
    at: datetime
    signed_by: str


class ShipmentCancelled(BaseModel):
    reason: str


type ShipmentEvent = ShipmentScheduled | ShipmentPickedUp | ShipmentDelivered | ShipmentCancelled
# endregion


# region sample_tutorial_state
class Shipment(BaseModel, frozen=True):
    id: UUID
    origin: str
    destination: str
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    is_cancelled: bool = False

    @classmethod
    def evolve(cls, shipment: Shipment | None, event: Event[ShipmentEvent]) -> Shipment | None:
        match event.data:
            case ShipmentScheduled(origin=origin, destination=destination):
                return cls(id=event.stream_id, origin=origin, destination=destination)
            case ShipmentPickedUp(at=at) if shipment:
                return shipment.model_copy(update={"picked_up_at": at})
            case ShipmentDelivered(at=at) if shipment:
                return shipment.model_copy(update={"delivered_at": at})
            case ShipmentCancelled() if shipment:
                return shipment.model_copy(update={"is_cancelled": True})
        return shipment


# endregion


# region sample_tutorial_deciders
class RefusedError(Exception):
    pass


class PickUp(BaseModel):
    at: datetime


class Deliver(BaseModel):
    at: datetime
    signed_by: str


def pick_up(command: PickUp, shipment: Shipment | None) -> ShipmentPickedUp | None:
    if shipment is None or shipment.is_cancelled:
        raise RefusedError("there is nothing to pick up")
    if shipment.picked_up_at is not None:
        return None  # A second click changes nothing.
    return ShipmentPickedUp(at=command.at)


def deliver(command: Deliver, shipment: Shipment | None) -> ShipmentDelivered:
    if shipment is None or shipment.picked_up_at is None:
        raise RefusedError("it was never picked up")
    if shipment.delivered_at is not None:
        raise RefusedError("it was delivered before")
    if command.at < shipment.picked_up_at:
        raise RefusedError("it cannot arrive before it leaves")
    return ShipmentDelivered(at=command.at, signed_by=command.signed_by)


# endregion


MONDAY = datetime(2026, 5, 4, 8, tzinfo=UTC)


# region sample_tutorial_decider_tests
SHIPMENT = Shipment(id=uuid7(), origin="Rotterdam", destination="Chennai")


def test_only_picked_up_shipments_are_delivered() -> None:
    with pytest.raises(RefusedError):
        deliver(Deliver(at=MONDAY, signed_by="Ben"), SHIPMENT)

    under_way = SHIPMENT.model_copy(update={"picked_up_at": MONDAY})
    assert deliver(Deliver(at=MONDAY, signed_by="Ben"), under_way) == ShipmentDelivered(at=MONDAY, signed_by="Ben")


# endregion


# region sample_tutorial_daily
class DailyShipments(BaseModel):
    id: date
    picked_up: int = 0
    delivered: int = 0


class DailyShipmentsProjection(MultiStreamProjection[DailyShipments]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(ShipmentPickedUp, lambda event: event.at.date())
        self.identity(ShipmentDelivered, lambda event: event.at.date())

    @applies
    def on_picked_up(self, _: ShipmentPickedUp, day: DailyShipments) -> None:
        day.picked_up += 1

    @applies
    def on_delivered(self, _: ShipmentDelivered, day: DailyShipments) -> None:
        day.delivered += 1


# endregion


async def test_events(dsn: str) -> None:
    # region sample_tutorial_register
    store = DocumentStore(dsn, StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE))
    store.projections.snapshot(Shipment, SnapshotLifecycle.INLINE)
    store.projections.add(DailyShipmentsProjection(), ProjectionLifecycle.ASYNC)
    # endregion
    async with store:
        # region sample_tutorial_decide
        async with store.lightweight_session() as session:
            shipment_id = session.events.start_stream(
                None, ShipmentScheduled(origin="Rotterdam", destination="Chennai"), aggregate=Shipment
            )
            await session.save_changes()

        await store.decide(Shipment, shipment_id, pick_up, PickUp(at=MONDAY))
        await store.decide(Shipment, shipment_id, deliver, Deliver(at=MONDAY, signed_by="Ben"))
        # endregion

        # region sample_tutorial_read
        await store.projection_daemon().catch_up()
        async with store.query_session() as session:
            s = fields(Shipment)
            print(await session.query(Shipment).where(s.destination == "Chennai").to_list())
            print(await session.load(DailyShipments, MONDAY.date()))
            # endregion
            assert await session.load(DailyShipments, MONDAY.date()) == DailyShipments(
                id=MONDAY.date(), picked_up=1, delivered=1
            )
