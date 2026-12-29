import asyncio
import os
from uuid import UUID, uuid7

from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, Event, SnapshotLifecycle, StoreOptions


# region sample_quickstart_events
class OrderPlaced(BaseModel):
    item: str
    quantity: int


class OrderShipped(BaseModel):
    carrier: str


type OrderEvent = OrderPlaced | OrderShipped
# endregion


# region sample_quickstart_state
class Order(BaseModel, frozen=True):
    id: UUID
    item: str
    quantity: int
    carrier: str | None = None

    @classmethod
    def evolve(cls, order: Order | None, event: Event[OrderEvent]) -> Order | None:
        match event.data:
            case OrderPlaced(item=item, quantity=quantity):
                return cls(id=event.stream_id, item=item, quantity=quantity)
            case OrderShipped(carrier=carrier) if order:
                return order.model_copy(update={"carrier": carrier})
        return order


# endregion


# region sample_quickstart_decide
class ShipOrder(BaseModel):
    carrier: str


def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None:
    if order is None:
        raise LookupError("there is no such order")
    if order.carrier is not None:
        return None  # It is on its way already, so nothing happens.
    return OrderShipped(carrier=command.carrier)


# endregion


# region sample_quickstart_main
async def main() -> None:
    store = DocumentStore(os.environ["DATABASE_URL"], StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE))
    store.projections.snapshot(Order, SnapshotLifecycle.INLINE)

    async with store:
        order_id = uuid7()
        async with store.lightweight_session() as session:
            session.events.start_stream(order_id, OrderPlaced(item="tea", quantity=2))
            await session.save_changes()

        await store.decide(Order, order_id, ship, ShipOrder(carrier="DHL"))

        async with store.query_session() as session:
            for event in await session.events.fetch_stream(order_id):
                print(event.version, event.type_name, event.data)
            print(await session.load(Order, order_id))


# endregion


if __name__ == "__main__":
    asyncio.run(main())
