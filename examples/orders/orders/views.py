"""What the screens show. The daemon builds these from the events."""

from uuid import UUID

from pydantic import BaseModel

from orders.domain import Line, OrderCancelled, OrderEvent, OrderPaid, OrderPlaced, OrderShipped
from pymarten import Event, MultiStreamProjection, SingleStreamProjection


# region sample_orders_parcel
class Parcel(BaseModel):
    """An order for the warehouse. It is there until the order is shipped or cancelled."""

    id: UUID
    lines: list[Line]
    ready: bool = False


class ParcelProjection(SingleStreamProjection[Parcel]):
    def evolve(self, parcel: Parcel | None, id: UUID, event: Event[OrderEvent]) -> Parcel | None:  # noqa: A002
        match event.data:
            case OrderPlaced(lines=lines):
                return Parcel(id=id, lines=lines)
            case OrderPaid() if parcel:
                return parcel.model_copy(update={"ready": True})
            case OrderShipped() | OrderCancelled():
                return None
        return parcel


# endregion


class ProductSales(BaseModel):
    """How often a product was ordered, in all orders together."""

    id: str
    ordered: int = 0


class ProductSalesProjection(MultiStreamProjection[ProductSales]):
    def __init__(self) -> None:
        super().__init__()
        self.identities(OrderPlaced, lambda event: {line.product for line in event.lines})

    def evolve(self, sales: ProductSales | None, id: str, event: Event[OrderPlaced]) -> ProductSales:  # noqa: A002
        sales = sales or ProductSales(id=id)
        sales.ordered += sum(line.quantity for line in event.data.lines if line.product == id)
        return sales
