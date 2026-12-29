"""The rules for orders: pure functions, which know nothing of databases or the web."""

from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, Field

from pymarten import Event


class Line(BaseModel, frozen=True):
    product: str
    quantity: int = Field(gt=0)
    price: Decimal = Field(ge=0)


# What can happen to an order.
class OrderPlaced(BaseModel):
    customer_id: UUID
    lines: list[Line]


class OrderPaid(BaseModel):
    amount: Decimal


class OrderShipped(BaseModel):
    carrier: str


class OrderCancelled(BaseModel):
    reason: str


type OrderEvent = OrderPlaced | OrderPaid | OrderShipped | OrderCancelled


class Status(StrEnum):
    PLACED = "placed"
    PAID = "paid"
    SHIPPED = "shipped"
    CANCELLED = "cancelled"


class Order(BaseModel, frozen=True):
    """What the decisions need to know about an order."""

    id: UUID
    version: int = 0
    customer_id: UUID
    total: Decimal
    status: Status = Status.PLACED

    @classmethod
    def evolve(cls, order: Order | None, event: Event[OrderEvent]) -> Order | None:
        match event.data:
            case OrderPlaced(customer_id=customer_id, lines=lines):
                total = sum((line.price * line.quantity for line in lines), Decimal(0))
                return cls(id=event.stream_id, customer_id=customer_id, total=total)
            case OrderPaid():
                status = Status.PAID
            case OrderShipped():
                status = Status.SHIPPED
            case OrderCancelled():
                status = Status.CANCELLED
        return order and order.model_copy(update={"status": status})


# What users can ask for.
class PlaceOrder(BaseModel):
    customer_id: UUID
    lines: list[Line] = Field(min_length=1)


class PayOrder(BaseModel):
    amount: Decimal


class ShipOrder(BaseModel):
    carrier: str


class CancelOrder(BaseModel):
    reason: str


class OrderNotFoundError(Exception):
    """There is no such order."""


class NotAllowedError(Exception):
    """The rules do not allow this."""


# The deciders: what happens if somebody asks for something.
def place(command: PlaceOrder, order: Order | None) -> OrderPlaced:
    if order is not None:
        raise NotAllowedError("this order has been placed already")
    return OrderPlaced(customer_id=command.customer_id, lines=command.lines)


# region sample_orders_deciders
def pay(command: PayOrder, order: Order | None) -> OrderPaid:
    order = _existing(order)
    if order.status is not Status.PLACED:
        raise NotAllowedError(f"an order that is {order.status} cannot be paid")
    if command.amount != order.total:
        raise NotAllowedError(f"the order costs {order.total}, not {command.amount}")
    return OrderPaid(amount=command.amount)


def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None:
    order = _existing(order)
    if order.status is Status.SHIPPED:
        return None  # It is on its way already, so nothing happens.
    if order.status is not Status.PAID:
        raise NotAllowedError(f"an order that is {order.status} cannot be shipped")
    return OrderShipped(carrier=command.carrier)


# endregion


def cancel(command: CancelOrder, order: Order | None) -> OrderCancelled | None:
    order = _existing(order)
    if order.status is Status.CANCELLED:
        return None
    if order.status is Status.SHIPPED:
        raise NotAllowedError("the order is on its way already")
    return OrderCancelled(reason=command.reason)


def _existing(order: Order | None) -> Order:
    if order is None:
        raise OrderNotFoundError
    return order
