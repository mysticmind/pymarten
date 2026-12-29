"""The rules need no database."""

from decimal import Decimal
from uuid import uuid7

import pytest
from orders.domain import (
    CancelOrder,
    NotAllowedError,
    Order,
    OrderNotFoundError,
    OrderPaid,
    OrderShipped,
    PayOrder,
    ShipOrder,
    Status,
    cancel,
    pay,
    ship,
)


def order(status: Status) -> Order:
    return Order(id=uuid7(), customer_id=uuid7(), total=Decimal(10), status=status)


def test_an_order_is_paid_in_full() -> None:
    assert pay(PayOrder(amount=Decimal(10)), order(Status.PLACED)) == OrderPaid(amount=Decimal(10))
    with pytest.raises(NotAllowedError, match="costs 10, not 9"):
        pay(PayOrder(amount=Decimal(9)), order(Status.PLACED))


def test_only_paid_orders_are_shipped() -> None:
    assert ship(ShipOrder(carrier="DHL"), order(Status.PAID)) == OrderShipped(carrier="DHL")
    with pytest.raises(NotAllowedError):
        ship(ShipOrder(carrier="DHL"), order(Status.PLACED))


def test_shipping_twice_changes_nothing() -> None:
    assert ship(ShipOrder(carrier="DHL"), order(Status.SHIPPED)) is None


def test_what_is_on_its_way_cannot_be_cancelled() -> None:
    with pytest.raises(NotAllowedError):
        cancel(CancelOrder(reason="changed my mind"), order(Status.SHIPPED))


def test_an_order_must_exist() -> None:
    with pytest.raises(OrderNotFoundError):
        ship(ShipOrder(carrier="DHL"), None)
