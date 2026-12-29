"""The programs of the first pages, run as they are."""

from uuid import uuid7

import pytest

from tests.samples import quickstart_documents, quickstart_events
from tests.samples.quickstart_events import Order, OrderShipped, ShipOrder, ship


async def test_documents(dsn: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("DATABASE_URL", dsn)
    await quickstart_documents.main()
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2
    assert lines[0].endswith("name='Asha' city='Chennai' visits=3")
    assert lines[1].endswith("name='Asha', city='Chennai', visits=3)]")


async def test_events(dsn: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("DATABASE_URL", dsn)
    await quickstart_events.main()
    lines = capsys.readouterr().out.splitlines()
    assert lines[:2] == ["1 order_placed item='tea' quantity=2", "2 order_shipped carrier='DHL'"]
    assert lines[2].endswith("item='tea' quantity=2 carrier='DHL'")


# region sample_quickstart_test
def test_an_order_is_shipped_once() -> None:
    order = Order(id=uuid7(), item="tea", quantity=2)
    assert ship(ShipOrder(carrier="DHL"), order) == OrderShipped(carrier="DHL")

    shipped = order.model_copy(update={"carrier": "DHL"})
    assert ship(ShipOrder(carrier="UPS"), shipped) is None


# endregion
