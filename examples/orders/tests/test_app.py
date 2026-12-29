"""The whole service, against PostgreSQL in a container."""

import time
from collections.abc import Callable, Iterator
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from testcontainers.community.postgres import PostgresContainer


@pytest.fixture(scope="module")
def client() -> Iterator[TestClient]:
    with PostgresContainer("postgres:18-alpine", driver=None) as postgres, pytest.MonkeyPatch.context() as patch:
        patch.setenv("DATABASE_URL", postgres.get_connection_url())
        from orders.app import app

        with TestClient(app) as client:
            yield client


def eventually(get: Callable[[], object], expected: object) -> None:
    """The daemon builds the views a moment later."""
    deadline = time.monotonic() + 10
    while (found := get()) != expected and time.monotonic() < deadline:
        time.sleep(0.05)
    assert found == expected


def place(client: TestClient, product: str = "tea") -> dict[str, object]:
    customer = client.post("/customers", json={"name": "Alice", "city": "Berlin"}).json()
    lines = [{"product": product, "quantity": 2, "price": "4.50"}]
    response = client.post("/orders", json={"customer_id": customer["id"], "lines": lines})
    assert response.status_code == 201, response.text
    order: dict[str, object] = response.json()
    return order


def test_customers(client: TestClient) -> None:
    client.post("/customers", json={"name": "Bob", "city": "Paris"})
    assert [customer["name"] for customer in client.get("/customers", params={"city": "Paris"}).json()] == ["Bob"]


def test_from_order_to_parcel(client: TestClient) -> None:
    order = place(client)
    url = f"/orders/{order['id']}"
    assert (order["total"], order["status"], order["version"]) == ("9.00", "placed", 1)

    assert client.post(f"{url}/ship", json={"carrier": "DHL"}).status_code == 422
    assert client.post(f"{url}/pay", json={"amount": "9.00"}).json()["status"] == "paid"
    eventually(lambda: [parcel["id"] for parcel in client.get("/warehouse").json()], [order["id"]])

    assert client.post(f"{url}/ship", json={"carrier": "DHL"}).json()["status"] == "shipped"
    eventually(lambda: client.get("/warehouse").json(), [])
    types = [event["type"] for event in client.get(f"{url}/history").json()]
    assert types == ["order_placed", "order_paid", "order_shipped"]


def test_a_command_for_an_older_version_is_refused(client: TestClient) -> None:
    url = f"/orders/{place(client)['id']}"
    client.post(f"{url}/pay", json={"amount": "9.00"})
    assert client.post(f"{url}/cancel", params={"version": 1}, json={"reason": "too late"}).status_code == 409
    assert client.get(url).json()["status"] == "paid"


def test_bestsellers(client: TestClient) -> None:
    place(client, "cocoa")
    place(client, "cocoa")
    place(client, "cocoa")
    sales = lambda: {each["id"]: each["ordered"] for each in client.get("/bestsellers").json()}  # noqa: E731
    eventually(lambda: sales().get("cocoa"), 6)


def test_what_does_not_exist(client: TestClient) -> None:
    missing = uuid4()
    assert client.get(f"/orders/{missing}").status_code == 404
    assert client.post(f"/orders/{missing}/ship", json={"carrier": "DHL"}).status_code == 404
