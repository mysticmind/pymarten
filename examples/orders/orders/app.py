"""The web service. Each request loads what it needs, or passes a command to a decider."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID, uuid7

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from orders.database import Customer, create_store
from orders.domain import (
    CancelOrder,
    NotAllowedError,
    Order,
    OrderNotFoundError,
    PayOrder,
    PlaceOrder,
    ShipOrder,
    cancel,
    pay,
    place,
    ship,
)
from orders.views import Parcel, ProductSales
from pymarten import ConcurrencyError, Decide, DocumentSession, DocumentStore, QuerySession, desc, fields


# region sample_orders_sessions
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with create_store() as store, store.projection_daemon():
        app.state.store = store
        yield


app = FastAPI(title="Orders", lifespan=lifespan)


def store_of(request: Request) -> DocumentStore:
    store: DocumentStore = request.app.state.store
    return store


type Store = Annotated[DocumentStore, Depends(store_of)]


async def session_of(store: Store) -> AsyncIterator[DocumentSession]:
    async with store.lightweight_session() as session:
        yield session


type Session = Annotated[DocumentSession, Depends(session_of)]


# endregion


# region sample_orders_errors
@app.exception_handler(OrderNotFoundError)
async def not_found(_: Request, __: OrderNotFoundError) -> JSONResponse:
    return JSONResponse({"detail": "there is no such order"}, 404)


@app.exception_handler(NotAllowedError)
async def not_allowed(_: Request, error: NotAllowedError) -> JSONResponse:
    return JSONResponse({"detail": str(error)}, 422)


@app.exception_handler(ConcurrencyError)
async def conflict(_: Request, __: ConcurrencyError) -> JSONResponse:
    return JSONResponse({"detail": "somebody else has changed this, so load it again"}, 409)


# endregion


class NewCustomer(BaseModel):
    name: str
    city: str


@app.post("/customers", status_code=201)
async def add_customer(new: NewCustomer, session: Session) -> Customer:
    customer = Customer(name=new.name, city=new.city)
    session.store(customer)
    await session.save_changes()
    return customer


@app.get("/customers")
async def customers(session: Session, city: str | None = None) -> list[Customer]:
    c = fields(Customer)
    query = session.query(Customer).order_by(c.name)
    return await (query.where(c.city == city) if city else query).to_list()


@app.post("/orders", status_code=201)
async def place_order(command: PlaceOrder, store: Store, session: Session) -> Order:
    if await session.load(Customer, command.customer_id) is None:
        raise HTTPException(422, "there is no such customer")
    return await _decide(store, uuid7(), place, command)


@app.get("/orders/{order_id}")
async def order(order_id: UUID, session: Session) -> Order:
    return await _load(session, order_id)


@app.get("/orders/{order_id}/history")
async def history(order_id: UUID, session: Session) -> list[dict[str, object]]:
    events = await session.events.fetch_stream(order_id)
    return [{"version": e.version, "at": e.timestamp, "type": e.type_name, "data": e.data} for e in events]


# region sample_orders_pay
# With `?version=`, a command only counts if the order is still the one that the user has seen.
@app.post("/orders/{order_id}/pay")
async def pay_order(order_id: UUID, command: PayOrder, store: Store, version: int | None = None) -> Order:
    return await _decide(store, order_id, pay, command, version)


# endregion


@app.post("/orders/{order_id}/ship")
async def ship_order(order_id: UUID, command: ShipOrder, store: Store, version: int | None = None) -> Order:
    return await _decide(store, order_id, ship, command, version)


@app.post("/orders/{order_id}/cancel")
async def cancel_order(order_id: UUID, command: CancelOrder, store: Store, version: int | None = None) -> Order:
    return await _decide(store, order_id, cancel, command, version)


# region sample_orders_warehouse
@app.get("/warehouse")
async def warehouse(session: Session) -> list[Parcel]:
    p = fields(Parcel)
    return await session.query(Parcel).where(p.ready).order_by(p.id).to_list()


# endregion


@app.get("/bestsellers")
async def bestsellers(session: Session, count: int = 10) -> list[ProductSales]:
    return await session.query(ProductSales).order_by(desc(fields(ProductSales).ordered)).limit(count).to_list()


# region sample_orders_decide
async def _decide[C](
    store: DocumentStore, order_id: UUID, decide: Decide[C, Order], command: C, version: int | None = None
) -> Order:
    await store.decide(Order, order_id, decide, command, expected_version=version)
    async with store.query_session() as session:
        return await _load(session, order_id)


# endregion


async def _load(session: QuerySession, order_id: UUID) -> Order:
    if (found := await session.load(Order, order_id)) is None:
        raise OrderNotFoundError
    return found
