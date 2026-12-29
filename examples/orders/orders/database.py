"""The store, for the service and for the command line: `pymarten --help`."""

import os
from uuid import UUID, uuid7

from pydantic import BaseModel, Field

from orders.domain import Order
from orders.views import ParcelProjection, ProductSalesProjection
from pymarten import (
    AutoCreate,
    DocumentStore,
    EnumStorage,
    Index,
    JsonOptions,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
)


class Customer(BaseModel):
    """A plain document. Nobody asks how it came to be, so it needs no events."""

    id: UUID = Field(default_factory=uuid7)
    name: str
    city: str


# region sample_orders_store
def create_store() -> DocumentStore:
    # In production, deploy changes with `pymarten db-apply` instead.
    auto_create = AutoCreate.NONE if os.environ.get("PRODUCTION") else AutoCreate.CREATE_OR_UPDATE
    options = StoreOptions(schema="orders", auto_create=auto_create, json=JsonOptions(enums=EnumStorage.STRING))
    store = DocumentStore(os.environ["DATABASE_URL"], options)
    store.documents.register(Customer, indexes=[Index("city")])
    store.projections.snapshot(Order, SnapshotLifecycle.INLINE)
    store.projections.add(ParcelProjection(), ProjectionLifecycle.ASYNC)
    store.projections.add(ProductSalesProjection(), ProjectionLifecycle.ASYNC)
    return store


# endregion
