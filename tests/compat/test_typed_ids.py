"""Both sides use ids of value types, and dates as ids, in the same way. See ``dotnet/Bridge/TypedIds.cs``."""

from datetime import date
from typing import Any

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, Index, StoreOptions, fields
from tests.compat.test_migrations import Schemas, schemas
from tests.compliance.test_typed_ids import BillNumber, CouponCode, LedgerDay, ParcelNumber, VoucherCode

__all__ = ["schemas"]


class Bill(BaseModel):
    id: BillNumber = BillNumber(0)
    text: str


class Freight(BaseModel):
    id: ParcelNumber | None = None
    text: str


class Voucher(BaseModel):
    id: VoucherCode
    text: str


class Coupon(BaseModel):
    id: CouponCode | None = None
    bill: BillNumber
    code: VoucherCode
    text: str


class DayLedger(BaseModel):
    id: LedgerDay
    text: str


class DailyTotal(BaseModel):
    id: date
    text: str


MODELS: list[type[Any]] = [Bill, Freight, Voucher, Coupon, DayLedger, DailyTotal]


@pytest.mark.parametrize("dotnet_first", [False, True])
async def test_typed_ids(schemas: Schemas, dotnet_first: bool) -> None:
    options = StoreOptions()

    def dotnet(schema: str, step: str = "") -> dict[str, Any]:
        return schemas._bridge("typed_ids", schemas.conninfo, options, schema=schema, start=step)

    def new_store(schema: str) -> DocumentStore:
        store = DocumentStore(schemas.conninfo, StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE))
        for model in MODELS:
            more: Any = {"duplicated": ["bill"], "indexes": [Index("code")]} if model is Coupon else {}
            store.documents.register(model, **more)
        return store

    async def python(store: DocumentStore) -> list[int]:
        async with store.lightweight_session() as session:
            bill = Bill(text="python")
            session.store(bill, Freight(text="python"), Voucher(id=VoucherCode("python"), text="python"))
            session.store(DayLedger(id=LedgerDay(date(2026, 12, 28)), text="python"))
            session.store(DailyTotal(id=date(2026, 12, 28), text="python"))
            await session.save_changes()
            session.store(Coupon(bill=bill.id, code=VoucherCode("python"), text="python"))
            await session.save_changes()
            c = fields(Coupon)
            assert await session.query(Coupon).where(c.bill == bill.id).select(c.text).to_list() == ["python"]
            texts: list[int] = []
            for model in MODELS:
                documents = await session.query(model).to_list()
                for document in documents:
                    assert await session.load(model, document.id) == document
                texts.append(len(documents))
            return texts

    async with new_store(schemas.ours) as store:
        if dotnet_first:
            dotnet(schemas.ours, "store")
            assert await python(store) == [2] * len(MODELS)
        else:
            assert await python(store) == [1] * len(MODELS)
            dotnet(schemas.ours, "store")
        found = dotnet(schemas.ours)
    last = "python" if dotnet_first else "dotnet"
    names = {
        name: [entry.rpartition(" ")[2] for entry in entries] for name, entries in found.items() if name != "loaded"
    }
    in_order = ["dotnet", "python"] if dotnet_first else ["python", "dotnet"]
    assert names == {
        "bills": in_order,
        "freights": in_order,
        "vouchers": ["dotnet", "python"],
        "coupons": ["dotnet", "python"],
        "of_last_bill": [last],
        "days": ["dotnet", "python"],
        "totals": ["dotnet", "python"],
    }
    assert found["loaded"] == f"{last}python"
    if not dotnet_first:
        # .NET has just accepted the schema that Python made. This is what it makes by itself.
        dotnet(schemas.theirs, "store")
        assert schemas.describe(schemas.ours) == schemas.describe(schemas.theirs)
