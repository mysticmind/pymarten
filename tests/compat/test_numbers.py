"""Both sides take numbers from the same sequences, and never the same ones."""

import re
from uuid import uuid4

import psycopg
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, Hilo, StoreOptions
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases


class Receipt(BaseModel):
    id: int = 0


class GiftCard(BaseModel):
    id: str = ""


async def test_ids_never_clash(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.empty()
    options = StoreOptions(
        schema=f"numbers_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, hilo=Hilo(max_lo=3)
    )
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Receipt, hilo=Hilo(max_lo=5, sequence_name="Paper"))
        store.documents.register(GiftCard, identity_key=True, alias="gift")
        receipts, vouchers = [Receipt() for _ in range(7)], [GiftCard() for _ in range(4)]
        async with store.lightweight_session() as session:
            session.store(*receipts, *vouchers)
            await session.save_changes()
        theirs = dotnet_marten("numbers", conninfo, options, schema=options.schema)
        more = [Receipt() for _ in range(7)]
        async with store.lightweight_session() as session:
            session.store(*more)
            await session.save_changes()
        # .NET may have reserved a block ahead of time.
        ids = [*(receipt.id for receipt in [*receipts, *more]), *theirs["receipts"]]
        assert [receipt.id for receipt in receipts] == [1, 2, 3, 4, 5, 6, 7]
        assert min(theirs["receipts"]) == 11
        assert len({*ids}) == 21
        assert [voucher.id for voucher in vouchers] == ["gift/1", "gift/2", "gift/3", "gift/4"]
        assert theirs["vouchers"][:3] == ["gift/7", "gift/8", "gift/9"]
        assert re.fullmatch(r"gift/\d\d", theirs["vouchers"][3])
        with psycopg.connect(conninfo) as connection:
            query = t"select entity_name from {options.schema:i}.mt_hilo order by 1"
            assert connection.execute(query).fetchall() == [("GiftCard",), ("Paper",)]
