"""What a process remembers about tenants, while that changes."""

import asyncio

import pytest

from pymarten import DatabasePool, DatabaseTable, DisabledTenantError
from pymarten.tenancy import KnownTenants, TenantDatabase
from tests.database import MartenDatabases

A, B = (TenantDatabase(name, f"dbname={name}", frozenset({"acme"})) for name in ("a", "b"))


class Reads:
    """Reads that take until they are answered."""

    def __init__(self) -> None:
        self.asked: asyncio.Queue[asyncio.Future[TenantDatabase | None]] = asyncio.Queue()

    async def one(self) -> TenantDatabase | None:
        answer: asyncio.Future[TenantDatabase | None] = asyncio.get_running_loop().create_future()
        self.asked.put_nowait(answer)
        return await answer

    async def all(self) -> dict[str, TenantDatabase]:
        found = await self.one()
        return {} if found is None else {"acme": found}


async def test_an_outdated_answer_is_not_kept() -> None:
    known, reads = KnownTenants(), Reads()
    finding = asyncio.create_task(known.find("acme", reads.one))
    outdated = await reads.asked.get()
    known.forget("acme")
    outdated.set_result(A)
    (await reads.asked.get()).set_result(B)
    assert await finding == B
    assert known.get("acme") == B


async def test_an_outdated_list_is_not_kept() -> None:
    known, reads = KnownTenants(), Reads()
    listing = asyncio.create_task(known.replace(reads.all))
    outdated = await reads.asked.get()
    known.forget_all()
    outdated.set_result(A)
    (await reads.asked.get()).set_result(None)
    await listing
    assert known.get("acme") is None


@pytest.mark.parametrize("kind", ["table", "pool"])
@pytest.mark.baseline(
    "MultiTenancyTests.Bug_6291_sharded_tenancy_concurrency"
    ".disable_or_remove_concurrent_with_resolution_never_resurrects_a_tenant"
)
async def test_a_tenant_does_not_come_back(marten_databases: MartenDatabases, kind: str) -> None:
    main = marten_databases.new(None)
    tenancy: DatabaseTable | DatabasePool
    if kind == "table":
        tenancy = DatabaseTable(main, "known")
        await tenancy.add("acme", main)
        remove = tenancy.remove
    else:
        tenancy = DatabasePool(main, schema="known", databases={"a": main})
        await tenancy.assign("acme")
        remove = tenancy.forget
    for _ in range(15):
        looking = [asyncio.create_task(look) for _ in range(4) for look in (tenancy.find("acme"), tenancy.databases())]
        await tenancy.disable("acme")
        await asyncio.gather(*looking, return_exceptions=True)
        with pytest.raises(DisabledTenantError):
            await tenancy.find("acme")
        await tenancy.enable("acme")
        assert await tenancy.find("acme") is not None
    looking = [asyncio.create_task(tenancy.find("acme")) for _ in range(8)]
    await remove("acme")
    await asyncio.gather(*looking)
    assert await tenancy.find("acme") is None
