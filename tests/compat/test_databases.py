"""Stores with several databases, together with .NET."""

from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DatabaseTable,
    DisabledTenantError,
    EventPosition,
    MultiDatabaseStore,
    ProjectionLifecycle,
    StaticDatabases,
    StoreOptions,
    TenancyStyle,
)
from pymarten.npgsql import to_npgsql
from tests.compat.bridge import DotnetMarten
from tests.compat.test_inline_projections import OrderShipped
from tests.compat.test_slice_index import Fleet, FleetProjection
from tests.compliance.test_databases import QUICK, SOON
from tests.database import MartenDatabases


class Berth(BaseModel):
    id: str


type Dotnet = Callable[..., dict[str, Any]]


def store_of(databases: DatabaseTable | StaticDatabases, options: StoreOptions) -> MultiDatabaseStore:
    store = MultiDatabaseStore(databases, options)
    store.events.register(OrderShipped)
    store.projections.add(FleetProjection(), ProjectionLifecycle.ASYNC)
    store.documents.register(Berth)
    return store


async def append(store: MultiDatabaseStore, stream: UUID, tenants: list[str]) -> list[str]:
    positions = []
    for tenant in tenants:
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream, *(OrderShipped(carrier=f"{number}{tenant}") for number in (1, 2)))
            session.store(Berth(id=tenant))
            await session.save_changes()
            positions.append(str(session.last_appended_position))
    return positions


def expected(tenants: list[str], count: int) -> dict[str, Any]:
    return {
        tenant: {
            "events": 2 * count,
            "fleet": {"Id": 1, "Carriers": [f"1{tenant}"] * count},
            "berth": tenant,
        }
        for tenant in tenants
    }


async def read(store: MultiDatabaseStore, stream: UUID, tenants: list[str]) -> dict[str, Any]:
    found = {}
    for tenant in tenants:
        async with store.query_session(tenant=tenant) as session:
            fleet, berth = await session.load(Fleet, 1), await session.load(Berth, tenant)
            assert fleet is not None
            assert berth is not None
            found[tenant] = {
                "events": len(await session.events.fetch_stream(stream)),
                "fleet": {"Id": fleet.id, "Carriers": fleet.carriers},
                "berth": berth.id,
            }
    return found


@pytest.mark.parametrize("table", [False, True], ids=["static", "table"])
@pytest.mark.parametrize("conjoined", [False, True], ids=["single", "conjoined"])
@pytest.mark.parametrize("dotnet_first", [False, True], ids=["python", "dotnet"])
async def test_databases_are_shared(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, table: bool, conjoined: bool, dotnet_first: bool
) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED if conjoined else TenancyStyle.SINGLE
    )
    main, one, two = (marten_databases.new(options) for _ in range(3))
    stream = uuid4()

    def dotnet(start: str, taken: str | None = None) -> dict[str, Any]:
        return dotnet_marten(
            "databases",
            main,
            options,
            stream=stream,
            taken=taken,
            start=start,
            setup=[to_npgsql(one), to_npgsql(two)],
            inline=conjoined,
            number=int(table),
            timeoutSeconds=int(SOON.total_seconds()),
        )

    # In the table, green is disabled. Without conjoined tenancy, it cannot have a stream with the id that blue uses.
    tenants = ["red", "blue", "green"] if conjoined and not table else ["red", "blue"]
    databases: DatabaseTable | StaticDatabases = StaticDatabases(
        {"first": (one, ["red"]), "second": (two, ["blue", "green"])}
    )
    if table:
        databases = await fill_table(main, one, two, dotnet, dotnet_first)
    names = {"red": "red", "blue": "blue"} if table else {"red": "first", "blue": "second", "green": "second"}
    positions = [f"{names[tenant]}/{tenant}/{4 if tenant == 'green' else 2}" for tenant in tenants]
    async with store_of(databases, options) as store:
        assert sorted(str(each.database) for each in await store.databases()) == sorted(set(names.values()))
        if table:
            with pytest.raises(DisabledTenantError):
                await store.for_tenant("green")
        if dotnet_first:
            assert dotnet("append")["positions"] == positions
            async with store.projection_daemon(QUICK):
                for position in positions:
                    parsed = EventPosition.parse(position)
                    assert (await store.wait_for_projections(parsed, Fleet, timeout=SOON)).reached
        else:
            assert await append(store, stream, tenants) == positions
            assert sorted(dotnet("project")["databases"]) == sorted(set(names.values()))
        for position in positions:
            assert dotnet("wait", taken=position)["reached"]
        assert await read(store, stream, tenants) == dotnet("read") == expected(tenants, 1)

        # Now the other one goes on.
        if dotnet_first:
            await append(store, stream, tenants)
            dotnet("project")
        else:
            dotnet("append")
            await store.projection_daemon(QUICK).catch_up()
        assert await read(store, stream, tenants) == dotnet("read") == expected(tenants, 2)


async def fill_table(main: str, one: str, two: str, dotnet: Dotnet, dotnet_first: bool) -> DatabaseTable:
    databases = DatabaseTable(main)
    if dotnet_first:
        dotnet("register")
        assert await databases.disabled() == ["green"]
        return databases
    for tenant, conninfo in (("red", one), ("blue", two), ("green", two)):
        await databases.add(tenant, conninfo)
    await databases.disable("green")
    columns = sql.SQL(
        "select column_name, data_type, is_nullable, column_default from information_schema.columns"
        " where table_name = 'mt_tenant_databases' order by ordinal_position"
    )
    with psycopg.connect(main) as connection:
        assert connection.execute(columns).fetchall() == [
            ("tenant_id", "character varying", "NO", None),
            ("connection_string", "character varying", "NO", None),
            ("disabled", "boolean", "NO", "false"),
        ]
    return databases
