"""Both sides split the tables of documents in the same way, and store documents in each other's partitions."""

import re
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentStore,
    ForeignKey,
    HashPartitions,
    Index,
    ListPartitions,
    ManagedTenantPartitions,
    Metadata,
    Period,
    RangePartitions,
    RollingPartitions,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.compat.bridge import DotnetError
from tests.compat.test_migrations import OrderShipped, Schemas, schemas

__all__ = ["schemas"]


class Consignment(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    age: int = 0
    label: str = ""
    city: str = "Pune"
    sent_at: datetime = datetime(2026, 1, 5, tzinfo=UTC)
    day: date = date(2026, 1, 5)
    sender_id: UUID | None = None


class Sender(BaseModel):
    id: UUID = Field(default_factory=uuid4)


p = fields(Consignment)


def month(number: int) -> datetime:
    return datetime(2026, number, 1, tzinfo=UTC)


PARTITIONS: dict[str, Any] = {
    "deleted": Metadata.DELETED,
    "young": RangePartitions("age", {"young": (0, 20), "Older": (20, 70)}),
    "old": RangePartitions("age", {"young": (0, 20), "Older": (20, 40), "old": (40, 90)}),
    "months": RangePartitions("sent_at", {"m1": (month(1), month(2)), "m2": (month(2), month(3))}),
    "days": RangePartitions("day", {"d1": (date(2026, 1, 1), date(2026, 2, 1))}),
    "list": ListPartitions("city", {"Pune": "it's Pune", "south": ["Chennai", "Kochi"]}),
    "hash": HashPartitions("city", ["one", "two"]),
    "id": HashPartitions("id", ["one", "two", "three"]),
    "external": RangePartitions("age"),
    "rolling": RollingPartitions("sent_at", Period.WEEK, ahead=2, behind=1),
    "tenant_list": ListPartitions(Metadata.TENANT_ID, {"acme": "acme"}),
    "tenant_hash": HashPartitions(Metadata.TENANT_ID, ["one", "two"]),
}


class Shared:
    """A schema that both sides use."""

    def __init__(self, schemas: Schemas, setup: str) -> None:
        self._schemas = schemas
        self._setup = setup.split()
        self.tenant = "acme" if "tenant" in setup or "managed" in setup else None

    def dotnet(self, step: str, document: UUID | None = None, number: int = 0, **request: Any) -> Any:  # noqa: ANN401
        settings: Any = {"start": step, "setup": self._setup, "number": number, "tenant": self.tenant}
        if document:
            settings["stream"] = document
        schemas = self._schemas
        settings |= {"schema": schemas.ours, **request}
        return schemas._bridge("partitions", schemas.conninfo, StoreOptions(), **settings)

    def store(self, schema: str | None = None) -> DocumentStore:
        setup = self._setup
        schema = schema or self._schemas.ours
        managed = ManagedTenantPartitions(f"{schema}_t") if "managed" in setup else None
        policy = managed or next((PARTITIONS[name] for name in setup if name.startswith("tenant_")), None)
        options = StoreOptions(
            schema=schema,
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            tenancy=TenancyStyle.CONJOINED if self.tenant else TenancyStyle.SINGLE,
            partition_tenants=policy,
        )
        store = DocumentStore(self._schemas.conninfo, options)
        store.events.register(OrderShipped)
        own = [PARTITIONS[name] for name in setup if name in PARTITIONS and not name.startswith("tenant_")]
        store.documents.register(
            Consignment,
            soft_deleted="deleted" in setup,
            concurrency=Concurrency.OPTIMISTIC
            if "optimistic" in setup
            else Concurrency.REVISIONS
            if "revisions" in setup
            else Concurrency.NONE,
            indexes=[Index("label", unique=True)] if "unique" in setup else [],
            foreign_keys=[ForeignKey("sender_id", Sender)] if "sender" in setup else [],
            partition_by=own[0] if own else policy,
        )
        if "sender" in setup and "deleted" in setup:
            store.documents.register(Sender, soft_deleted=True, partition_by=Metadata.DELETED)
        return store

    def rows(self) -> list[Any]:
        with psycopg.connect(self._schemas.conninfo) as connection:
            query = f"select split_part(tableoid::regclass::text, 'mt_doc_consignment_', 2), data ->> 'Label' from \"{self._schemas.ours}\".mt_doc_consignment order by 1, 2"  # noqa: E501, S608
            return connection.execute(query.encode()).fetchall()


SETUPS = [
    "deleted",
    "deleted sender unique",
    "deleted tenants",
    "young",
    "young sender",
    "months unique",
    "days",
    "list optimistic",
    "hash tenants revisions",
    "id unique",
    "external",
    "rolling",
    "tenant_list unique sender",
    "tenant_hash optimistic",
]


@pytest.mark.parametrize("setup", SETUPS)
async def test_the_same_partitions(schemas: Schemas, setup: str) -> None:
    shared = Shared(schemas, setup)
    shared.dotnet("create", schema=schemas.theirs)
    await shared.store(schemas.theirs).storage.assert_database_matches_configuration()
    await shared.store().storage.apply_all_configured_changes_to_database()
    if setup == "days":
        # .NET does not recognize dates as limits, even in a table that it has made itself.
        for schema in (schemas.ours, schemas.theirs):
            with pytest.raises(DotnetError, match="These changes detected"):
                shared.dotnet("assert", schema=schema)
    else:
        shared.dotnet("assert")
    assert schemas.describe(schemas.ours) == schemas.describe(schemas.theirs)


@pytest.mark.parametrize(
    ("before", "after"),
    [("", "deleted"), ("young", "old"), ("old", "deleted"), ("tenants", "tenant_list")],
)
async def test_the_same_changes(schemas: Schemas, before: str, after: str) -> None:
    old, new = Shared(schemas, before), Shared(schemas, after)
    if before == "tenants":
        old.tenant = "acme"
    for schema in (schemas.ours, schemas.theirs):
        old.dotnet("create", schema=schema)
        for number in (5, 25, 45, 95):
            old.dotnet("store", uuid4(), number, schema=schema)
    new.dotnet("create", schema=schemas.theirs)
    await new.store().storage.apply_all_configured_changes_to_database()
    new.dotnet("assert")
    # PostgreSQL names the index of a partition, with a number if there is one already.
    ours, theirs = (re.sub(r"_pkey\d", "_pkey", str(schemas.describe(name))) for name in (schemas.ours, schemas.theirs))
    assert ours == theirs
    assert new.dotnet("find")["found"] == ["net 25", "net 45", "net 5", "net 95"]


@pytest.mark.parametrize("setup", ["young", "young optimistic", "young revisions", "young tenants"])
async def test_documents_that_move(schemas: Schemas, setup: str) -> None:
    shared = Shared(schemas, setup)
    consignment = Consignment(age=5, label="python")
    async with shared.store() as store:
        async with store.lightweight_session(tenant=shared.tenant) as session:
            session.store(consignment)
            await session.save_changes()
        assert shared.dotnet("find", consignment.id) == {"loaded": "python", "found": ["python"]}

        # .NET leaves the old row behind.
        shared.dotnet("change", consignment.id, 30)
        assert shared.rows() == [("older", "net 30"), ("young", "python")]
        async with store.lightweight_session(tenant=shared.tenant) as session:
            loaded = await session.load(Consignment, consignment.id)
            assert loaded
            assert loaded.label == "net 30"
            loaded.age, loaded.label = 80, "moved"
            session.store(loaded)
            await session.save_changes()
        assert shared.rows() == [("default", "moved")]
        assert shared.dotnet("find", consignment.id) == {"loaded": "moved", "found": ["moved"]}


@pytest.mark.parametrize("setup", ["deleted", "deleted tenants", "deleted optimistic"])
async def test_deleted_documents(schemas: Schemas, setup: str) -> None:
    shared = Shared(schemas, setup)
    consignment = Consignment(label="python")
    async with shared.store() as store:
        async with store.lightweight_session(tenant=shared.tenant) as session:
            session.store(consignment)
            await session.save_changes()
            session.delete(consignment)
            await session.save_changes()
        assert shared.rows() == [("deleted", "python")]
        assert shared.dotnet("find")["found"] == []

        # .NET leaves the deleted row behind.
        shared.dotnet("store" if "optimistic" not in setup else "find", consignment.id, 1)
        if "optimistic" not in setup:
            assert shared.rows() == [("default", "net 1"), ("deleted", "python")]
            async with store.lightweight_session(tenant=shared.tenant) as session:
                found = await session.load(Consignment, consignment.id)
                assert found
                assert found.label == "net 1"
                session.delete(found)
                await session.save_changes()
            assert shared.rows() == [("deleted", "net 1")]

        other = uuid4()
        shared.dotnet("store", other, 2)
        shared.dotnet("delete", other)
        async with store.lightweight_session(tenant=shared.tenant) as session:
            session.undo_delete_where(Consignment, p.id == other)
            await session.save_changes()
        assert shared.dotnet("find", other) == {"loaded": "net 2", "found": ["net 2"]}


@pytest.mark.baseline(
    "CoreTests.Bug_4706_partitioned_table_idempotent_migration.reapply_over_existing_tenant_data_is_idempotent"
)
@pytest.mark.parametrize("setup", ["managed", "managed sender"])
async def test_tenants_that_are_managed(schemas: Schemas, setup: str) -> None:
    shared = Shared(schemas, setup)
    shared.dotnet("create", schema=schemas.theirs)
    await shared.store().storage.apply_all_configured_changes_to_database()
    for added in ("acme=acme", "globex=Warm,initech=Warm", "hooli=hooli"):
        shared.dotnet("add", schema=schemas.theirs, taken=added)
        await shared.store().storage.add_tenants(dict(pair.split("=") for pair in added.split(",")))

    ours, theirs = (
        schemas.describe(name) | {"tenants": schemas.describe(f"{name}_t"), "rows": registered(schemas, name)}
        for name in (schemas.ours, schemas.theirs)
    )
    assert ours == theirs
    shared.dotnet("assert")
    await shared.store(schemas.theirs).storage.assert_database_matches_configuration()

    async with shared.store() as store, store.lightweight_session(tenant="initech") as session:
        session.store(Consignment(label="python"))
        await session.save_changes()
        shared.dotnet("store", uuid4(), 1)
        shared.dotnet("remove", taken="hooli")
        shared.dotnet("erase", taken="globex")
        assert await session.query(Consignment).select(p.label).to_list() == ["python"]
        assert shared.dotnet("find")["found"] == ["net 1"]
        await store.storage.assert_database_matches_configuration()
    other = shared.store(schemas.theirs)
    await other.storage.remove_tenants(["hooli"])
    await other.clean.delete_all_tenant_data("globex")
    shared.dotnet("assert", schema=schemas.theirs)
    assert registered(schemas, schemas.theirs) == registered(schemas, schemas.ours)


def registered(schemas: Schemas, schema: str) -> list[Any]:
    with psycopg.connect(schemas.conninfo) as connection:
        return connection.execute(f'select * from "{schema}_t".mt_tenant_partitions order by 1'.encode()).fetchall()  # noqa: S608
