"""Documents of several tenants in one table, also if that has partitions."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    BulkInsertMode,
    ConfigurationError,
    DocumentStore,
    HashPartitions,
    Int64,
    ListPartitions,
    Metadata,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases
from tests.loose import fields

RED, BLUE, GREEN = "Red", "Blue", "Green"


class Child(BaseModel):
    color: str = ""


class Target(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    text: str | None = None
    flag: bool = False
    children: list[Child] = []


class Numbered(BaseModel):
    id: int
    text: str = ""


class Large(BaseModel):
    id: Int64
    text: str = ""


class Named(BaseModel):
    id: str
    text: str = ""


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


t = fields(Target)


class Place:
    def __init__(self, store: DocumentStore, conninfo: str) -> None:
        self.store = store
        self.conninfo = conninfo

    def rows(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(sql.SQL("set search_path to {}").format(sql.Identifier(self.store.options.schema)))
            return [row if len(row) > 1 else row[0] for row in connection.execute(sql.SQL(query)).fetchall()]

    async def save(self, tenant: str, *documents: BaseModel) -> None:
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.store(*documents)
            await session.save_changes()


@pytest.fixture(params=["whole", "list", "hash"])
async def place(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[Place]:
    conninfo = marten_databases.empty()
    options = StoreOptions(schema=f"tenants_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    partitions = {
        "whole": None,
        # Any other tenant goes to the default partition.
        "list": ListPartitions(Metadata.TENANT_ID, {"red": RED, "cold": [BLUE, GREEN]}),
        "hash": HashPartitions(Metadata.TENANT_ID, ["one", "two", "three"]),
    }[request.param]
    async with DocumentStore(conninfo, options) as store:
        for model in (Target, Numbered, Large, Named):
            store.documents.register(model, tenancy=TenancyStyle.CONJOINED, partition_by=partitions)
        store.documents.register(User)
        await store.storage.apply_all_configured_changes_to_database()
        yield Place(store, conninfo)


def of_both(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(
        *(
            f"DocumentDbTests.{group}.{name}"
            for group in ("conjoined_multi_tenancy", "conjoined_multi_tenancy_with_partitioning")
            for name in names
        )
    )


@of_both(
    "cannot_load_json_by_id_across_tenants_async",
    "cannot_load_by_id_across_tenants_async",
    "cannot_load_by_many_id_across_tenants_async",
    "query_with_batch",
)
async def test_tenants_only_load_their_own(place: Place) -> None:
    reds, blues = ([Target(flag=number % 2 == 0) for number in range(4)] for _ in range(2))
    assert await place.store.bulk_insert(reds, tenant=RED) == 4
    await place.save(BLUE, *blues)
    for tenant, own, other in ((RED, reds, blues), (BLUE, blues, reds)):
        async with place.store.query_session(tenant=tenant) as session:
            assert await session.load(Target, own[0].id) == own[0]
            assert await session.load(Target, other[0].id) is None
            assert await session.load_json(Target, own[0].id) is not None
            assert await session.load_json(Target, other[0].id) is None
            assert not await session.check_exists(Target, other[0].id)
            found = await session.load_many(Target, [own[0].id, other[0].id, own[1].id, other[1].id])
            assert {each.id for each in found} == {own[0].id, own[1].id}
            one, none, flagged, some = await session.batch(
                session.load(Target, own[0].id),
                session.load(Target, other[0].id),
                session.query(Target).where(t.flag).to_list(),
                session.load_many(Target, [own[1].id, other[1].id]),
            )
            assert (one, none, some) == (own[0], None, [own[1]])
            assert {each.id for each in flagged} == {own[0].id, own[2].id}


@of_both(
    "composite_key_correctly_used_for_upsert_concurrency_check",
    "can_add_same_primary_key_to_multiple_tenant",
    "can_upsert_in_multi_tenancy",
    "will_not_cross_the_streams",
    "tenant_id_on_metadata_async",
)
async def test_tenants_can_have_the_same_id(place: Place) -> None:
    same = uuid4()
    for text in ("first", "second"):
        for tenant in (RED, BLUE, "123"):
            await place.save(tenant, Target(id=same, text=f"{tenant} {text}"))
    for tenant in (RED, BLUE, "123"):
        async with place.store.query_session(tenant=tenant) as session:
            found = await session.load(Target, same)
            assert found == Target(id=same, text=f"{tenant} second")
            metadata = await session.metadata_for(found)
            assert metadata is not None
            assert metadata.tenant_id == tenant
    assert place.rows("select count(*) from mt_doc_target") == [3]
    assert await place.store.storage.create_migration() is not None
    await place.store.storage.assert_database_matches_configuration()


@of_both(
    "can_bulk_insert_with_multi_tenancy_on",
    "bulk_insert_respects_tenancy",
    "query_within_all_tenants",
    "query_within_all_tenants_with_compound_where",
    "query_within_selected_tenants",
)
@pytest.mark.baseline(
    "DocumentDbTests.conjoined_multi_tenancy_with_partitioning.cannot_query_within_child_collections_across_tenants"
)
async def test_queries_for_some_tenants(place: Place) -> None:
    everything: dict[str, list[Target]] = {}
    for tenant, count in ((RED, 50), (GREEN, 75), (BLUE, 25)):
        everything[tenant] = [
            Target(
                flag=number % 3 != 0,
                text=None if number % 5 == 0 else str(number),
                children=[Child(color="shared"), Child(color=tenant)],
            )
            for number in range(count)
        ]
        assert await place.store.bulk_insert(everything[tenant], tenant=tenant) == count

    def expected(*tenants: str) -> list[UUID]:
        return sorted(d.id for tenant in tenants for d in everything[tenant] if d.flag and d.text is not None)

    query_of_all = t.flag & t.text.is_not(None)
    async with place.store.query_session(tenant=RED) as session:
        flagged = session.query(Target).where(query_of_all).order_by(t.id).select(t.id)
        assert await flagged.to_list() == expected(RED)
        assert await flagged.for_all_tenants().to_list() == expected(RED, GREEN, BLUE)
        assert await flagged.for_tenants(GREEN, RED).to_list() == expected(GREEN, RED)
        assert await flagged.for_tenants("nobody").to_list() == []
        # `or` does not get around the tenant.
        assert await session.query(Target).where(t.flag | ~t.flag).count() == 50
        for wanted, count in (("shared", 50), (RED, 50), (GREEN, 0)):
            has_color = t.children.any(lambda child, wanted=wanted: child.color == wanted)
            assert await session.query(Target).where(has_color).count() == count
    for mode, count in ((BulkInsertMode.IGNORE_DUPLICATES, 1), (BulkInsertMode.OVERWRITE_EXISTING, 51)):
        extra = [*everything[RED], Target()]
        assert await place.store.bulk_insert(extra, mode, tenant=RED) == count


@of_both("can_query_on_multi_tenanted_and_non_tenanted_documents")
async def test_some_types_belong_to_everybody(place: Place) -> None:
    await place.store.bulk_insert([Target() for _ in range(10)], tenant=GREEN)
    await place.store.bulk_insert([Target() for _ in range(11)], tenant=RED)
    await place.store.bulk_insert([User(name="Frank"), User(name="Bill")])
    await place.store.bulk_insert([Named(id="one"), Named(id="two")], tenant=DEFAULT_TENANT)
    async with (
        place.store.query_session(tenant=GREEN) as green,
        place.store.query_session(tenant=DEFAULT_TENANT) as nobody,
    ):
        for session, own, named in ((green, 10, 0), (nobody, 0, 2)):
            assert await session.query(User).count() == 2
            assert await session.query(Target).count() == own
            assert await session.query(Named).count() == named
            assert await session.query(Named).for_tenants(DEFAULT_TENANT).count() == 2
            assert await session.query(Target).for_tenants(RED).count() == 11
            assert await session.query(Target).for_tenants(GREEN).count() == 10


@of_both(
    "can_delete_a_document_by_tenant",
    "can_delete_a_document_by_id_and_tenant_Guid",
    "can_delete_a_document_by_id_and_tenant_int",
    "can_delete_a_document_by_id_and_tenant_long",
    "can_delete_a_document_by_id_and_tenant_string",
)
@pytest.mark.baseline("DocumentDbTests.conjoined_multi_tenancy_with_partitioning.write_to_tenant")
@pytest.mark.parametrize(
    "document",
    [Target(), Numbered(id=5), Large(id=2**40), Named(id="a 'quoted' id")],
    ids=lambda d: type(d).__name__,
)
@pytest.mark.parametrize("by_id", [True, False])
async def test_deleting_for_another_tenant(place: Place, document: Any, *, by_id: bool) -> None:  # noqa: ANN401
    model = type(document)
    async with place.store.lightweight_session(tenant=DEFAULT_TENANT) as session:
        for tenant in (RED, BLUE):
            session.for_tenant(tenant).store(document)
        await session.save_changes()
    async with place.store.lightweight_session(tenant=DEFAULT_TENANT) as session:
        blue = session.for_tenant(BLUE)
        if by_id:
            blue.delete(model, document.id)
        else:
            blue.delete(document)
        session.delete(model, document.id)  # that of nobody, which is not there
        await session.save_changes()
    async with place.store.query_session(tenant=RED) as session:
        assert await session.load(model, document.id) == document
        assert await session.for_tenant(BLUE).load(model, document.id) is None


async def test_a_tenant_has_to_be_named(place: Place) -> None:
    """In .NET, what is stored without a tenant belongs to the default one, where it is easily overlooked."""
    async with place.store.lightweight_session() as session:
        session.store(User())
        await session.save_changes()
        session.store(Target())
        with pytest.raises(ConfigurationError, match="needs a tenant"):
            await session.save_changes()
    async with place.store.lightweight_session(tenant=DEFAULT_TENANT) as session:
        session.store(Target())
        await session.save_changes()
        assert await session.query(Target).count() == 1


@pytest.mark.baseline("DocumentDbTests.conjoined_multi_tenancy.delete_all_data_for_a_tenant")
async def test_deleting_a_tenant(place: Place) -> None:
    for tenant in (RED, BLUE):
        await place.save(tenant, Target(), Numbered(id=1), Named(id="n"))
    await place.save(RED, User())
    await place.store.clean.delete_all_tenant_data(RED)
    async with place.store.query_session(tenant=RED) as session:
        for model in (Target, Numbered, Named):
            assert not await session.query(model).exists()
            assert await session.query(model).for_tenants(BLUE).count() == 1
        assert await session.query(User).count() == 1


@of_both("document_type_decorated_with_attribute", "use_fluent_interface")
@pytest.mark.baseline(
    "DocumentDbTests.conjoined_multi_tenancy_with_partitioning.primary_key_is_ordered_by_id_then_tenant_id"
)
async def test_the_tables(place: Place) -> None:
    keys = dict(
        place.rows(
            "select conrelid::regclass::text, pg_get_constraintdef(oid) from pg_constraint where contype = 'p'"
            " and conrelid = any(array['mt_doc_target', 'mt_doc_user']::regclass[])"
        )
    )
    assert keys == {"mt_doc_target": "PRIMARY KEY (tenant_id, id)", "mt_doc_user": "PRIMARY KEY (id)"}
