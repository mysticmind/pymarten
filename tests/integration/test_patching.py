"""Patches together with other features: names of fields, duplicated columns, projections, metadata, and tenants."""

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from typing import Annotated, Literal
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    EventProjection,
    Metadata,
    Patch,
    ProjectionLifecycle,
    StoreOptions,
    TenancyStyle,
    projects,
)
from tests.database import MartenDatabases
from tests.loose import fields

REGRESSIONS = "PatchingTests.patching_regressions"
DUPLICATED = "PatchingTests.Bug_5295_patch_updates_duplicated_columns"
API = "PatchingTests.patching_api"


class Dog(BaseModel):
    kind: Literal["dog"] = "dog"
    name: str


class Cat(BaseModel):
    kind: Literal["cat"] = "cat"
    lives: int = 9


type Pet = Annotated[Dog | Cat, Field(discriminator="kind")]


class Room(BaseModel):
    color: str = "white"
    size: int = 1
    size_unit: str = "m"


class House(BaseModel):
    id: int
    street: str = Field(default="", alias="roadName", serialization_alias="roadName")
    size: int = 0
    size_unit: str = "m"
    number: int | None = None
    names: list[str] = []
    pets: list[Pet] = []
    rooms: list[Room] = []
    hall: Room = Field(default_factory=Room)
    counts: dict[str, int] = {}

    model_config = {"populate_by_name": True}


h = fields(House)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
def options() -> StoreOptions:
    return StoreOptions(schema=f"patching_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)


@pytest.fixture
async def store(conninfo: str, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(House, duplicated=["street", "size", "hall.color", "hall.size"])
        yield store


async def save(store: DocumentStore, *houses: House) -> None:
    async with store.lightweight_session() as session:
        session.store(*houses)
        await session.save_changes()


async def load(store: DocumentStore, house: int = 1) -> House:
    async with store.query_session() as session:
        found = await session.load(House, house)
        assert found is not None
        return found


@pytest.mark.baseline(
    f"{REGRESSIONS}.set_on_an_aliased_member_under_system_text_json",
    f"{REGRESSIONS}.set_on_a_nested_aliased_member",
    f"{REGRESSIONS}.increment_and_append_also_resolve_the_alias",
    f"{REGRESSIONS}.a_dictionary_key_is_still_used_verbatim",
    f"{REGRESSIONS}.can_support_typenamehandling",
    "PatchingTests.PatchExpressionTests.can_append_with_sub_types_in_collection",
    "PatchingTests.PatchExpressionTests.can_append_if_not_exists_with_sub_types_in_collection",
    "PatchingTests.PatchExpressionTests.can_insert_if_not_exists_with_sub_types_in_collection",
    "PatchingTests.PatchExpressionTests.can_patch_nullable_field",
)
async def test_names_and_types(store: DocumentStore, conninfo: str, options: StoreOptions) -> None:
    await save(store, House(id=1, roadName="old", counts={"snake_case": 1}))
    async with store.lightweight_session() as session:
        patch = session.patch(House, 1).set(h.street, "new").set(h.number, 5)
        patch.append(h.pets, Dog(name="Rex")).append_if_not_exists(h.pets, Dog(name="Rex"))
        patch.insert_if_not_exists(h.pets, Cat(), 0).increment(h.counts["snake_case"], 2)
        await session.save_changes()
        found = await session.load(House, 1)
        assert found is not None
        assert (found.street, found.number, found.counts) == ("new", 5, {"snake_case": 3})
        assert found.pets == [Cat(), Dog(name="Rex")]
        session.patch(House, 1).set(h.number, None)
        await session.save_changes()
    assert (await load(store)).number is None
    async with store.lightweight_session() as session:
        # The function of .NET would lose the document here.
        session.patch(House, 1).set(h.street, "kept").increment(h.number, 2).increment(h.size)
        await session.save_changes()
    house = await load(store)
    assert (house.street, house.number, house.size) == ("kept", 2, 1)
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        [row] = await (await connection.execute(t"select data from {options.schema:i}.mt_doc_house")).fetchall()
        assert row[0]["roadName"] == "kept"
        assert not {"Street", "street", "Number.Value"} & row[0].keys()


@pytest.mark.baseline(
    f"{DUPLICATED}.the_straightforward_case_already_worked",
    f"{DUPLICATED}.an_aliased_member_is_matched_by_its_serialized_name",
    f"{DUPLICATED}.patching_a_parent_refreshes_a_deeper_duplicated_column",
    f"{DUPLICATED}.the_destination_of_a_duplicate_operation_is_refreshed",
    f"{DUPLICATED}.a_prefix_neighbour_is_not_confused_for_the_duplicated_member",
    f"{API}.bug_611_duplicate_field_is_updated_by_set_operation",
    f"{API}.bug_611_duplicate_field_is_updated_by_set_operation_with_multiple_duplicates_smoke_test",
    f"{API}.duplicated_fields_only_update_when_source_is_modified",
    f"{API}.duplicated_fields_only_update_when_nested_source_is_modified",
)
async def test_duplicated_columns(store: DocumentStore, conninfo: str, options: StoreOptions) -> None:
    async def columns() -> tuple[object, ...]:
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            query = t"select street, size, hall_color, hall_size from {options.schema:i}.mt_doc_house"
            [row] = await (await connection.execute(query)).fetchall()
            return tuple(row)

    await save(store, House(id=1, roadName="old", size=3))
    async with store.lightweight_session() as session:
        changes: list[tuple[Callable[[Patch[House]], object], tuple[object, ...]]] = [
            (lambda p: p.set(h.street, "new"), ("new", 3, "white", 1)),
            (lambda p: p.set(h.hall, Room(color="red", size=2)), ("new", 3, "red", 2)),
            (lambda p: p.duplicate(h.size, h.hall.size), ("new", 3, "red", 3)),
            (lambda p: p.set(h.size_unit, "ft").set(h.hall.size_unit, "ft"), ("new", 3, "red", 3)),
            (lambda p: p.set(h.street, "a").increment(h.size).set(h.hall.color, "b"), ("a", 4, "b", 3)),
        ]
        for change, expected in changes:
            change(session.patch(House, 1))
            await session.save_changes()
            assert await columns() == expected


@pytest.mark.baseline(
    f"{REGRESSIONS}.work_correctly",
    f"{REGRESSIONS}.can_support_parallel_processing",
    f"{REGRESSIONS}.should_stick_the_patch_doc_function_in_the_right_schema",
    "PatchingTests.PatchExpressionTests.save_large_bundle_of_operations",
)
async def test_many_patches(store: DocumentStore) -> None:
    await save(store, *(House(id=n, rooms=[Room(color="blue" if n % 2 else "red")]) for n in range(1, 21)))

    async def patch(house: int) -> None:
        async with store.lightweight_session() as session:
            for name in ("a", "b", "c"):
                session.patch(House, house).append(h.names, name)
                session.patch(House, 1).increment(h.size)
            await session.save_changes()

    await asyncio.gather(*(patch(n) for n in range(1, 21)))
    assert (await load(store)).size == 60
    async with store.lightweight_session() as session:
        assert all(house.names == ["a", "b", "c"] for house in await session.query(House).to_list())
        session.patch_where(House, h.rooms.any(lambda room: room.color == "blue")).set(h.number, 7)
        await session.save_changes()
        found = await session.query(House).where(h.number == 7).select(h.id).order_by(h.id).to_list()
        assert found == list(range(1, 21, 2))
        for _ in range(300):
            session.patch(House, 2).increment(h.size)
        await session.save_changes()
    assert (await load(store, 2)).size == 300


@pytest.mark.baseline(f"{REGRESSIONS}.patch_stamps_last_modified_with_the_actual_instant")
@pytest.mark.parametrize("zone", ["Europe/Berlin", "America/Chicago"])
async def test_time_zones(conninfo: str, options: StoreOptions, zone: str) -> None:
    async with DocumentStore(make_conninfo(conninfo, options=f"-c timezone={zone}"), options) as store:
        await save(store, House(id=1))
        async with store.lightweight_session() as session:
            before = await session.metadata_for(House(id=1))
            session.patch(House, 1).increment(h.size)
            await session.save_changes()
            after = await session.metadata_for(House(id=1))
            assert before is not None
            assert after is not None
            assert before.last_modified is not None
            assert after.last_modified is not None
            assert timedelta(0) < after.last_modified - before.last_modified < timedelta(minutes=1)


class Ticket(BaseModel):
    id: UUID
    title: str
    tenant: Annotated[str | None, Metadata.TENANT_ID] = None
    changed_by: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None
    request: Annotated[str | None, Metadata.CORRELATION_ID] = None


@pytest.mark.baseline(
    f"{REGRESSIONS}.can_use_patch_with_revision",
    "PatchingTests.multi_tenancy.patching_respects_tenancy_too",
    "PatchingTests.multi_tenancy.patching_respects_tenancy_too_2",
    "PatchingTests.patching_with_altered_metadata_columns.write_and_read_metadata_from_patch",
)
async def test_tenants_revisions_and_metadata(conninfo: str, options: StoreOptions) -> None:
    t = fields(Ticket)
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(
            Ticket,
            duplicated=["title"],
            tenancy=TenancyStyle.CONJOINED,
            soft_deleted=True,
            concurrency=Concurrency.REVISIONS,
        )
        ticket = Ticket(id=uuid4(), title="old")
        for tenant in ("a", "b"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(ticket.model_copy())
                await session.save_changes()

        async def state(tenant: str) -> tuple[object, ...]:
            async with store.query_session(tenant=tenant) as session:
                found = await session.load(Ticket, ticket.id)
                assert found is not None
                metadata = await session.metadata_for(found)
                assert metadata is not None
                return found.title, metadata.version, found.changed_by, found.request

        async with store.lightweight_session(tenant="a") as session:
            session.metadata.last_modified_by, session.metadata.correlation_id = "Ann", "request 1"
            session.patch(Ticket, ticket.id).set(t.title, "by id")
            await session.save_changes()
        assert await state("a") == ("by id", 2, "Ann", "request 1")
        assert (await state("b"))[:2] == ("old", 1)
        async with store.lightweight_session(tenant="a") as session:
            session.patch_where(Ticket, t.id == ticket.id, tenants=None).set(t.title, "in all")
            await session.save_changes()
        assert (await state("a"))[:2] == ("in all", 3)
        assert (await state("b"))[:2] == ("in all", 2)

        async def titled(title: str) -> list[str]:
            async with store.query_session(tenant="a") as session:
                found = await session.query(Ticket).for_all_tenants().where(t.title == title).to_list()
                return [str(ticket.tenant) for ticket in found]

        # The columns have changed as well.
        assert sorted(await titled("in all")) == ["a", "b"]
        async with store.lightweight_session(tenant="a") as session:
            session.delete_where(Ticket, t.title == "in all", tenants=["b"])
            await session.save_changes()
            assert await titled("in all") == ["a"]
            session.delete_where(Ticket, t.title == "in all")
            session.undo_delete_where(Ticket, t.title == "in all", tenants=None)
            await session.save_changes()
            assert sorted(await titled("in all")) == ["a", "b"]
            session.hard_delete_where(Ticket, t.title == "in all", tenants=("b", "c"))
            await session.save_changes()
            assert await titled("in all") == ["a"]


class Moved(BaseModel):
    house: int
    street: str


class Moves(EventProjection):
    @projects
    def move(self, event: Moved, session: DocumentSession) -> None:
        session.patch(House, event.house).set(h.street, event.street).increment(h.size)


@pytest.mark.baseline(
    f"{API}.patch_inside_inline_projection_does_not_error_during_savechanges",
    "DaemonTests.using_patches_in_async_mode.do_some_patching",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_projections(conninfo: str, options: StoreOptions, lifecycle: ProjectionLifecycle) -> None:
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(House, duplicated=["size"])
        store.projections.add(Moves(), lifecycle)
        await save(store, House(id=1), House(id=2))
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Moved(house=1, street="a"), Moved(house=2, street="b"))
            session.events.append(uuid4(), Moved(house=1, street="c"))
            await session.save_changes()
        if lifecycle is ProjectionLifecycle.ASYNC:
            async with store.projection_daemon() as daemon:
                await daemon.catch_up()
        assert [(await load(store, n)).street for n in (1, 2)] == ["c", "b"]
        async with store.query_session() as session:
            assert await session.query(House).where(h.size == 2).select(h.id).to_list() == [1]


class Node(BaseModel):
    text: str = ""
    count: int = 0
    inner: Node | None = None


class Tree(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    names: list[str] = ["red", "dun", "blue", "dun"]
    maybe: list[str] | None = None
    root: Node = Node(inner=Node(inner=Node(text="deep")))


@pytest.mark.baseline(
    *(
        f"{API}.remove_{name}"
        for name in (
            "by_predicate_with_an_explicit_remove_first_takes_only_the_first_primitive_match",
            "by_predicate_with_remove_all_takes_every_primitive_match",
            "first_by_predicate_with_no_match_leaves_the_collection_unchanged",
        )
    ),
    f"{API}.throw_exception_if_a_method_call_is_used_for_remove_complex_element_by_predicate",
    f"{API}.insert_into_a_null_member_creates_the_array",
    f"{API}.insert_if_not_exists_into_an_absent_member_creates_the_array",
    f"{API}.delete_property_from_many_documents",
    f"{API}.able_to_chain_patch_operations",
    "PatchingTests.PatchExpressionTests.builds_patch_for_set_3_deep",
    "PatchingTests.PatchExpressionTests.rename_3_deep",
    "PatchingTests.PatchExpressionTests.duplicate_property_no_target",
    "PatchingTests.PatchExpressionTests.Patch_And_Load_Should_Return_Non_Stale_Result",
)
async def test_lists_of_plain_values_and_deep_fields(store: DocumentStore) -> None:
    t, tree = fields(Tree), Tree()
    deep = t.root.inner.inner

    async def patched(change: Callable[[Patch[Tree]], object]) -> Tree:
        async with store.lightweight_session() as session:
            # The document is stored first, in the same save.
            session.store(tree)
            change(session.patch(Tree, tree.id))
            await session.save_changes()
            found = await session.load(Tree, tree.id)
            assert found == await session.query(Tree).where(t.id == tree.id).one()
            return found

    assert (await patched(lambda p: p.remove_where(t.names, lambda name: name == "dun"))).names == [
        "red",
        "blue",
        "dun",
    ]
    every = await patched(lambda p: p.remove_where(t.names, lambda name: (name == "dun") | (name == "red"), every=True))
    assert every.names == ["blue"]
    assert (await patched(lambda p: p.remove_where(t.names, lambda name: name == "gray"))).names == tree.names
    assert (await patched(lambda p: p.insert(t.maybe, "first", 0))).maybe == ["first"]
    assert (await patched(lambda p: p.delete("Maybe").insert_if_not_exists(t.maybe, "first", 0))).maybe == ["first"]
    changed = await patched(lambda p: p.set(deep.text, "new").increment(deep.count, 3).append(t.names, "last"))
    assert changed.root.inner is not None
    assert changed.root.inner.inner == Node(text="new", count=3)
    assert changed.names[-1] == "last"
    renamed = await patched(lambda p: p.set("Root.Inner.Inner.Old", "from before").rename("Old", deep.text))
    assert renamed.root.inner is not None
    assert renamed.root.inner.inner == Node(text="from before")

    async with store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="at least one field"):
            session.patch(Tree, tree.id).duplicate(t.names)
        with pytest.raises(ConfigurationError):
            session.patch(Tree, tree.id).remove_where(t.names, lambda name: name.op("~")("d"))
        session.eject_all_pending_changes()
        session.store(*(Tree() for _ in range(15)))
        await session.save_changes()
        session.patch_where(Tree, t.names != None).delete("Names")  # noqa: E711
        await session.save_changes()
        assert await session.query(Tree).where(t.names == None).count() == 16  # noqa: E711
