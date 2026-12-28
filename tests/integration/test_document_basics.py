"""What holds for documents of every kind of id, in every kind of session, and for classes that share a table."""

import json
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import date, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentSession,
    DocumentStore,
    Int64,
    StoreOptions,
    fields,
)
from tests.database import MartenDatabases

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class Day(RootModel[date]):
    model_config = {"frozen": True}


class ByGuid(BaseModel):
    id: UUID | None = None
    name: str = ""


class ByInt(BaseModel):
    id: int = 0
    name: str = ""


class ByLong(BaseModel):
    id: Int64 = 0
    name: str = ""


class ByString(BaseModel):
    id: str = ""
    name: str = ""


class ByDate(BaseModel):
    id: date | None = None
    name: str = ""


class ByDay(BaseModel):
    id: Day
    name: str = ""


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    first_name: str = ""
    user_name: str = ""


class Admin(User):
    region: str = ""


class SuperUser(User):
    pass


class Owner(Admin):
    pass


class Issue(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    title: str = ""
    user_id: UUID | None = None


MONDAY = date(2026, 12, 21)
KINDS: list[tuple[type[Any], list[Any], Any]] = [
    (ByGuid, [UUID(int=number) for number in range(1, 6)], UUID(int=99)),
    (ByInt, [1, 2, 3, 4, 5], 99),
    (ByLong, [2**40 + number for number in range(5)], 99),
    (ByString, ["A", "b@server.com", "C d", "é", "5"], "nope"),
    (ByDate, [MONDAY + timedelta(number) for number in range(5)], MONDAY - timedelta(1)),
    (ByDay, [Day(MONDAY + timedelta(number)) for number in range(5)], Day(MONDAY - timedelta(1))),
]
SESSIONS = ["lightweight_session", "identity_session", "dirty_tracked_session"]

type Opener = Callable[[], AbstractAsyncContextManager[DocumentSession]]


@pytest.fixture
def store(marten_databases: MartenDatabases) -> DocumentStore:
    options = StoreOptions(schema=f"basics_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(User, subclasses=[Admin, SuperUser, Owner])
    return store


def opener(store: DocumentStore, name: str) -> Opener:
    found: Opener = getattr(store, name)
    return found


@marks("using_int_identity", "persist_and_load", "persist_and_delete", "load_by_array_of_ids")
@marks("using_long_identity", "persist_and_load", "persist_and_delete", "load_by_array_of_ids")
@marks(
    "using_string_identity", "persist_and_load", "persist_and_load_async", "persist_and_delete", "load_by_array_of_ids"
)
@marks(
    "date_only_ids",
    "load_many_by_day",
    "bulk_insert_days",
    "linq_on_a_day_id",
    "a_strong_typed_day_id_round_trips_and_queries",
    "batched_load_by_day",
)
@marks(
    "check_document_exists",
    *(f"check_exists_by_{kind}_id_{end}" for kind in ("guid", "int", "long", "string") for end in ("hit", "miss")),
)
@marks(
    "check_document_exists_in_batch",
    *(f"check_exists_in_batch_by_{kind}_id" for kind in ("guid", "int", "long", "string")),
)
@marks("streaming_json_results", "stream_by_long_id_hit", "stream_by_string_id_hit", "stream_by_Guid_id_hit")
@marks("storing_documents", "try_to_load_a_document_that_does_not_exist", "load_by_id_array", "load_by_id_array_async")
@pytest.mark.parametrize("session_type", SESSIONS)
@pytest.mark.parametrize(("model", "ids", "missing"), KINDS)
async def test_kinds_of_ids(
    store: DocumentStore, model: type[Any], ids: list[Any], missing: UUID | str | int | date | Day, session_type: str
) -> None:
    m = fields(model)
    documents = [model(id=each, name=f"document {number}") for number, each in enumerate(ids)]
    async with store:
        await store.bulk_insert(documents[:2])
        async with opener(store, session_type)() as session:
            session.store(*documents[2:])
            await session.save_changes()
        async with opener(store, session_type)() as session:
            assert await session.load(model, ids[0]) == documents[0]
            assert await session.load(model, missing) is None
            found = await session.load_many(model, [ids[1], ids[3], missing])
            assert sorted(found, key=documents.index) == [documents[1], documents[3]]
            assert await session.check_exists(model, ids[4])
            assert not await session.check_exists(model, missing)
            together = await session.batch(
                session.load(model, ids[2]), session.check_exists(model, ids[2]), session.check_exists(model, missing)
            )
            assert together == (documents[2], True, False)
            text = await session.load_json(model, ids[2])
            assert text is not None
            assert json.loads(text)["Name"] == "document 2"
            assert await session.load_json(model, missing) is None
            assert await session.query(model).where(m.id == ids[3]).one() == documents[3]
            some = await session.query(model).where(m.id.in_([ids[0], ids[4]])).order_by(m.name).to_list()
            assert some == [documents[0], documents[4]]
            if model is not ByString:
                assert await session.query(model).where(m.id > ids[2]).order_by(m.id).select(m.id).to_list() == ids[3:]
            session.delete(model, ids[0])
            session.delete(documents[1])
            await session.save_changes()
            assert [await session.load(model, each) for each in ids[:2]] == [None, None]
            assert await session.query(model).count() == 3


@marks("using_int_identity", "auto_assign_id_for_0_id")
@marks("using_long_identity", "auto_assign_id_for_0_id")
@marks(
    "using_string_identity", "throws_exception_if_trying_to_save_null_id", "throws_exception_if_trying_to_save_empty_id"
)
@marks("date_only_ids", "a_day_is_never_generated")
async def test_ids_that_are_not_set(store: DocumentStore) -> None:
    async with store, store.lightweight_session() as session:
        for model in (ByInt, ByLong):
            numbered = [model(), model(), model()]
            session.store(*numbered)
            await session.save_changes()
            assert len({document.id for document in numbered}) == 3
            assert all(document.id > 0 for document in numbered)
        guid = ByGuid()
        session.store(guid)
        assert guid.id is not None
        for refused in (ByString(), ByString.model_construct(id=None), ByDate()):
            with pytest.raises(ConfigurationError, match="needs an id"):
                session.store(refused)


@marks(
    "storing_documents",
    "store_a_document",
    "store_and_update_a_document_then_document_should_not_be_updated",
    "store_and_update_a_document_in_same_session_then_document_should_not_be_updated",
    "store_reload_and_update_a_document_in_same_session_then_document_should_not_be_updated",
    "persist_and_reload_a_document",
    "persist_and_reload_a_document_async",
)
@pytest.mark.parametrize("session_type", ["lightweight_session", "identity_session"])
async def test_only_what_is_stored_is_saved(store: DocumentStore, session_type: str) -> None:
    issue = Issue(title="old")
    async with store, opener(store, session_type)() as session:
        session.store(issue)
        await session.save_changes()
        for load in (True, False):
            changed = await session.load(Issue, issue.id) if load else issue
            assert changed is not None
            changed.title = "new"
            await session.save_changes()
            async with store.query_session() as reader:
                loaded = await reader.load(Issue, issue.id)
                assert loaded is not None
                assert loaded is not issue
                assert loaded.title == "old"


@marks("document_inserts", "can_insert_a_mixed_bag_of_documents", "insert_sad_path")
@marks("deleting_multiple_documents", "multiple_documents", "delete_multiple_types_of_documents_with_delete_objects")
@marks(
    "delete_a_single_document",
    "persist_and_delete_a_document_by_entity",
    "persist_and_delete_a_document_by_id",
    "persist_and_delete_by_id_documents_with_the_same_id",
)
@pytest.mark.parametrize("session_type", SESSIONS)
async def test_several_types_at_once(store: DocumentStore, session_type: str) -> None:
    same = uuid4()
    user, issue, guid = User(id=same, first_name="Ann"), Issue(id=same, title="TV"), ByGuid(name="one")
    others = [ByGuid(name="two"), Issue(title="Coffee")]
    async with store:
        async with opener(store, session_type)() as session:
            session.insert(user, issue, guid, *others)
            await session.save_changes()
        async with opener(store, session_type)() as session:
            session.insert(Issue(id=same))
            with pytest.raises(DocumentAlreadyExistsError):
                await session.save_changes()
        async with opener(store, session_type)() as session:
            user.first_name = "Max"
            session.store(user)
            session.delete(issue)
            session.delete(guid)
            await session.save_changes()
            assert await session.load(User, same) == user
            assert await session.load(Issue, same) is None
            assert await session.query(ByGuid).to_list() == others[:1]
            assert await session.query(Issue).to_list() == others[1:]


@marks(
    "updating_by_batch",
    "can_make_updates_with_more_than_one_batch",
    "can_make_updates_with_more_than_one_batch_async",
    "can_delete_and_make_updates_with_more_than_one_batch_GH_987",
    "can_delete_and_make_updates_with_more_than_one_batch_async",
)
@marks(
    "delete_many_documents_by_query",
    "can_delete_by_query",
    "can_delete_by_query_with_complex_where_clauses",
    "in_a_mix_with_other_commands",
    "can_delete_by_query_multiple",
)
async def test_deleting_by_query_among_other_changes(store: DocumentStore) -> None:
    i, g = fields(Issue), fields(ByGuid)
    async with store, store.lightweight_session() as session:
        session.store(*(Issue(title=f"old {number % 2}") for number in range(700)), ByGuid(name="x"), ByGuid(name="y"))
        await session.save_changes()
        session.delete_where(Issue, i.title == "old 1", i.id != UUID(int=0))
        session.delete_where(ByGuid, g.name == "x")
        session.store(User(), User())
        await session.save_changes()
        assert await session.query(Issue).count() == 350
        assert await session.query(ByGuid).select(g.name).to_list() == ["y"]
        assert await session.query(User).count() == 2
        session.delete_where(Issue, i.id != UUID(int=0))
        session.store(*(Issue(title="new") for _ in range(700)))
        await session.save_changes()
        assert await session.query(Issue).select(i.title).distinct().to_list() == ["new"]
        assert await session.query(Issue).count() == 700


ANN, BEA, CAT, DAN, EVE = (
    Admin(first_name="Ann", user_name="A1", region="north"),
    SuperUser(first_name="Bea", user_name="A2"),
    Owner(first_name="Cat", user_name="B1", region="south"),
    User(first_name="Dan", user_name="A3"),
    SuperUser(first_name="Eve", user_name="B2"),
)
EVERYONE: list[User] = [ANN, BEA, CAT, DAN, EVE]


@marks(
    "query_through_mixed_population_Tests",
    "identity_map_usage_from_select",
    "load_by_id_keys_from_base_class_clean",
    "load_by_id_keys_from_base_class_resolved_from_identity_map",
    "load_by_id_keys_from_base_class_resolved_from_identity_map_async",
    "load_by_id_with_mixed_results_fresh",
    "load_by_id_with_mixed_results_fresh_async",
    "load_by_id_with_mixed_results_from_identity_map",
    "load_by_id_with_mixed_results_from_identity_map_async",
    "query_against_all_with_no_where",
    "query_against_all_with_where_clause",
    "query_for_only_a_subclass_with_no_where_clause",
    "query_for_only_a_subclass_with_where_clause",
)
@marks(
    "persist_and_load_for_hierarchy_Tests",
    "persist_and_delete_subclass",
    "persist_and_delete_subclass_2",
    "persist_and_delete_top",
    "persist_and_delete_top_2",
    "persist_and_load_subclass",
    "persist_and_load_subclass_async",
    "persist_and_load_top_level",
)
@pytest.mark.parametrize("session_type", SESSIONS)
async def test_classes_that_share_a_table(store: DocumentStore, session_type: str) -> None:
    u, a = fields(User), fields(Admin)
    keeps = session_type != "lightweight_session"

    async with store, opener(store, session_type)() as session:

        def check(found: list[User], expected: list[User]) -> None:
            assert found == expected
            assert [type(each) for each in found] == [type(each) for each in expected]
            assert all((one is other) is keeps for one, other in zip(found, expected, strict=True))

        session.store(*EVERYONE)
        await session.save_changes()
        everyone = session.query(User).order_by(u.first_name)
        check(await everyone.to_list(), EVERYONE)
        check(await everyone.where(u.user_name.startswith("A")).to_list(), [ANN, BEA, DAN])
        check([*await session.query(Admin).order_by(a.first_name).to_list()], [ANN, CAT])
        check([await session.query(Admin).where(a.region == "south").one()], [CAT])
        by_name = sorted(await session.load_many(User, [DAN.id, ANN.id, BEA.id]), key=lambda each: each.first_name)
        check(by_name, [ANN, BEA, DAN])
        check([*sorted(await session.load_many(Admin, [ANN.id, CAT.id]), key=lambda each: each.first_name)], [ANN, CAT])
        for model in (User, Admin):
            loaded = await session.load(model, ANN.id)
            assert loaded is not None
            check([loaded], [ANN])
        session.delete(ANN)
        session.delete(Admin, CAT.id)
        session.delete(User, DAN.id)
        session.delete(User, EVE.id)
        await session.save_changes()
        for each in (ANN, CAT, DAN, EVE):
            assert await session.load(User, each.id) is None
        assert await session.load(Admin, ANN.id) is None
        check(await everyone.to_list(), [BEA])


@marks("query_through_mixed_population_Tests", "clean_by_subclass_only_deletes_the_one_subclass")
async def test_cleaning_one_class(store: DocumentStore) -> None:
    u = fields(User)

    async def names() -> str:
        async with store.query_session() as session:
            return "".join(
                name[0] for name in await session.query(User).order_by(u.first_name).select(u.first_name).to_list()
            )

    async def fill() -> None:
        await store.clean.delete_all_documents()
        async with store.lightweight_session() as session:
            session.store(*EVERYONE, Issue())
            await session.save_changes()

    async with store:
        clean = store.clean
        await clean.delete_documents(Admin)  # Nothing is there yet.
        await fill()
        await clean.delete_documents(Owner)
        assert await names() == "ABDE"
        await clean.delete_documents(Admin)
        assert await names() == "BDE"
        await fill()
        await clean.delete_documents(Admin)
        assert await names() == "BDE"
        await clean.delete_documents(SuperUser, User)
        assert await names() == ""
        await fill()
        await clean.delete_documents_except(Admin)
        assert await names() == "AC"
        await fill()
        await clean.delete_documents_except(Owner, SuperUser)
        assert await names() == "BCE"
        await clean.delete_documents_except(SuperUser, User)
        assert await names() == "BCE"
        async with store.query_session() as session:
            assert await session.query(Issue).count() == 0


@marks("Bug_964_optimistic_concurrency_with_subclass", "should_not_throw_a_ConcurrencyException")
async def test_versions_of_a_subclass(store: DocumentStore) -> None:
    class Shape(BaseModel):
        id: UUID = Field(default_factory=uuid4)
        size: int = 0

    class Circle(Shape):
        pass

    store.documents.register(Shape, subclasses=[Circle], concurrency=Concurrency.OPTIMISTIC)
    circle = Circle()
    async with store:
        for size in range(3):
            async with store.lightweight_session() as session:
                loaded = await session.load(Shape if size % 2 else Circle, circle.id) or circle
                loaded.size = size
                session.store(loaded)
                await session.save_changes()
        async with store.query_session() as reader:
            found = await reader.load(Circle, circle.id)
            assert found is not None
            assert found.size == 2
