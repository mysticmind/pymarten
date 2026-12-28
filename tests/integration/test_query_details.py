"""Smaller scenarios of ``LinqTests`` and ``DocumentDbTests``: raw SQL, order, tags, and what documents can be."""

from collections.abc import AsyncIterator
from enum import IntEnum
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, ConfigDict, Field

from pymarten import (
    AutoCreate,
    ChangeSet,
    Concurrency,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Metadata,
    SessionListener,
    StoreOptions,
)
from tests.database import MartenDatabases
from tests.loose import each, fields


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    user_name: str
    first_name: str = ""


u = fields(User)
USERS = [User(user_name=name) for name in ("foo", "bar", "baz", "jack")]


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"queries_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


async def save(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


async def names(store: DocumentStore, *conditions: Any) -> list[str]:  # noqa: ANN401
    async with store.query_session() as session:
        found: list[str] = (
            await session.query(User).where(*conditions).order_by(u.user_name).select(u.user_name).to_list()
        )
        return found


SQL = "LinqTests.matches_sql_queries"


@pytest.mark.baseline(
    f"{SQL}.query_using_matches_sql",
    f"{SQL}.query_using_where_fragment",
    f"{SQL}.query_using_matches_json_path_with_parameters",
    f"{SQL}.query_using_matches_json_path_with_a_null_parameter",
    f"{SQL}.query_using_matches_json_path_with_a_non_string_parameter",
)
async def test_conditions_in_sql(store: DocumentStore) -> None:
    await save(store, *USERS)
    either = sa.text("d.data ->> 'UserName' = :one or d.data ->> 'UserName' = :two").bindparams(one="baz", two="jack")
    neither = sa.text("d.data ->> 'UserName' <> :one and d.data ->> 'UserName' <> :two")
    assert await names(store, either) == ["baz", "jack"]
    # What a condition contains stays together, whatever stands beside it.
    assert await names(store, u.user_name != "baz", either) == ["jack"]
    assert await names(store, u.user_name != "baz", neither.bindparams(one="foo", two="bar")) == ["jack"]
    parts = [sa.text("d.data ->> 'UserName' <> :one").bindparams(one="baz"), u.user_name != "jack"]
    assert await names(store, sa.and_(*parts)) == ["bar", "foo"]

    path = "d.data @? cast(:{} as jsonpath)"
    one = sa.text(path.format("first")).bindparams(first='$ ? (@.UserName == "baz")')
    assert await names(store, one) == ["baz"]
    two = sa.text(f"{path.format('first')} or {path.format('second')}").bindparams(
        first='$ ? (@.UserName == "baz")', second='$ ? (@.UserName == "foo")'
    )
    assert await names(store, two) == ["baz", "foo"]
    assert await names(store, sa.text(path.format("first")).bindparams(first=None)) == []
    assert await names(store, sa.text("length(d.data ->> 'UserName') > :size").bindparams(size=3)) == ["jack"]


EXPLICIT = "LinqTests.using_explicit_sql_in_select_clauses"


@pytest.mark.baseline(f"{EXPLICIT}.using_explicit_sql_in_transform", f"{EXPLICIT}.using_explicit_sql_to_scalar_value")
async def test_selecting_sql(store: DocumentStore) -> None:
    class Named(BaseModel):
        name: str

    await save(store, User(user_name="hank", first_name="Hank"), User(user_name="bill", first_name="Bill"))
    name = sa.literal_column("d.data ->> 'FirstName'", sa.Text)
    async with store.query_session() as session:
        hanks = session.query(User).where(u.first_name == "Hank")
        assert await hanks.select(name).to_list() == ["Hank"]
        assert await hanks.select_as(Named, name=name).to_list() == [Named(name="Hank")]


@pytest.mark.baseline("LinqTests.ordering_regressions.the_string_member_overload_is_still_an_ordering")
async def test_ordering_by_the_name_of_a_field(store: DocumentStore) -> None:
    await save(store, *USERS)
    async with store.query_session() as session:
        for name, expected in (("user_name", ["bar", "baz", "foo", "jack"]),):
            found = await session.query(User).order_by(getattr(u, name)).to_list()
            assert [user.user_name for user in found] == expected


class Color(IntEnum):
    RED = 1
    GREEN = 2
    BLUE = 3


class Tagged(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int
    tags: list[str] = []
    colors: list[Color] = []


TAGGED = [
    Tagged(number=1, tags=["a", "b"], colors=[Color.RED, Color.BLUE]),
    Tagged(number=2, tags=["b", "c"], colors=[Color.GREEN]),
    Tagged(number=3),
]
t = fields(Tagged)


@pytest.mark.baseline(
    "LinqTests.select_many_custom_store_regressions.select_many_select_distinct_long_count",
    "LinqTests.select_many_custom_store_regressions.select_the_integer_value_when_stored_as_integers",
)
async def test_elements_of_lists(store: DocumentStore) -> None:
    await save(store, *TAGGED)
    async with store.query_session() as session:
        tagged = session.query(Tagged)
        tag, color = each(t.tags), each(t.colors)
        assert sorted(await tagged.join(tag).select(tag).distinct().to_list()) == ["a", "b", "c"]
        assert await tagged.join(tag).select(tag).distinct().count() == 3
        found = await tagged.join(color).order_by(t.number).select(sa.cast(color, sa.Integer) * 10).to_list()
        assert sorted(found) == [10, 20, 30]


class Frozen(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: UUID = Field(default_factory=uuid4)
    name: str


class _Internal(BaseModel):
    id: UUID = Field(default_factory=uuid4)


@pytest.mark.baseline(
    "DocumentDbTests.document_inserts.can_insert_records",
    "DocumentDbTests.document_storage_shared_store_regressions.internal_document_types_round_trip",
)
async def test_frozen_and_private_documents(store: DocumentStore) -> None:
    frozen, internal = Frozen(name="x"), _Internal()
    await save(store, frozen, internal)
    async with store.query_session() as session:
        assert await session.query(Frozen).to_list() == [frozen]
        assert await session.load(_Internal, internal.id) == internal


class Deletable(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    deleted: Annotated[bool, Metadata.DELETED] = False


@pytest.mark.baseline(
    "DocumentDbTests.soft_deleted_metadata_attribute.fills_the_member_on_load",
    "DocumentDbTests.soft_deleted_metadata_attribute.maps_the_member_to_mt_deleted",
)
async def test_a_document_knows_that_it_is_deleted(store: DocumentStore) -> None:
    store.documents.register(Deletable, soft_deleted=True)
    gone, there = Deletable(), Deletable()
    async with store.lightweight_session() as session:
        session.store(gone, there)
        await session.save_changes()
        session.delete(Deletable, gone.id)
        await session.save_changes()
    async with store.query_session() as query:
        [found] = await query.query(Deletable).only_deleted().to_list()
        assert (found.id, found.deleted) == (gone.id, True)
        assert await query.query(Deletable).to_list() == [there]


@pytest.mark.baseline("DocumentDbTests.optimistic_concurrency_policy_samples.policy_with_a_revisioned_type")
def test_two_kinds_of_versions(store: DocumentStore) -> None:
    class Note(BaseModel):
        id: UUID
        version: int = 0

    with pytest.raises(ConfigurationError, match="version"):
        store.documents.register(Note, concurrency=Concurrency.OPTIMISTIC)


@pytest.mark.baseline(
    "DocumentDbTests.document_session_logs_SaveChanges.records_on_SaveChangesAsync",
)
async def test_a_listener_hears_of_a_save(store: DocumentStore) -> None:
    heard: list[tuple[DocumentSession, list[BaseModel]]] = []

    class Recording(SessionListener):
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            heard.append((session, list(changes.updated)))

    async with store.lightweight_session(listeners=[Recording()]) as session:
        session.store(USERS[0])
        await session.save_changes()
        assert heard == [(session, [USERS[0]])]
