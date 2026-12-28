"""``StressTests`` about transactions of the caller, serializable sessions, and the order of statements."""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import IsolationLevel, sql
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    EventProjection,
    ProjectionLifecycle,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    projects,
)
from tests.database import MartenDatabases


class Account(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    amount: int = 100


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"order_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store:
        yield store


async def count(store: DocumentStore) -> int:
    async with store.query_session() as session:
        return await session.query(Account).count()


@pytest.mark.baseline(
    "StressTests.ability_to_use_an_existing_connection_and_transaction"
    ".pass_in_current_connection_and_transaction_with_externally_controlled_tx_boundaries_async"
)
async def test_the_caller_ends_the_transaction(store: DocumentStore, conninfo: str) -> None:
    await store.bulk_insert([Account() for _ in range(100)])
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        await connection.execute(sql.SQL("delete from {}.mt_doc_account").format(sql.Identifier(store.options.schema)))
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            session.store(*(Account() for _ in range(5)))
            await session.save_changes()
        assert await count(store) == 100
        await connection.commit()
    assert await count(store) == 5


@pytest.mark.baseline(
    "StressTests.Bug_616_not_possible_to_use_Serializable_transactions.conccurent_write_should_throw_an_exception",
    "StressTests.ability_to_use_an_existing_connection_and_transaction.can_open_serializable_async",
)
async def test_two_that_change_what_they_have_read(store: DocumentStore) -> None:
    account = Account()
    await store.bulk_insert([account])
    options = SessionOptions(isolation=IsolationLevel.SERIALIZABLE)
    async with (
        store.dirty_tracked_session(options=options) as first,
        store.dirty_tracked_session(options=options) as second,
    ):
        for session, amount in ((first, 500), (second, 350)):
            found = await session.load(Account, account.id)
            assert found is not None
            found.amount -= amount
        await first.save_changes()
        with pytest.raises(ConcurrencyError):
            await second.save_changes()
    async with store.query_session() as query:
        assert await query.load(Account, account.id) == Account(id=account.id, amount=-400)


class ThingCreated(BaseModel):
    name: str


class UsersAssigned(BaseModel):
    thing: UUID
    users: list[UUID]


class Named(BaseModel):
    id: UUID
    name: str = ""
    users: list[UUID] = []

    @applies
    def created(self, event: ThingCreated) -> None:
        self.name = event.name

    @applies
    def assigned(self, event: UsersAssigned) -> None:
        self.users = event.users


class Counted(BaseModel):
    id: UUID
    users: int = 0

    @applies
    def assigned(self, event: UsersAssigned) -> None:
        self.users = len(event.users)


class Users(EventProjection):
    """Replaces the rows of a thing, which goes wrong if its statements trade places."""

    @projects
    def assigned(self, event: UsersAssigned, session: DocumentSession) -> None:
        session.queue_sql(t"delete from thing_users where id = {event.thing}")
        for user in event.users:
            session.queue_sql(t"insert into thing_users (id, user_id) values ({event.thing}, {user})")


STAYS = "StressTests.Bug_3113_do_not_reorder_sql_operations"


@pytest.mark.parametrize(
    "models",
    [
        pytest.param(
            [Named],
            marks=pytest.mark.baseline(f"{STAYS}.does_not_reorder_sql_commands_randomly_single_document_projections"),
        ),
        pytest.param(
            [Named, Counted],
            marks=pytest.mark.baseline(f"{STAYS}.does_not_reorder_sql_commands_randomly_multiple_document_projections"),
        ),
    ],
)
async def test_statements_keep_their_order(store: DocumentStore, conninfo: str, models: list[type[BaseModel]]) -> None:
    with psycopg.connect(conninfo) as connection:
        connection.execute("create table if not exists thing_users (id uuid, user_id uuid, primary key (id, user_id))")
    for model in models:
        store.projections.snapshot(model, SnapshotLifecycle.INLINE)
    store.projections.add(Users(), ProjectionLifecycle.INLINE)
    things = {uuid4(): 2, uuid4(): 20}
    async with store.lightweight_session() as session:
        for thing in things:
            session.events.start_stream(thing, ThingCreated(name="x"))
        await session.save_changes()
        for _ in range(2):
            assigned = {thing: [uuid4() for _ in range(size)] for thing, size in things.items()}
            for thing, users in assigned.items():
                session.events.append(thing, UsersAssigned(thing=thing, users=users))
            await session.save_changes()
        for thing, users in assigned.items():
            found = await session.query_rows(UUID, t"select user_id from thing_users where id = {thing}")
            assert set(found) == set(users)
            assert await session.load(Named, thing) == Named(id=thing, name="x", users=users)
