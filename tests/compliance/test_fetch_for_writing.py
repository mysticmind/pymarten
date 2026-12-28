"""Ports ``FetchForWritingCompliance`` for all kinds of aggregates, and ``AlwaysEnforceConsistencyCompliance``."""

import asyncio
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    applies,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

SUITES = [f"{key}{kind}FetchForWritingCompliance" for key in ("", "StringKeyed") for kind in ("", "Live", "Async")]
CONSISTENCY = "AlwaysEnforceConsistencyCompliance"


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{suite}.{name}" for name in names for suite in SUITES))


class AccountOpened(BaseModel):
    owner: str


class MoneyDeposited(BaseModel):
    amount: int


class MoneyWithdrawn(BaseModel):
    amount: int


class Account(BaseModel):
    owner: str = ""
    balance: int = 0

    @applies
    def on_opened(self, event: AccountOpened) -> None:
        self.owner = event.owner

    @applies
    def on_deposited(self, event: MoneyDeposited) -> None:
        self.balance += event.amount

    @applies
    def on_withdrawn(self, event: MoneyWithdrawn) -> None:
        self.balance -= event.amount


class GuidAccount(Account):
    id: UUID


class KeyedAccount(Account):
    id: str


class Bank:
    """A store, whichever type of stream ids it has, and however it builds accounts."""

    def __init__(self, store: DocumentStore) -> None:
        self.store = store

    @property
    def guids(self) -> bool:
        return self.store.options.stream_identity is StreamIdentity.GUID

    @property
    def model(self) -> type[GuidAccount | KeyedAccount]:
        return GuidAccount if self.guids else KeyedAccount

    def new_id(self) -> StreamId:
        return uuid4() if self.guids else f"account-{uuid4().hex}"

    async def append(self, stream_id: StreamId, *events: BaseModel) -> None:
        async with self.store.lightweight_session() as session:
            session.events.append(stream_id, *events)
            await session.save_changes()

    async def open_account(self, *events: BaseModel) -> StreamId:
        stream_id = self.new_id()
        await self.append(stream_id, AccountOpened(owner="Hilda"), *events)
        return stream_id

    async def account(self, stream_id: StreamId) -> Account:
        async with self.store.query_session() as session:
            account = await session.events.fetch_latest(self.model, stream_id)
        assert account is not None
        return account

    async def version(self, stream_id: StreamId) -> int:
        async with self.store.query_session() as session:
            state = await session.events.fetch_stream_state(stream_id)
        return state.version if state else 0


@pytest.fixture(params=StreamIdentity, ids=lambda identity: identity.name.lower())
def identity(request: pytest.FixtureRequest) -> StreamIdentity:
    found: StreamIdentity = request.param
    return found


@pytest.fixture(params=ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
async def bank(
    request: pytest.FixtureRequest, identity: StreamIdentity, marten_databases: MartenDatabases
) -> AsyncIterator[Bank]:
    options = StoreOptions(stream_identity=identity, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        bank = Bank(store)
        if request.param is not ProjectionLifecycle.LIVE:
            store.projections.snapshot(bank.model, SnapshotLifecycle[request.param.name])
        yield bank


@ports("fetch_for_writing_a_stream_that_does_not_exist_yet")
async def test_a_stream_that_does_not_exist_yet(bank: Bank) -> None:
    stream_id = bank.new_id()
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        assert stream.aggregate is None
        assert (stream.id, stream.starting_version, stream.current_version) == (stream_id, 0, 0)
        stream.append(AccountOpened(owner="Hilda"))
        await session.save_changes()
    assert (await bank.account(stream_id)).owner == "Hilda"


@ports("fetch_for_writing_an_existing_stream_returns_current_state_and_version")
async def test_an_existing_stream(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100), MoneyDeposited(amount=50))
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
    assert stream.aggregate == bank.model.model_validate({"id": stream_id, "owner": "Hilda", "balance": 150})
    assert (stream.starting_version, stream.current_version) == (3, 3)


@ports("appending_to_the_handle_advances_current_version_but_not_starting_version")
async def test_appending_advances_the_current_version(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100))
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        stream.append(MoneyDeposited(amount=25))
        stream.append(MoneyWithdrawn(amount=5), MoneyWithdrawn(amount=10))
        assert (stream.starting_version, stream.current_version, len(stream.events)) == (2, 5, 3)
        await session.save_changes()
    assert await bank.version(stream_id) == 5


@ports("fetch_for_writing_with_a_matching_expected_version_commits")
async def test_a_matching_expected_version(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100))
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id, expected_version=2)
        stream.append(MoneyDeposited(amount=1))
        await session.save_changes()
    assert (await bank.account(stream_id)).balance == 101


@ports("fetch_for_writing_with_a_stale_expected_version_fails")
async def test_a_stale_expected_version_fails(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100), MoneyDeposited(amount=50))
    async with bank.store.lightweight_session() as session:
        with pytest.raises(ConcurrencyError):
            await session.events.fetch_for_writing(bank.model, stream_id, expected_version=2)


@ports("starting_a_stream_a_write_handle_already_created_collides")
async def test_starting_a_stream_that_a_handle_created_collides(bank: Bank) -> None:
    stream_id = bank.new_id()
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        stream.append(AccountOpened(owner="Hilda"), MoneyDeposited(amount=100), MoneyWithdrawn(amount=30))
        await session.save_changes()
    async with bank.store.lightweight_session() as session:
        session.events.start_stream(stream_id, AccountOpened(owner="Gunnar"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()
    account = await bank.account(stream_id)
    assert (account.owner, account.balance) == ("Hilda", 70)


@ports("fetching_a_new_stream_for_writing_twice_in_one_session_writes_one_stream")
async def test_fetching_a_new_stream_twice_writes_one_stream(bank: Bank) -> None:
    stream_id = bank.new_id()
    async with bank.store.lightweight_session() as session:
        first = await session.events.fetch_for_writing(bank.model, stream_id)
        second = await session.events.fetch_for_writing(bank.model, stream_id)
        assert second.current_version == 0
        first.append(AccountOpened(owner="Hilda"))
        session.events.append(stream_id, MoneyDeposited(amount=10))
        second.append(MoneyDeposited(amount=5))
        await session.save_changes()
    assert await bank.version(stream_id) == 3
    account = await bank.account(stream_id)
    assert (account.owner, account.balance) == ("Hilda", 15)


@ports("two_writers_racing_on_the_same_starting_version_lose_the_second_write")
async def test_the_second_of_two_writers_loses(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100))
    async with bank.store.lightweight_session() as first, bank.store.lightweight_session() as second:
        winner = await first.events.fetch_for_writing(bank.model, stream_id)
        loser = await second.events.fetch_for_writing(bank.model, stream_id)
        winner.append(MoneyDeposited(amount=10))
        await first.save_changes()
        loser.append(MoneyDeposited(amount=20))
        with pytest.raises(ConcurrencyError):
            await second.save_changes()
    assert (await bank.account(stream_id)).balance == 110


@ports("a_write_committed_behind_a_handle_fails_its_save")
async def test_a_write_behind_a_handle_fails_its_save(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100))
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        stream.append(MoneyWithdrawn(amount=40))
        await bank.append(stream_id, MoneyDeposited(amount=1))
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    assert (await bank.account(stream_id)).balance == 101


@ports("fetch_for_exclusive_writing_returns_the_same_state_and_commits")
async def test_exclusive_writing_makes_other_writers_wait(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100))
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_exclusive_writing(bank.model, stream_id)
        assert stream.aggregate is not None
        assert (stream.aggregate.balance, stream.starting_version) == (100, 2)

        other = asyncio.create_task(bank.append(stream_id, MoneyDeposited(amount=1)))
        await asyncio.sleep(0.1)
        assert not other.done()
        stream.append(MoneyDeposited(amount=5))
        await session.save_changes()
        await other
    assert (await bank.account(stream_id)).balance == 106


async def test_leaving_the_session_releases_an_exclusive_stream(bank: Bank) -> None:
    stream_id = await bank.open_account()
    async with bank.store.lightweight_session() as session:
        await session.events.fetch_for_exclusive_writing(bank.model, stream_id)
    async with asyncio.timeout(5):
        await bank.append(stream_id, MoneyDeposited(amount=1))


async def test_a_handle_cannot_be_used_after_the_save(bank: Bank) -> None:
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, bank.new_id())
        stream.append(AccountOpened(owner="Hilda"))
        await session.save_changes()
        with pytest.raises(ConfigurationError, match="fetch it again"):
            stream.append(MoneyDeposited(amount=1))


@pytest.mark.baseline(
    "EventSourcingTests.always_enforce_consistency.default_value_is_false_Guid_identifier",
    "EventSourcingTests.always_enforce_consistency.default_value_is_false_string_identifier",
    "EventSourcingTests.always_enforce_consistency.save_changes_without_events_and_no_consistency_flag_does_not_throw_Guid_identifier",
)
@pytest.mark.compliance(f"{CONSISTENCY}.the_default_is_off", f"{CONSISTENCY}.the_default_is_off_for_string_identity")
@pytest.mark.compliance(f"{CONSISTENCY}.with_the_flag_off_an_empty_unit_of_work_does_not_check_the_version")
async def test_an_empty_save_does_not_check_the_version_by_default(bank: Bank) -> None:
    stream_id = await bank.open_account()
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        assert not stream.always_enforce_consistency
        await bank.append(stream_id, MoneyDeposited(amount=1))
        await session.save_changes()


@pytest.mark.baseline(
    "EventSourcingTests.always_enforce_consistency.enforce_consistency_happy_path_no_events_Guid_identifier",
    "EventSourcingTests.always_enforce_consistency.enforce_consistency_happy_path_no_events_string_identifier",
    "EventSourcingTests.always_enforce_consistency.enforce_consistency_with_events_works_as_before_Guid_identifier",
    "EventSourcingTests.always_enforce_consistency.enforce_consistency_with_events_works_as_before_string_identifier",
)
@pytest.mark.compliance(
    f"{CONSISTENCY}.with_the_flag_on_and_no_drift_an_empty_unit_of_work_still_commits",
    f"{CONSISTENCY}.with_the_flag_on_and_no_drift_a_string_identified_stream_commits",
    f"{CONSISTENCY}.with_the_flag_on_a_never_created_stream_commits",
    f"{CONSISTENCY}.with_the_flag_on_and_events_present_the_write_still_lands",
)
@pytest.mark.parametrize("exists", [True, False])
async def test_an_enforced_empty_save_commits_without_drift(bank: Bank, *, exists: bool) -> None:
    stream_id = await bank.open_account() if exists else bank.new_id()
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        stream.always_enforce_consistency = True
        await session.save_changes()
    assert await bank.version(stream_id) == int(exists)
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        stream.always_enforce_consistency = True
        stream.append(MoneyDeposited(amount=3))
        await session.save_changes()
    assert await bank.version(stream_id) == int(exists) + 1


@pytest.mark.baseline(
    "EventSourcingTests.always_enforce_consistency.enforce_consistency_sad_path_no_events_Guid_identifier",
    "EventSourcingTests.always_enforce_consistency.enforce_consistency_sad_path_no_events_string_identifier",
    "EventSourcingTests.always_enforce_consistency.enforce_consistency_with_events_sad_path_Guid_identifier",
)
@pytest.mark.compliance(
    f"{CONSISTENCY}.with_the_flag_on_an_empty_unit_of_work_fails_on_version_drift",
    f"{CONSISTENCY}.with_the_flag_on_a_string_identified_stream_fails_on_version_drift",
    f"{CONSISTENCY}.with_the_flag_on_and_events_present_the_version_is_still_checked",
)
@pytest.mark.parametrize("events", [[], [MoneyDeposited(amount=3)]], ids=["empty", "with-events"])
async def test_an_enforced_save_fails_on_drift(bank: Bank, events: list[BaseModel]) -> None:
    stream_id = await bank.open_account()
    async with bank.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(bank.model, stream_id)
        stream.always_enforce_consistency = True
        stream.append(*events)
        await bank.append(stream_id, MoneyDeposited(amount=1))
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@pytest.mark.compliance(f"{CONSISTENCY}.the_flag_is_scoped_to_the_stream_that_set_it")
async def test_enforcing_one_stream_does_not_enforce_another(bank: Bank) -> None:
    relaxed, enforced = await bank.open_account(), await bank.open_account()
    async with bank.store.lightweight_session() as session:
        await session.events.fetch_for_writing(bank.model, relaxed)
        (await session.events.fetch_for_writing(bank.model, enforced)).always_enforce_consistency = True
        await bank.append(relaxed, MoneyDeposited(amount=1))
        await session.save_changes()


@ports(
    "write_to_aggregate_with_the_action_overload",
    "write_to_aggregate_with_the_async_overload",
    "write_to_aggregate_with_a_stale_expected_version_fails",
)
async def test_write_to_aggregate(bank: Bank) -> None:
    stream_id = await bank.open_account(MoneyDeposited(amount=100))
    async with bank.store.lightweight_session() as session:
        async with session.events.write_to_aggregate(bank.model, stream_id, expected_version=2) as stream:
            assert stream.aggregate is not None
            assert stream.aggregate.balance == 100
            stream.append(MoneyWithdrawn(amount=40))
        assert (await bank.account(stream_id)).balance == 60
        with pytest.raises(ConcurrencyError):
            async with session.events.write_to_aggregate(bank.model, stream_id, expected_version=99):
                raise AssertionError
        with pytest.raises(ZeroDivisionError):
            async with session.events.write_to_aggregate(bank.model, stream_id) as stream:
                stream.append(MoneyWithdrawn(amount=1 // 0))
        assert (await bank.account(stream_id)).balance == 60


async def test_write_exclusively_to_aggregate(bank: Bank) -> None:
    """None of these fails, because each waits for the one before."""
    stream_id = await bank.open_account()

    async def deposit() -> None:
        async with (
            bank.store.lightweight_session() as session,
            session.events.write_exclusively_to_aggregate(bank.model, stream_id) as stream,
        ):
            await asyncio.sleep(0.01)
            stream.append(MoneyDeposited(amount=1))

    await asyncio.gather(*(deposit() for _ in range(5)))
    assert (await bank.account(stream_id)).balance == 5
