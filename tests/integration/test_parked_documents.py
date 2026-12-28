"""Parked documents with natural keys, of tenants, and when the data they are about is deleted."""

import asyncio
from datetime import timedelta
from typing import Annotated, Any, ClassVar
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    MappedNaturalKey,
    MultiStreamProjection,
    NaturalKey,
    NewEvent,
    ParkedOutcome,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagStorage,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.cli import run
from tests.database import MartenDatabases

COMMANDS = "EventSourcingTests.parked_identities_command_line"
KEYS = "EventSourcingTests.natural_keys_on_the_parked_identity_list"
PARKING = "EventSourcingTests.parking_failing_identities"
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))


class Number(RootModel[str], frozen=True):
    pass


class Opened(BaseModel):
    number: Number


class Posted(BaseModel):
    pass


class Broken(BaseModel):
    pass


class Ledger(BaseModel):
    poisoned: ClassVar[set[object]] = set()
    postings: int = 0

    @applies
    def posted(self, _: Posted) -> None:
        self.postings += 1

    @applies
    def broken(self, _: Broken) -> None:
        if getattr(self, "id") in self.poisoned:  # noqa: B009
            raise ValueError("poisoned")


class Keyed(Ledger):
    number: Annotated[Number | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def opened(self, event: Opened) -> None:
        self.number = event.number


class KeyedLedger(Keyed):
    id: UUID


class KeyedNamedLedger(Keyed):
    id: str


class PlainLedger(Ledger):
    id: UUID


class Owner(BaseModel):
    id: UUID
    number: Annotated[Number | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def opened(self, event: Opened) -> None:
        self.number = event.number


class MappedLedger(Ledger):
    id: UUID
    number: Annotated[Number | None, MappedNaturalKey(Owner)] = None

    @applies
    def opened(self, event: Opened) -> None:
        self.number = event.number


@pytest.fixture(autouse=True)
def poisoned() -> set[object]:
    Ledger.poisoned.clear()
    return Ledger.poisoned


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"parked_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


async def append(
    store: DocumentStore, stream_id: UUID | str, *events: BaseModel | NewEvent[Any], tenant: str | None = None
) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


@pytest.mark.baseline(
    f"{KEYS}.a_keyed_slice_gets_its_natural_key_and_a_keyless_one_does_not",
    f"{KEYS}.a_read_model_with_a_mapped_key_gets_the_key_from_its_source",
    f"{PARKING}.a_natural_key_aggregate_parks_by_stream_and_its_key_still_resolves",
)
async def test_keys_of_parked_documents(conninfo: str, poisoned: set[object]) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.snapshot(Owner, SnapshotLifecycle.INLINE)
        for model in (KeyedLedger, PlainLedger, MappedLedger):
            store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
        keyed, keyless, healthy = uuid4(), uuid4(), uuid4()
        await append(store, keyed, Opened(number=Number("L-100")), Posted())
        await append(store, keyless, Posted())
        await append(store, healthy, Opened(number=Number("L-200")))
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        poisoned |= {keyed, keyless}
        for stream_id in (keyed, keyless):
            await append(store, stream_id, Broken())
        for _ in range(2):  # Few enough of them that the projections go on.
            await append(store, uuid4(), Posted())
        await daemon.catch_up()
        found = {(row.projection_name, row.identity): row.natural_key for row in await daemon.parked_identities()}
        assert found == {
            (name, identity): "L-100" if identity == keyed and name != "PlainLedger" else None
            for name in ("KeyedLedger", "PlainLedger", "MappedLedger")
            for identity in (keyed, keyless)
        }

        assert (await daemon.discard_parked_identity(KeyedLedger, keyed)).outcome is ParkedOutcome.DISCARDED
        await append(store, keyed, Posted())
        await daemon.catch_up()
        async with store.lightweight_session() as session:
            ledger = await session.events.fetch_latest(KeyedLedger, Number("L-100"))
            assert ledger == await session.load(KeyedLedger, keyed)
            assert ledger is not None
            assert (ledger.id, ledger.postings) == (keyed, 2)


@pytest.mark.baseline(
    f"{KEYS}.a_string_stream_gets_its_natural_key",
    f"{KEYS}.each_tenant_gets_its_own_natural_key_for_the_same_stream",
)
@pytest.mark.parametrize("identity", StreamIdentity)
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_keys_of_tenants(
    conninfo: str, poisoned: set[object], identity: StreamIdentity, tenancy: TenancyStyle
) -> None:
    model = KeyedLedger if identity is StreamIdentity.GUID else KeyedNamedLedger
    async with DocumentStore(conninfo, options(stream_identity=identity, tenancy=tenancy)) as store:
        store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
        stream_id = uuid4() if identity is StreamIdentity.GUID else "ledger"
        numbers = {"red": "R-1", "blue": "B-1"} if tenancy is TenancyStyle.CONJOINED else {None: "S-7"}
        for tenant, number in numbers.items():
            await append(store, stream_id, Opened(number=Number(number)), tenant=tenant)
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        poisoned.add(stream_id)
        for tenant in numbers:
            await append(store, stream_id, Broken(), tenant=tenant)
        await daemon.catch_up()
        rows = await daemon.parked_identities(model)
        assert {row.tenant_id: row.natural_key for row in rows} == {
            tenant or "*DEFAULT*": number for tenant, number in numbers.items()
        }
        assert {row.identity for row in rows} == {stream_id}


class AccountTag(RootModel[UUID], frozen=True):
    pass


class PostedTo(BaseModel):
    account: UUID


class Refused(PostedTo):
    pass


class Account(BaseModel):
    id: UUID
    postings: int = 0


class Accounts(MultiStreamProjection[Account]):
    refuses = False

    def __init__(self, kind: str) -> None:
        super().__init__()
        if kind == "tag":
            self.identity_from_tag(AccountTag)
        else:
            self.identity(PostedTo, lambda event: event.account)
            self.use_slice_index()

    @applies
    def posted(self, event: PostedTo, account: Account) -> None:
        if isinstance(event, Refused) and self.refuses:
            raise ValueError("refused")
        account.postings += 1


def posted(account: UUID, event_type: type[PostedTo] = PostedTo) -> NewEvent[Any]:
    return NewEvent(event_type(account=account), tags=[AccountTag(account)])


@pytest.mark.baseline(
    f"{PARKING}.an_async_tag_grouped_projection_groups_by_hstore_tags",
    f"{PARKING}.parking_one_tenants_account_leaves_the_same_account_in_another_tenant_alone",
    f"{PARKING}.deleting_all_event_data_deletes_the_parks_and_index_rows",
)
@pytest.mark.parametrize("kind", ["tag", "index"])
@pytest.mark.parametrize("storage", TagStorage)
async def test_an_account_of_two_tenants(conninfo: str, storage: TagStorage, kind: str) -> None:
    accounts = Accounts(kind)
    async with DocumentStore(conninfo, options(tenancy=TenancyStyle.CONJOINED, tag_storage=storage)) as store:
        store.events.register_tag(AccountTag)
        store.projections.add(accounts, ProjectionLifecycle.ASYNC)
        account = uuid4()
        daemon = store.projection_daemon(QUICK)

        async def postings() -> list[int]:
            await daemon.catch_up()
            found = []
            for tenant in ("one", "two"):
                async with store.query_session(tenant=tenant) as session:
                    document = await session.load(Account, account)
                    found.append(document.postings if document else 0)
            return found

        for tenant in ("one", "two"):
            await append(store, uuid4(), posted(account), tenant=tenant)
        assert await postings() == [1, 1]
        accounts.refuses = True
        await append(store, uuid4(), posted(account, Refused), tenant="one")
        await append(store, uuid4(), posted(account), tenant="two")
        assert await postings() == [1, 2]
        [row] = await daemon.parked_identities()
        assert (row.tenant_id, row.identity, row.natural_key) == ("one", account, None)
        for tenant in ("one", "two"):
            await append(store, uuid4(), posted(account), tenant=tenant)
        assert await postings() == [1, 3]

        accounts.refuses = False
        result = await daemon.replay_parked_identity(Accounts, account, tenant="one")
        assert result.outcome is ParkedOutcome.REPLAYED
        assert await postings() == [3, 3]

        accounts.refuses = True
        await append(store, uuid4(), posted(account, Refused), tenant="one")
        await postings()
        assert len(await daemon.parked_identities()) == 1
        await store.clean.delete_all_event_data()
        assert await daemon.parked_identities() == []
        if kind == "index":
            index = f"select count(*) from {store.options.schema}.mt_slice_index_account_v1"  # noqa: S608
            with psycopg.connect(conninfo) as connection:
                assert connection.execute(index.encode()).fetchone() == (0,)


@pytest.mark.baseline(
    f"{COMMANDS}.a_discard_is_refused_without_an_identity",
    f"{COMMANDS}.listing_shows_each_parked_identity_and_its_error",
    f"{COMMANDS}.listing_shows_the_natural_key_when_the_aggregate_has_one",
)
async def test_commands(conninfo: str, poisoned: set[object], capsys: pytest.CaptureFixture[str]) -> None:
    settings = options()

    def new_store() -> DocumentStore:
        store = DocumentStore(conninfo, settings)
        for model in (KeyedLedger, PlainLedger):
            store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
        return store

    async def command(*arguments: str) -> tuple[int, str]:
        capsys.readouterr()
        code = await asyncio.to_thread(run, new_store(), ("projections", "parked", *arguments))
        output = capsys.readouterr()
        return code, output.out + output.err

    ledger = uuid4()
    async with new_store() as store:
        assert await command() == (0, "Nothing is parked.\n")
        await append(store, ledger, Opened(number=Number("A-1")), Posted())
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        poisoned.add(ledger)
        await append(store, ledger, Broken())
        await daemon.catch_up()

    code, output = await command()
    title, _, *lines = output.splitlines()
    assert (code, len(lines), "Natural key" in title) == (0, 2, True)
    for line in lines:
        assert str(ledger) in line
        assert "poisoned" in line
        assert ("A-1" in line) is ("KeyedLedger" in line)
    code, output = await command("--projection", "PlainLedger")
    assert (code, output.count(str(ledger)), "KeyedLedger" in output) == (0, 1, False)
    code, output = await command("--projection", "PlainLedger", "--discard", "--all", "--yes")
    assert (code, "--discard needs --identity" in output) == (1, True)
