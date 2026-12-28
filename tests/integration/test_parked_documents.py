"""Parked documents with natural keys, of tenants, and when the data they are about is deleted."""

import asyncio
import logging
from datetime import timedelta
from typing import Annotated, Any, ClassVar
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DaemonMode,
    DaemonOptions,
    DeadLetterEvent,
    DocumentStore,
    EventStream,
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
    "EventSourcingTests.batched_natural_key_fetch_over_parked_slices"
    ".one_batch_folds_each_parked_slice_by_its_own_natural_key",
)
@pytest.mark.parametrize("exclusive", [False, True])
async def test_a_batch_of_parked_documents(conninfo: str, poisoned: set[object], *, exclusive: bool) -> None:
    """Their snapshots stay behind, so each fetch adds the events that came later, and only its own."""
    async with DocumentStore(conninfo, options()) as store:
        store.projections.snapshot(KeyedLedger, SnapshotLifecycle.ASYNC)
        a, b, c, keyless, bystander = (uuid4() for _ in range(5))
        numbers = {a: "A", b: "B", c: "C", bystander: "D"}
        for postings, stream in enumerate((a, b, c, keyless, bystander), start=1):
            opened = [Opened(number=Number(numbers[stream]))] if stream in numbers else []
            await append(store, stream, *opened, *(Posted() for _ in range(postings)))
        for _ in range(5):  # Enough healthy ones that the projection goes on.
            await append(store, uuid4(), Posted())
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        parked = {a, b, c, keyless}
        poisoned |= parked
        for stream in parked:
            await append(store, stream, Broken(), Posted())
        await append(store, bystander, Posted())
        await daemon.catch_up()
        assert {row.identity for row in await daemon.parked_identities()} == parked
        poisoned.clear()

        async with store.lightweight_session() as session:
            stored = {each.id: each.postings for each in await session.load_many(KeyedLedger, [*parked, bystander])}
            assert stored == {a: 1, b: 2, c: 3, keyless: 4, bystander: 6}
            events = session.events
            for_writing = events.fetch_for_exclusive_writing if exclusive else events.fetch_for_writing
            found = await session.batch(
                events.fetch_latest(KeyedLedger, Number("A")),
                for_writing(KeyedLedger, Number("B")),
                events.fetch_latest(KeyedLedger, keyless),
                events.fetch_latest(KeyedLedger, Number("C")),
                for_writing(KeyedLedger, keyless),
                for_writing(KeyedLedger, Number("C")),
                events.fetch_latest(KeyedLedger, Number("Z")),
                events.fetch_latest(KeyedLedger, Number("D")),
            )
            latest_a, writing_b, latest_keyless, latest_c, writing_keyless, writing_c, nobody, latest_d = found

            def ledger(stream: UUID, postings: int) -> KeyedLedger:
                number = numbers.get(stream)
                return KeyedLedger(id=stream, number=Number(number) if number else None, postings=postings)

            assert latest_a == ledger(a, 2)
            assert latest_c == ledger(c, 4)
            assert latest_keyless == ledger(keyless, 5)
            assert latest_d == ledger(bystander, 6)
            assert nobody is None
            writing = [each for each in (writing_b, writing_c, writing_keyless) if isinstance(each, EventStream)]
            assert [each.aggregate for each in writing] == [ledger(b, 3), ledger(c, 4), ledger(keyless, 5)]
            assert [(each.id, each.current_version) for each in writing] == [(b, 5), (c, 6), (keyless, 6)]
            for each in writing:
                each.append(Posted())
            await session.save_changes()
            assert [
                state.version
                for stream in (b, c, keyless)
                if (state := await events.fetch_stream_state(stream)) is not None
            ] == [6, 7, 7]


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


@pytest.mark.baseline(f"{COMMANDS}.a_replay_waits_for_the_node_running_the_shard")
async def test_commands_wait_for_another_process(
    conninfo: str, poisoned: set[object], capsys: pytest.CaptureFixture[str]
) -> None:
    settings = options()

    def new_store() -> DocumentStore:
        store = DocumentStore(conninfo, settings)
        store.projections.snapshot(PlainLedger, SnapshotLifecycle.ASYNC)
        return store

    async def replay(*arguments: str) -> tuple[int, str]:
        capsys.readouterr()
        command = ("projections", "parked", "--projection", "PlainLedger", "--replay", "--yes", *arguments)
        return await asyncio.to_thread(run, new_store(), command), capsys.readouterr().out.splitlines()[-1]

    ledger = uuid4()
    busy = DaemonOptions(
        mode=DaemonMode.HOT_COLD,
        fast_polling=timedelta(milliseconds=10),
        slow_polling=timedelta(milliseconds=50),
        heartbeat=timedelta(milliseconds=100),
    )
    async with new_store() as store:
        await append(store, ledger, Posted())
        async with store.projection_daemon(busy) as daemon:
            await store.wait_for_non_stale_projection_data(SOON)
            poisoned.add(ledger)
            await append(store, ledger, Broken(), Posted())
            await store.wait_for_non_stale_projection_data(SOON)
            only = ("--identity", str(ledger))
            assert await replay(*only, "--wait", "15s") == (1, f"{ledger}: failed again: poisoned")
            poisoned.clear()
            assert await replay(*only, "--wait", "15s") == (0, f"{ledger}: replayed")
            assert await daemon.parked_identities() == []
            async with store.query_session() as session:
                assert await session.load(PlainLedger, ledger) == PlainLedger(id=ledger, postings=2)


@pytest.mark.baseline(f"{COMMANDS}.a_discard_is_held_until_the_shard_next_starts")
async def test_a_discard_while_nothing_runs(
    conninfo: str, poisoned: set[object], capsys: pytest.CaptureFixture[str]
) -> None:
    """.NET leaves this to the next daemon. Here the command does it, with the same result."""
    settings, ledger = options(), uuid4()

    def new_store() -> DocumentStore:
        store = DocumentStore(conninfo, settings)
        store.projections.snapshot(PlainLedger, SnapshotLifecycle.ASYNC)
        return store

    async with new_store() as store:
        await append(store, ledger, Posted())
        await store.projection_daemon(QUICK).catch_up()
        poisoned.add(ledger)
        await append(store, ledger, Broken(), Posted())
        await store.projection_daemon(QUICK).catch_up()
        command = ("projections", "parked", "--projection", "PlainLedger", "--discard", "--identity", str(ledger))
        assert await asyncio.to_thread(run, new_store(), (*command, "--yes")) == 0
        assert f"{ledger}: discarded" in capsys.readouterr().out
        async with store.projection_daemon(QUICK) as daemon:
            await append(store, uuid4(), Posted())
            await store.wait_for_non_stale_projection_data(SOON)
            assert await daemon.parked_identities() == []
        async with store.query_session() as session:
            assert await session.load(PlainLedger, ledger) == PlainLedger(id=ledger, postings=2)
            assert await session.query(DeadLetterEvent).count() == 1


@pytest.mark.baseline(
    f"{PARKING}.a_rewind_at_or_above_the_failing_event_keeps_the_park",
    f"{PARKING}.a_rewind_below_the_park_deletes_it_and_the_index_rows_above_the_floor",
)
async def test_rewinding_parked_documents(conninfo: str) -> None:
    accounts = Accounts("index")
    async with DocumentStore(conninfo, options()) as store:
        store.projections.add(accounts, ProjectionLifecycle.ASYNC)
        daemon, account = store.projection_daemon(QUICK), uuid4()
        await append(store, uuid4(), PostedTo(account=account), PostedTo(account=uuid4()), PostedTo(account=account))
        await daemon.catch_up()
        accounts.refuses = True
        await append(store, uuid4(), Refused(account=account), PostedTo(account=account))
        await daemon.catch_up()
        [row] = await daemon.parked_identities()
        assert row.first_failing_sequence == 4

        async def noted() -> list[int]:
            index = f"select seq_id from {store.options.schema}.mt_slice_index_account_v1 order by 1"  # noqa: S608
            async with await psycopg.AsyncConnection.connect(conninfo) as connection:
                return [each for (each,) in await (await connection.execute(index.encode())).fetchall()]

        assert await noted() == [1, 2, 3, 4, 5]
        await daemon.rewind_subscription(Accounts, after=4)
        assert (await daemon.parked_identities(), await noted()) == ([row], [1, 2, 3, 4])
        await daemon.catch_up()
        await daemon.rewind_subscription("Account", after=3)
        assert (await daemon.parked_identities(), await noted()) == ([], [1, 2, 3])
        accounts.refuses = False
        await daemon.catch_up()
        assert await noted() == [1, 2, 3, 4, 5]
        async with store.query_session() as session:
            document = await session.load(Account, account)
            assert document is not None
            assert document.postings == 4
        await daemon.rewind_subscription(Account)
        await daemon.catch_up()
        async with store.query_session() as session:
            document = await session.load(Account, account)
            assert document is not None
            assert document.postings == 8  # Such documents do not know which events they have.


async def test_rewinding_a_document_of_one_stream(conninfo: str) -> None:
    """It knows its version, so it takes no event twice. One that is gone comes back."""
    async with DocumentStore(conninfo, options()) as store:
        store.projections.snapshot(PlainLedger, SnapshotLifecycle.ASYNC)
        daemon, kept, lost = store.projection_daemon(QUICK), uuid4(), uuid4()
        for ledger in (kept, lost):
            await append(store, ledger, Posted(), Posted())
        await daemon.catch_up()
        async with store.lightweight_session() as session:
            session.delete(PlainLedger, lost)
            await session.save_changes()
        await daemon.rewind_subscription(PlainLedger)
        await daemon.catch_up()
        async with store.query_session() as session:
            for ledger in (kept, lost):
                assert await session.load(PlainLedger, ledger) == PlainLedger(id=ledger, postings=2)


class ScannedAccounts(Accounts):
    def __init__(self) -> None:
        super().__init__("index")
        self.slice_index = None


@pytest.mark.baseline(
    f"{PARKING}.building_the_daemon_logs_how_each_async_projection_handles_a_failing_identity",
    f"{PARKING}.the_parked_table_is_always_created_and_a_slice_index_only_for_a_projection_that_asks",
)
async def test_what_a_failure_does(conninfo: str, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, "pymarten")
    for projection, says in ((Accounts("index"), "is parked"), (ScannedAccounts(), "holds up the projection")):
        caplog.clear()
        async with DocumentStore(conninfo, options()) as store:
            store.projections.snapshot(PlainLedger, SnapshotLifecycle.ASYNC)
            store.projections.add(projection, ProjectionLifecycle.ASYNC)
            await store.storage.apply_all_configured_changes_to_database()
            async with store.projection_daemon(QUICK):
                pass
            async with await psycopg.AsyncConnection.connect(conninfo) as connection:
                rows = await connection.execute(
                    "select table_name, column_name, data_type from information_schema.columns where table_schema = %s"
                    " and (table_name = 'mt_parked_identities' or table_name like 'mt_slice_index%%')"
                    " order by ordinal_position",
                    (store.options.schema,),
                )
                columns = await rows.fetchall()
        assert "PlainLedger (SINGLE_STREAM): a document that fails is parked" in caplog.messages
        access = projection.identity_access.name
        assert f"Account ({access}): a document that fails {says}" in caplog.messages
        assert any(table == "mt_parked_identities" for table, *_ in columns)
        assert [column for table, *column in columns if table != "mt_parked_identities"] == (
            [["tenant_id", "character varying"], ["identity", "uuid"], ["seq_id", "bigint"]]
            if access == "SLICE_INDEX"
            else []
        )


@pytest.mark.baseline(f"{PARKING}.removing_tenants_deletes_their_parks_and_index_rows")
async def test_removing_a_tenant_with_parked_documents(conninfo: str) -> None:
    accounts, account = Accounts("index"), uuid4()
    async with DocumentStore(conninfo, options(tenancy=TenancyStyle.CONJOINED)) as store:
        store.projections.add(accounts, ProjectionLifecycle.ASYNC)
        daemon = store.projection_daemon(QUICK)
        accounts.refuses = True
        for tenant in ("one", "two"):
            await append(store, uuid4(), PostedTo(account=account), Refused(account=account), tenant=tenant)
        await daemon.catch_up()

        async def left() -> tuple[list[str], list[str]]:
            index = f"select tenant_id from {store.options.schema}.mt_slice_index_account_v1 order by 1"  # noqa: S608
            async with await psycopg.AsyncConnection.connect(conninfo) as connection:
                rows = [each for (each,) in await (await connection.execute(index.encode())).fetchall()]
            return [row.tenant_id for row in await daemon.parked_identities()], rows

        assert await left() == (["one", "two"], ["one", "one", "two", "two"])
        await store.clean.delete_all_tenant_data("else")
        assert await left() == (["one", "two"], ["one", "one", "two", "two"])
        await store.clean.delete_all_tenant_data("one")
        assert await left() == (["two"], ["two", "two"])


@pytest.mark.baseline(f"{PARKING}.the_fetch_apis_see_the_right_aggregate_before_while_and_after_a_park")
@pytest.mark.parametrize("model", [PlainLedger, KeyedLedger, KeyedNamedLedger])
async def test_fetching_a_parked_document(conninfo: str, poisoned: set[object], model: type[Ledger]) -> None:
    named = model is KeyedNamedLedger
    identity = StreamIdentity.STRING if named else StreamIdentity.GUID
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
        daemon = store.projection_daemon(QUICK)
        ledger, other = ("ledger", "other") if named else (uuid4(), uuid4())
        key: Any = Number("L-1") if model is KeyedLedger else ledger

        async def fetched() -> list[int]:
            found = []
            for fetch in ("latest", "writing", "many"):
                async with store.lightweight_session() as session:
                    if fetch == "latest":
                        document = await session.events.fetch_latest(model, key)
                    elif fetch == "writing":
                        document = (await session.events.fetch_for_writing(model, key)).aggregate
                    else:
                        [stream] = await session.events.fetch_many_for_writing(model, [key])
                        document = stream.aggregate
                assert document is not None
                found.append(document.postings)
            return found

        async def stored(stream_id: UUID | str) -> int:
            async with store.query_session() as session:
                document = await session.load(model, stream_id)
                assert document is not None
                return document.postings

        await append(store, ledger, Opened(number=Number("L-1")), Posted(), Posted())
        await append(store, other, Opened(number=Number("L-2")), Posted())
        await daemon.catch_up()
        assert await fetched() == [2, 2, 2]
        poisoned.add(ledger)
        await append(store, ledger, Broken(), Posted())
        await append(store, other, Posted())
        await daemon.catch_up()
        [row] = await daemon.parked_identities()
        assert (row.identity, row.failure_category) == (ledger, "ApplyEvent")
        assert (await stored(ledger), await stored(other)) == (2, 2)
        with pytest.raises(ValueError, match="poisoned"):
            await fetched()
        poisoned.clear()
        assert (await fetched(), await stored(ledger)) == ([3, 3, 3], 2)
        assert (await daemon.replay_parked_identity(model, ledger)).outcome is ParkedOutcome.REPLAYED
        assert (await fetched(), await stored(ledger)) == ([3, 3, 3], 3)
        assert await daemon.parked_identities() == []
