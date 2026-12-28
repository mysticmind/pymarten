"""Natural keys that change, disappear or are wanted by several streams. From ``EventSourcingTests``."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Annotated, Any, Self
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    DuplicateNaturalKeyError,
    Event,
    MappedNaturalKey,
    NaturalKey,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.connection import SessionConnection
from pymarten.events.key_lookup import FoundStream, KeyLookup
from pymarten.serialization import JsonSerializer
from tests.database import MartenDatabases

INLINE, ASYNC = SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC
LIFECYCLES = pytest.mark.parametrize("lifecycle", [None, INLINE, ASYNC], ids=["live", "inline", "async"])


def baseline(suite: str, names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"EventSourcingTests.{suite}.{name}" for name in names.split()))


class Sku(RootModel[str], frozen=True):
    pass


class Listed(BaseModel):
    sku: Sku
    name: str = ""


class SkuChanged(BaseModel):
    sku: Sku | None


class Restocked(BaseModel):
    quantity: int


class Product(BaseModel):
    id: UUID
    sku: Annotated[Sku | None, NaturalKey()] = None
    name: str = ""
    stock: int = 0

    @natural_key_source
    @staticmethod
    def key_for(event: Listed | SkuChanged) -> Sku | None:
        return event.sku

    @applies
    def on_listed(self, event: Listed) -> None:
        self.sku, self.name = event.sku, event.name

    @applies
    def on_changed(self, event: SkuChanged) -> None:
        self.sku = event.sku

    @applies
    def on_restocked(self, event: Restocked) -> None:
        self.stock += event.quantity


class Stock(BaseModel):
    """Finds its streams by the key of `Product`, which here cannot be empty."""

    id: UUID
    sku: Annotated[Sku, MappedNaturalKey(Product)]
    stock: int = 0

    @classmethod
    def create(cls, event: Event[Listed]) -> Self:
        return cls(id=event.stream_id, sku=event.data.sku)  # type: ignore[arg-type]

    @applies
    def on_changed(self, event: SkuChanged) -> None:
        if event.sku is not None:
            self.sku = event.sku

    @applies
    def on_restocked(self, event: Restocked) -> None:
        self.stock += event.quantity


class Opened(BaseModel):
    number: int | None


class Noted(BaseModel):
    pass


class Ticket(BaseModel):
    id: UUID
    number: Annotated[int | None, NaturalKey()] = None
    notes: int = 0

    @natural_key_source
    @applies
    def on_opened(self, event: Opened) -> None:
        self.number = event.number

    @applies
    def on_noted(self, _: Noted) -> None:
        self.notes += 1


class KeyedLabel(BaseModel):
    id: str
    label: Annotated[Sku | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def on_listed(self, event: Listed) -> None:
        self.label = event.sku


class PlainLabel(BaseModel):
    id: str
    label: Annotated[str | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def on_listed(self, event: Listed) -> None:
        self.label = event.name


type MakeStore = Callable[..., DocumentStore]


@pytest.fixture
def make_store(marten_databases: MartenDatabases) -> MakeStore:
    def make(*snapshots: tuple[type[BaseModel], SnapshotLifecycle | None], **settings: Any) -> DocumentStore:  # noqa: ANN401
        options = StoreOptions(schema=f"keys_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, **settings)
        store = DocumentStore(marten_databases.empty(), options)
        for model, lifecycle in snapshots:
            if lifecycle is None:
                store.projections.live_stream_aggregation(model)
            else:
                store.projections.snapshot(model, lifecycle)
        return store

    return make


async def start(store: DocumentStore, *events: BaseModel, tenant: str | None = None) -> UUID:
    async with store.lightweight_session(tenant=tenant) as session:
        stream_id = session.events.start_stream(None, *events)
        await session.save_changes()
    assert isinstance(stream_id, UUID)
    return stream_id


async def append(store: DocumentStore, stream_id: UUID, *events: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


OLD, NEW = Sku("old"), Sku("new")


@baseline("nullable_natural_keys", "a_source_returning_the_nullable_key_renames_the_stream")
@baseline("natural_key_caching_and_identity_map", "the_identity_map_is_searched_by_the_current_key")
@baseline("natural_key_cache_and_identity_map_matrix", "a_changed_key_is_not_answered_by_its_old_value")
@LIFECYCLES
@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("kind", ["lightweight", "identity", "dirty_tracked"])
async def test_a_changed_key_is_the_only_one(
    make_store: MakeStore, lifecycle: SnapshotLifecycle | None, kind: str, *, cached: bool
) -> None:
    store = make_store((Product, lifecycle))
    if cached:
        store.events.cache_for_writing(Product)
    async with store:
        stream_id = await start(store, Listed(sku=OLD))
        async with getattr(store, f"{kind}_session")() as session:
            stream = await session.events.fetch_for_writing(Product, OLD)
            stream.append(SkuChanged(sku=NEW), Restocked(quantity=2))
            await session.save_changes()
            assert await session.events.fetch_latest(Product, OLD) is None
            assert await session.events.fetch_latest_json(Product, OLD) is None
            again = await session.events.fetch_for_writing(Product, NEW)
            assert again.aggregate is not None
            assert (again.id, again.aggregate.stock, again.aggregate.sku) == (stream_id, 2, NEW)


@baseline(
    "nullable_natural_keys",
    "setting_the_key_back_to_null_retires_it a_retired_key_can_be_claimed_by_another_stream "
    "a_rebuild_leaves_a_cleared_key_retired",
)
@LIFECYCLES
async def test_a_key_that_is_given_up_is_free(make_store: MakeStore, lifecycle: SnapshotLifecycle | None) -> None:
    async with make_store((Product, lifecycle)) as store:
        first = await start(store, Listed(sku=OLD, name="first"))
        await append(store, first, SkuChanged(sku=None))
        async with store.query_session() as session:
            assert await session.events.fetch_latest(Product, OLD) is None
        second = await start(store, Listed(sku=OLD, name="second"))
        await append(store, first, SkuChanged(sku=NEW))
        if lifecycle is not None:
            async with store.projection_daemon() as daemon:
                await daemon.rebuild(Product)
        async with store.query_session() as session:
            for sku, stream_id, name in ((OLD, second, "second"), (NEW, first, "first")):
                product = await session.events.fetch_latest(Product, sku)
                assert product is not None
                assert (product.id, product.name) == (stream_id, name)


async def test_no_key_is_refused(make_store: MakeStore) -> None:
    async with make_store((Product, INLINE)) as store, store.lightweight_session() as session:
        await start(store, Restocked(quantity=1))
        nothing: Any = None
        events = session.events
        for fetch in (events.fetch_latest, events.fetch_for_writing, events.fetch_for_exclusive_writing):
            with pytest.raises(ConfigurationError, match="None must be a UUID"):
                await fetch(Product, nothing)


@baseline("nullable_natural_keys", "a_non_nullable_mapped_key_reads_a_nullable_owned_key")
@baseline("mapped_and_async_natural_keys", "a_mapped_key_follows_the_owner_when_the_key_changes")
@LIFECYCLES
async def test_a_mapped_key_follows_its_owner(make_store: MakeStore, lifecycle: SnapshotLifecycle | None) -> None:
    async with make_store((Product, INLINE), (Stock, lifecycle)) as store:
        stream_id = await start(store, Listed(sku=OLD), Restocked(quantity=3))
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Stock, OLD)
            assert stream.aggregate == Stock(id=stream_id, sku=OLD, stock=3)
            stream.append(SkuChanged(sku=NEW), Restocked(quantity=1))
            await session.save_changes()
        async with store.query_session() as session:
            assert await session.events.fetch_latest(Stock, OLD) is None
            assert await session.events.fetch_latest(Stock, NEW) == Stock(id=stream_id, sku=NEW, stock=4)


@baseline("nullable_natural_keys", "a_nullable_primitive_key_is_stored_and_fetched_as_its_primitive")
@baseline(
    "natural_key_caching_and_identity_map",
    "an_aggregate_whose_int_key_was_never_set_is_not_found_by_0_in_the_identity_map",
)
async def test_zero_is_a_key_and_none_is_not(make_store: MakeStore) -> None:
    async with make_store((Ticket, INLINE)) as store:
        without, never = await start(store, Opened(number=None), Noted()), await start(store, Noted())
        zero, other = await start(store, Opened(number=0)), await start(store, Opened(number=1042), Noted())
        async with store.identity_session() as session:
            await session.load_many(Ticket, [without, never])
            found = await session.batch(*(session.events.fetch_latest(Ticket, number) for number in (0, 1042, 7)))
        assert found == (Ticket(id=zero, number=0), Ticket(id=other, number=1042, notes=1), None)


@baseline(
    "natural_key_stream_identity_clash",
    "a_string_key_on_a_string_identity_store_is_refused "
    "a_wrapped_string_key_on_a_string_identity_store_is_fetched_by_key",
)
async def test_a_key_must_differ_from_stream_ids(make_store: MakeStore) -> None:
    with pytest.raises(ConfigurationError):
        make_store((PlainLabel, INLINE), stream_identity=StreamIdentity.STRING)
    async with (
        make_store((KeyedLabel, INLINE), stream_identity=StreamIdentity.STRING) as store,
        store.lightweight_session() as session,
    ):
        session.events.start_stream("stream", Listed(sku=OLD))
        await session.save_changes()
        assert await session.events.fetch_latest(KeyedLabel, OLD) == KeyedLabel(id="stream", label=OLD)
        assert (await session.events.fetch_for_writing(KeyedLabel, OLD)).id == "stream"


@baseline("natural_key_expected_version", "an_unknown_natural_key_is_at_version_zero")
@baseline(
    "natural_key_expected_version",
    "a_stale_version_leaves_the_session_as_it_was a_stale_version_in_a_batch_leaves_the_session_as_it_was",
)
@LIFECYCLES
@pytest.mark.parametrize("cached", [False, True])
async def test_a_wrong_version_changes_nothing(
    make_store: MakeStore, lifecycle: SnapshotLifecycle | None, *, cached: bool
) -> None:
    store = make_store((Product, lifecycle))
    if cached:
        store.events.cache_for_writing(Product)
    async with store:
        stream_id = await start(store, Listed(sku=OLD), Restocked(quantity=1), Restocked(quantity=1))
        async with store.lightweight_session() as session:
            events = session.events
            assert (await events.fetch_for_writing(Product, NEW, expected_version=0)).aggregate is None
            with pytest.raises(ConcurrencyError):
                await events.fetch_for_writing(Product, NEW, expected_version=1)
            with pytest.raises(ConcurrencyError):
                await events.fetch_for_writing(Product, OLD, expected_version=2)
            with pytest.raises(ConcurrencyError):
                await session.batch(events.fetch_for_writing(Product, OLD, expected_version=2))
            assert not session.pending_changes.events
            stream = await events.fetch_for_writing(Product, OLD, expected_version=3)
            stream.append(Restocked(quantity=1))
            await session.save_changes()
            state = await events.fetch_stream_state(stream_id)
            assert state is not None
            assert state.version == 4


@baseline("natural_key_resolution_races", "concurrent_claims_of_one_key_have_one_winner")
@pytest.mark.parametrize("renaming", [False, True])
async def test_one_of_many_gets_the_key(make_store: MakeStore, *, renaming: bool) -> None:
    async with make_store((Product, INLINE)) as store:
        existing = [await start(store, Listed(sku=Sku(f"other {i}"))) for i in range(4)] if renaming else []

        async def claim(stream_id: UUID | None) -> UUID | None:
            try:
                if stream_id is None:
                    return await start(store, Listed(sku=NEW))
                await append(store, stream_id, SkuChanged(sku=NEW))
            except DuplicateNaturalKeyError:
                return None
            return stream_id

        results = await asyncio.gather(*map(claim, [*existing, *[None] * 8]))
        [winner] = [stream_id for stream_id in results if stream_id is not None]
        async with store.query_session() as session:
            product = await session.events.fetch_latest(Product, NEW)
            assert product is not None
            assert (product.id, product.sku) == (winner, NEW)


@baseline("natural_key_resolution_races", "a_key_that_changes_mid_fetch_is_answered_for_one_stream")
@LIFECYCLES
@pytest.mark.parametrize("model", [Product, Stock])
@pytest.mark.parametrize("fetch", ["latest", "latest_json", "for_writing", "for_exclusive_writing", "batch"])
@pytest.mark.parametrize("change", ["moved", "given up", "archived"])
async def test_a_key_that_moves_during_a_fetch(
    make_store: MakeStore,
    monkeypatch: pytest.MonkeyPatch,
    lifecycle: SnapshotLifecycle | None,
    model: type[Product | Stock],
    fetch: str,
    change: str,
) -> None:
    owner = [] if model is Product else [(Product, INLINE)]
    async with make_store(*owner, (model, lifecycle)) as store:
        first = await start(store, Listed(sku=OLD), Restocked(quantity=1))
        second = await start(store, Listed(sku=NEW), Restocked(quantity=2))

        async def move() -> None:
            async with store.lightweight_session() as other:
                if change == "archived":
                    other.events.archive_stream(first)
                else:
                    other.events.append(first, SkuChanged(sku=Sku("third") if change == "moved" else None))
                await other.save_changes()
            if change != "given up":
                await append(store, second, SkuChanged(sku=OLD))

        find, was_found = KeyLookup.find, []

        async def find_and_move(self: KeyLookup, *args: Any) -> FoundStream | None:  # noqa: ANN401
            found = await find(self, *args)
            was_found.append(found)
            if len(was_found) == 1:
                await move()
            return found

        monkeypatch.setattr(KeyLookup, "find", find_and_move)
        async with store.lightweight_session() as session:
            events = session.events
            aggregate: Product | Stock | None
            if fetch in ("latest", "latest_json"):
                if fetch == "latest":
                    aggregate = await events.fetch_latest(model, OLD)
                else:
                    text = await events.fetch_latest_json(model, OLD)
                    aggregate = JsonSerializer(store.options.json).loads(model, text) if text else None
            else:
                fetches: dict[str, Callable[[], Awaitable[Any]]] = {
                    "for_writing": lambda: events.fetch_for_writing(model, OLD),
                    "for_exclusive_writing": lambda: events.fetch_for_exclusive_writing(model, OLD),
                }
                if fetch == "batch":
                    [stream] = await session.batch(events.fetch_for_writing(model, OLD))
                else:
                    stream = await fetches[fetch]()
                aggregate = stream.aggregate
                assert stream.id != first
                assert stream.starting_version == (0 if change == "given up" else 3)
                stream.append(Restocked(quantity=10) if aggregate else Listed(sku=OLD))
                await session.save_changes()
        assert was_found[0] == (first, 2)
        if change == "given up":
            assert aggregate is None
        elif change == "archived" and fetch.startswith("latest") and aggregate and aggregate.id == first:
            assert aggregate.stock == 1  # As it was when it had the key.
        else:
            assert aggregate is not None
            assert (aggregate.id, aggregate.sku, aggregate.stock) == (second, OLD, 2)


@baseline(
    "conjoined_tenancy_natural_key_tests",
    "same_natural_key_in_different_tenants fetch_latest_by_natural_key_is_tenant_isolated "
    "natural_key_returns_null_for_nonexistent_key_in_tenant fetch_for_writing_appends_to_correct_tenant_stream "
    "live_aggregation_with_conjoined_tenancy_and_natural_key can_create_schema_with_conjoined_tenancy_and_natural_keys "
    "schema_is_idempotent_with_conjoined_tenancy_and_natural_keys "
    "can_create_schema_with_conjoined_tenancy_archived_partitioning_and_natural_keys",
)
@baseline(
    "archived_partitioning_natural_key_tests",
    "fetch_for_writing_with_archived_partitioning natural_key_update_with_archived_partitioning",
)
@LIFECYCLES
@pytest.mark.parametrize("partitions", [False, True])
async def test_keys_of_tenants(make_store: MakeStore, lifecycle: SnapshotLifecycle | None, *, partitions: bool) -> None:
    settings = {"tenancy": TenancyStyle.CONJOINED, "partition_archived_streams": partitions}
    async with make_store((Product, lifecycle), **settings) as store:
        await store.storage.apply_all_configured_changes_to_database()
        red = await start(store, Listed(sku=OLD), tenant="red")
        blue = await start(store, Listed(sku=OLD), Restocked(quantity=5), tenant="blue")
        assert (await store.storage.create_migration()).update_sql == ""
        async with store.lightweight_session(tenant="red") as session:
            stream = await session.events.fetch_for_writing(Product, OLD)
            stream.append(Restocked(quantity=1), SkuChanged(sku=NEW))
            await session.save_changes()
        for tenant, sku, expected in (
            ("red", OLD, None),
            ("red", NEW, (red, 1)),
            ("blue", OLD, (blue, 5)),
            ("blue", NEW, None),
            ("green", OLD, None),
        ):
            async with store.query_session(tenant=tenant) as query:
                product = await query.events.fetch_latest(Product, sku)
                assert (product and (product.id, product.stock)) == expected


@baseline("natural_key_fetch_matrix", "an_unknown_key")
@baseline(
    "natural_key_fetch_many_for_writing",
    "stream_ids_work_through_the_generic_form an_empty_list_fetches_nothing a_repeated_key_is_refused",
)
async def test_many_streams_by_keys_and_ids(make_store: MakeStore, monkeypatch: pytest.MonkeyPatch) -> None:
    async with make_store((Product, INLINE)) as store, store.lightweight_session() as session:
        first, second = await start(store, Listed(sku=OLD)), await start(store, Listed(sku=NEW))
        streams = await session.events.fetch_many_for_writing(Product, [NEW, first, Sku("unknown")])
        assert [stream.id for stream in streams[:2]] == [second, first]
        assert (streams[2].aggregate, streams[2].starting_version) == (None, 0)
        with pytest.raises(ValueError, match="more than once"):
            await session.events.fetch_many_for_writing(Product, [OLD, OLD])

        def refuse(_: object) -> None:
            pytest.fail("nothing needs to be asked")

        monkeypatch.setattr(SessionConnection, "__call__", refuse)
        assert await session.events.fetch_many_for_writing(Product, []) == []


@pytest.mark.baseline(
    *(
        f"DaemonTests.Bug_4966_natural_key_update_on_projection_rebuild.{name}"
        for name in (
            "bug_4966_natural_key_should_be_updated_during_rebuild",
            "bug_5041_renaming_the_natural_key_retires_the_previous_row_inline",
            "bug_5041_the_previous_natural_key_row_is_not_resurrected_by_a_rebuild",
            "bug_5041_a_retired_natural_key_can_be_claimed_by_another_stream",
        )
    )
)
async def test_a_rebuild_keeps_to_the_last_keys(make_store: MakeStore) -> None:
    async with make_store((Product, ASYNC)) as store:
        first = await start(store, Listed(sku=OLD, name="first"))
        await append(store, first, SkuChanged(sku=NEW))
        second = await start(store, Listed(sku=OLD, name="second"))
        for rebuilds in (False, True):
            if rebuilds:
                await store.projection_daemon().rebuild(Product)
            async with (
                await psycopg.AsyncConnection.connect(store._conninfo) as connection,
                store.query_session() as session,
            ):
                rows = await connection.execute(
                    f"select natural_key_value, stream_id from {store.options.schema}.mt_natural_key_product".encode()  # noqa: S608
                )
                assert dict(await rows.fetchall()) == {"new": first, "old": second}
                for sku, name in ((OLD, "second"), (NEW, "first")):
                    product = await session.events.fetch_latest(Product, sku)
                    assert product is not None
                    assert (product.name, product.sku) == (name, sku)


@baseline(
    "natural_key_regressions",
    "fetch_for_writing_with_natural_key_with_inline_snapshot"
    ""
    " fetch_for_writing_with_natural_key_on_self_aggregating_record_with_static_source"
    " should_work_with_explicit_inline_projection",
)
@pytest.mark.parametrize("lifecycle", [None, INLINE, ASYNC])
async def test_the_first_use_is_a_fetch(make_store: MakeStore, lifecycle: SnapshotLifecycle | None) -> None:
    async with make_store((Ticket, lifecycle)) as store, store.lightweight_session() as session:
        nothing = await session.events.fetch_for_writing(Ticket, 1)
        assert nothing.aggregate is None
        stream = await start(store, Opened(number=1), Noted())
        found = await session.events.fetch_for_writing(Ticket, 1)
        assert found.aggregate == Ticket(id=stream, number=1, notes=1)


@baseline("natural_key_regressions", "rebuild_after_compaction_keeps_the_natural_key")
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_a_rebuild_after_compacting(make_store: MakeStore, lifecycle: SnapshotLifecycle) -> None:
    async with make_store((Ticket, lifecycle)) as store:
        stream = await start(store, Opened(number=1), Noted(), Noted())
        await store.projection_daemon().catch_up()
        async with store.lightweight_session() as session:
            await session.events.compact_stream(Ticket, stream)
            await session.save_changes()
        await append(store, stream, Noted())
        for _ in range(2):
            await store.projection_daemon().rebuild(Ticket)
            async with store.query_session() as session:
                assert await session.events.fetch_latest(Ticket, 1) == Ticket(id=stream, number=1, notes=3)


async def test_a_key_needs_a_projection(make_store: MakeStore) -> None:
    """.NET finds the key when it is first used, and has not stored those of earlier events."""
    async with make_store() as store, store.lightweight_session() as session:
        stream = await start(store, Opened(number=1))
        assert (await session.events.fetch_for_writing(Ticket, stream)).aggregate == Ticket(id=stream, number=1)
        with pytest.raises(ConfigurationError, match=r"live_stream_aggregation\(Ticket\)"):
            await session.events.fetch_for_writing(Ticket, 1)
