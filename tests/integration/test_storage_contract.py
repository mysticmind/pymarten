"""What every document type can rely on, whatever its id, versions, deletes, tenants and columns. From the
``closed_shape`` tests of ``CoreTests``."""

import json
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta
from enum import Enum
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentNotFoundError,
    DocumentSession,
    DocumentStore,
    Duplicate,
    EnumStorage,
    ForeignKey,
    Index,
    IndexCasing,
    Int64,
    JsonOptions,
    ListPartitions,
    Metadata,
    NgramIndex,
    SessionOptions,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

type Open = Callable[..., AbstractAsyncContextManager[DocumentSession]]


def baseline(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"CoreTests.closed_shape_{suite}.{name}" for name in names))


class Shade(Enum):
    LIGHT = 0
    DARK = 1


class Note(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Text(Note):
    id: str = ""  # type: ignore[assignment]


class Number(Note):
    id: int = 0  # type: ignore[assignment]


class Large(Note):
    id: Int64 = 0  # type: ignore[assignment]


class LargeId(RootModel[Int64], frozen=True):
    pass


class NoteId(RootModel[UUID], frozen=True):
    pass


class TypedLarge(Note):
    id: LargeId | None = None  # type: ignore[assignment]


class Typed(Note):
    id: NoteId = Field(default_factory=lambda: NoteId(uuid4()))  # type: ignore[assignment]


class Keyed(Note):
    id: str = ""  # type: ignore[assignment]


class Shop(Note):
    version: UUID | None = None


class Tagged(Note):
    etag: UUID | None = None


class Revised(Note):
    version: int = 0


class Marked(Note):
    changed: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None


class Soft(Note):
    pass


class Owned(Note):
    pass


class Copied(Note):
    offset: int | None = None
    shade: Shade = Shade.LIGHT


class Animal(Note):
    pass


class Cat(Animal):
    lives: int = 9


class Dog(Animal):
    breed: str = ""


class TaggedRoot(Tagged):
    pass


class TaggedChild(TaggedRoot):
    extra: str = ""


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"contract_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(enums=EnumStorage.STRING),
    )
    store = DocumentStore(marten_databases.empty(), options)
    register = store.documents.register
    register(Keyed, identity_key=True)
    register(Shop, concurrency=Concurrency.OPTIMISTIC)
    register(Tagged, concurrency=Concurrency.OPTIMISTIC, version_field="etag")
    register(TaggedRoot, subclasses=[TaggedChild], concurrency=Concurrency.OPTIMISTIC, version_field="etag")
    register(Revised, concurrency=Concurrency.REVISIONS)
    register(Soft, soft_deleted=True)
    register(Owned, tenancy=TenancyStyle.CONJOINED)
    register(Copied, duplicated=["offset", "shade"])
    register(Animal, subclasses=[Cat, Dog])
    async with store:
        yield store


@pytest.fixture(params=["lightweight_session", "identity_session", "dirty_tracked_session"])
def opened(store: DocumentStore, request: pytest.FixtureRequest) -> Open:
    found: Open = getattr(store, request.param)
    return found


async def save(store: DocumentStore, *documents: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(*documents)
        await session.save_changes()


async def names(store: DocumentStore, model: type[Note], tenant: str | None = None) -> list[str]:
    async with store.query_session(tenant=tenant) as session:
        return await session.query(model).order_by(fields(model).name).select(fields(model).name).to_list()


@baseline(
    "storage_spike_tests",
    "delete_via_session_removes_the_row",
    "linq_query_returns_documents_persisted_via_closed_shape_storage",
    "store_save_load_round_trip",
    "upsert_overwrites_on_second_store_of_same_id",
)
@baseline(
    "storage_operations_tests",
    "insert_persists_a_new_document",
    "insert_throws_when_id_already_exists",
    "update_persists_changes_to_an_existing_document",
    "update_throws_when_no_row_with_the_id_exists",
    "upsert_works_for_both_new_and_existing_documents",
)
@baseline(
    "storage_string_id_tests",
    "insert_throws_on_collision_for_string_keys",
    "linq_query_works_on_string_keyed_document",
    "store_and_load_string_keyed_document",
)
@baseline("default_path_tests", "default_path_round_trips_a_supported_document")
@baseline("id_strategies_tests", "strong_typed_guid_id_round_trips")
@baseline(
    "delete_tests",
    "delete_by_document_works",
    "delete_by_id_removes_the_row_for_remove_style",
    "delete_where_removes_matching_rows",
    "delete_with_strong_typed_id_unwraps_to_inner",
)
@pytest.mark.parametrize("model", [Note, Text, Number, Typed])
async def test_ways_to_save(store: DocumentStore, opened: Open, model: type[Note]) -> None:
    ids: dict[type[Note], Any] = {Text: "ab", Number: (7, 8)}
    document, missing = (
        model.model_validate({"name": name, **({"id": ids[model][i]} if model in ids else {})})
        for i, name in enumerate("ab")
    )
    async with opened() as session:
        session.insert(document)
        await session.save_changes()
    async with store.query_session() as query:
        assert await query.load(model, document.id) == document
    async with opened() as session:
        session.update(document.model_copy(update={"name": "updated"}))
        await session.save_changes()
    assert await names(store, model) == ["updated"]
    async with opened() as session:
        session.insert(document)
        with pytest.raises(DocumentAlreadyExistsError):
            await session.save_changes()
    async with opened() as session:
        session.update(missing)
        with pytest.raises(DocumentNotFoundError):
            await session.save_changes()
    async with opened() as session:
        session.store(document, missing)
        await session.save_changes()
    assert await names(store, model) == ["a", "b"]
    async with opened() as session:
        session.delete(document)
        await session.save_changes()
        assert await session.load(model, document.id) is None
        session.delete(model, missing.id)
        await session.save_changes()
        session.store(document, missing)
        await session.save_changes()
        session.delete_where(model, fields(model).name == "a")
        await session.save_changes()
    assert await names(store, model) == ["b"]


@baseline(
    "id_strategies_tests",
    "hilo_int_assigns_a_positive_id_on_store",
    "hilo_int_round_trips",
    "hilo_long_assigns_a_positive_id_on_store",
    "identity_key_assigns_alias_slash_sequence",
    "strong_typed_long_id_advances_via_hilo",
)
@baseline("default_path_tests", "default_path_round_trips_int_id_doc_via_HiLo")
@baseline("bulk_loader_tests", "bulk_insert_auto_assigns_hilo_int_ids")
@pytest.mark.parametrize("model", [Number, Large, TypedLarge, Keyed])
async def test_assigned_ids(store: DocumentStore, opened: Open, model: type[Note]) -> None:
    documents = [model(name=name) for name in "ab"]
    async with opened() as session:
        session.store(*documents)
        await session.save_changes()
        for document in documents:
            assert await session.load(model, document.id) == document
    bulk = [model(name=name) for name in "cd"]
    await store.bulk_insert(bulk)
    assert await names(store, model) == ["a", "b", "c", "d"]
    ids: list[Any] = [document.id for document in documents + bulk]
    if model is Keyed:
        assert all(text.startswith("keyed/") for text in ids)
        ids = [int(text.removeprefix("keyed/")) for text in ids]
    numbers = [each.root if isinstance(each, LargeId) else each for each in ids]
    assert numbers[0] > 0
    assert numbers == sorted(set(numbers))


@baseline("storage_string_id_tests", "store_throws_when_id_is_null_or_empty")
async def test_an_empty_id(opened: Open) -> None:
    async with opened() as session:
        with pytest.raises(ConfigurationError, match="needs an id"):
            session.store(Text(name="a"))


@baseline(
    "storage_styles_tests",
    "dirty_tracking_session_persists_in_place_modifications_to_loaded_docs",
    "identity_map_session_returns_same_instance_on_repeated_loads",
    "identity_session_load_returns_session_stored_instance_without_db_hit",
    "lightweight_session_returns_fresh_instance_on_repeated_loads",
    "query_session_resolves_via_query_only_storage",
)
@baseline("storage_string_id_tests", "identity_session_returns_same_instance_for_string_keys")
@pytest.mark.parametrize("document", [Note(name="a"), Text(id="a", name="a")])
async def test_which_object_is_found(store: DocumentStore, opened: Open, document: Note) -> None:
    model, style = type(document), opened.__name__
    await save(store, document)
    async with opened() as session:
        first, second = await session.load(model, document.id), await session.load(model, document.id)
        assert first is not None
        assert first == second
        assert (first is second) == (style != "lightweight_session")
        first.name = "changed"
        await session.save_changes()
        new = model.model_validate({"id": uuid4() if model is Note else "new"})
        session.store(new)
        before = session.request_count
        if style != "lightweight_session":
            assert await session.load(model, new.id) is new
            assert session.request_count == before
    assert await names(store, model) == ["changed" if style == "dirty_tracked_session" else "a"]


@baseline(
    "optimistic_concurrency_tests",
    "concurrent_update_from_stale_version_throws",
    "explicit_update_throws_when_id_is_missing",
    "insert_collision_throws_DocumentAlreadyExists_even_under_optimistic",
    "insert_then_load_then_update_round_trips_the_version",
    "overwrite_bypasses_the_version_check",
    "update_without_a_prior_load_throws",
    "version_member_is_assigned_after_insert",
    "version_member_is_populated_on_load",
)
@baseline(
    "optimistic_concurrency_mapped_member_tests",
    "concurrency_checks_disabled_still_bypasses_the_mapped_member",
    "mapped_version_member_of_empty_guid_is_rejected_like_a_blind_write",
    "mapped_version_member_on_a_subclass_uses_the_root_storage",
    "mapped_version_member_should_be_used_as_the_expected_version_on_store",
    "marker_interface_version_round_trips_in_a_fresh_session",
    "stale_mapped_version_member_is_rejected",
    "stale_mapped_version_member_on_a_subclass_is_rejected",
)
@baseline("storage_metadata_tests", "version_changes_on_each_write", "version_member_is_populated_after_load")
@pytest.mark.parametrize("model", [Shop, Tagged, TaggedChild])
async def test_versions(store: DocumentStore, opened: Open, model: type[Note]) -> None:
    field = "version" if model is Shop else "etag"
    document = model(name="v1")
    async with opened() as session:
        session.insert(document)
        await session.save_changes()
    first = getattr(document, field)
    assert isinstance(first, UUID)
    async with opened() as session:  # The document knows its version, also in another session.
        document.name = "v2"
        session.store(document)
        await session.save_changes()
    assert getattr(document, field) != first
    async with store.query_session() as query:
        loaded = await query.load(model, document.id)
        assert loaded == document
        assert loaded is not None

    async def refused(change: str, wrong: Note, error: type[Exception]) -> None:
        async with opened() as session:
            getattr(session, change)(wrong)
            with pytest.raises(error):
                await session.save_changes()

    stale = model.model_validate({"id": document.id, "name": "stale", field: uuid4()})
    blind = model.model_validate({"id": document.id, "name": "blind"})
    for change in ("store", "update"):
        await refused(change, stale, ConcurrencyError)
        await refused(change, blind, ConcurrencyError)
    await refused("insert", blind, DocumentAlreadyExistsError)
    await refused("update", model(name="missing"), (ConcurrencyError, DocumentNotFoundError))  # type: ignore[arg-type]
    async with opened() as slow, opened() as quick:
        for session, name in ((slow, "slow"), (quick, "quick")):
            mine = await session.load(model, document.id)
            assert mine is not None
            mine.name = name
            session.store(mine)
        await quick.save_changes()
        with pytest.raises(ConcurrencyError):
            await slow.save_changes()
    assert await names(store, model) == ["quick"]
    async with opened(options=SessionOptions(check_versions=False)) as session:
        session.store(model.model_validate({"id": document.id, "name": "forced", field: uuid4()}))
        await session.save_changes()
    assert await names(store, model) == ["forced"]


@baseline(
    "numeric_revisions_tests",
    "auto_increment_advances_revision_on_each_subsequent_save",
    "auto_increment_assigns_revision_one_to_a_brand_new_row",
    "explicit_update_revision_higher_than_current_succeeds",
    "explicit_update_revision_lower_or_equal_throws",
    "insert_collision_throws_DocumentAlreadyExists_under_numeric",
    "revision_member_is_populated_on_load",
    "try_update_revision_silently_skips_when_violating",
)
async def test_revisions(store: DocumentStore, opened: Open) -> None:
    key = uuid4()

    async def current() -> tuple[str, int]:
        async with store.query_session() as query:
            found = await query.load(Revised, key)
        assert found is not None
        return found.name, found.version

    async def change(name: str, method: str, *revision: int) -> None:
        async with opened() as session:
            getattr(session, method)(Revised(id=key, name=name), *revision)
            await session.save_changes()

    for expected in (1, 2):
        await change(f"v{expected}", "store")
        assert await current() == (f"v{expected}", expected)
    for revision in (1, 2):
        with pytest.raises(ConcurrencyError):
            await change("wrong", "update_revision", revision)
        await change("wrong", "try_update_revision", revision)
    with pytest.raises(DocumentAlreadyExistsError):
        await change("wrong", "insert")
    assert await current() == ("v2", 2)
    await change("v9", "update_revision", 9)
    await change("v11", "try_update_revision", 11)
    assert await current() == ("v11", 11)


@baseline(
    "soft_delete_tests",
    "delete_soft_deletes_instead_of_removing_the_row",
    "fresh_documents_are_not_soft_deleted",
    "linq_queries_exclude_deleted_rows_by_default",
    "linq_query_can_include_deleted_via_MaybeDeleted",
    "re_saving_a_soft_deleted_document_undeletes_it",
)
@baseline("delete_tests", "soft_delete_hard_delete_removes_the_row")
@baseline("bulk_loader_tests", "bulk_insert_into_soft_delete_table_defaults_to_alive")
async def test_soft_deletes(store: DocumentStore, opened: Open) -> None:
    kept, deleted = Soft(name="kept"), Soft(name="deleted")
    await store.bulk_insert([kept, deleted])

    async def everything() -> dict[str, bool]:
        async with store.query_session() as query:
            found = await query.query(Soft).include_deleted().to_list()
            states = [await query.metadata_for(each) for each in found]
        return {each.name: state is not None and state.deleted for each, state in zip(found, states, strict=True)}

    assert await everything() == {"kept": False, "deleted": False}
    async with opened() as session:
        session.delete(deleted)
        await session.save_changes()
    assert await names(store, Soft) == ["kept"]
    assert await everything() == {"kept": False, "deleted": True}
    await save(store, deleted)
    assert await names(store, Soft) == ["deleted", "kept"]
    async with opened() as session:
        session.hard_delete(deleted)
        await session.save_changes()
    assert await everything() == {"kept": False}


@baseline(
    "storage_tenancy_tests",
    "same_id_can_exist_in_two_different_tenants",
    "store_and_load_round_trips_within_a_tenant",
    "update_is_scoped_to_the_tenant",
    "update_throws_when_row_exists_only_in_a_different_tenant",
)
@baseline("delete_tests", "delete_with_conjoined_tenancy_is_scoped")
async def test_tenants(store: DocumentStore, opened: Open) -> None:
    key, only = uuid4(), Owned(name="only a")
    await save(store, Owned(id=key, name="a"), only, tenant="a")
    await save(store, Owned(id=key, name="b"), tenant="b")
    async with opened(tenant="b") as session:
        assert await session.load(Owned, only.id) is None
        session.update(Owned(id=key, name="b2"))
        await session.save_changes()
    async with opened(tenant="b") as session:
        session.update(only)
        with pytest.raises(DocumentNotFoundError):
            await session.save_changes()
    assert (await names(store, Owned, "a"), await names(store, Owned, "b")) == (["a", "only a"], ["b2"])
    async with opened(tenant="a") as session:
        session.delete(Owned, key)
        await session.save_changes()
    assert (await names(store, Owned, "a"), await names(store, Owned, "b")) == (["only a"], ["b2"])


@baseline(
    "duplicated_fields_tests",
    "duplicated_column_can_filter_via_index_friendly_predicate",
    "duplicated_column_named_after_reserved_keyword_is_quoted_on_write",
    "duplicated_column_round_trips_via_query",
    "duplicated_enum_member_is_written_as_string_when_AsString",
    "null_member_value_writes_DBNull_to_the_column",
)
async def test_columns_of_fields(store: DocumentStore, marten_databases: MartenDatabases) -> None:
    document, c = Copied(offset=1, shade=Shade.DARK), fields(Copied)

    def columns() -> tuple[Any, ...] | None:
        with psycopg.connect(marten_databases.empty()) as connection:
            table = sql.Identifier(store.options.schema, "mt_doc_copied")
            return connection.execute(sql.SQL('select "offset", shade from {}').format(table)).fetchone()

    await save(store, document)
    assert columns() == (1, "Dark")
    await save(store, document.model_copy(update={"offset": None}))
    assert columns() == (None, "Dark")
    await store.bulk_insert([document.model_copy(update={"offset": 3})], BulkInsertMode.OVERWRITE_EXISTING)
    await store.bulk_insert([document.model_copy(update={"offset": 4})], BulkInsertMode.IGNORE_DUPLICATES)
    async with store.query_session() as session:
        found = session.query(Copied).where(c.offset == 3, c.shade == Shade.DARK)
        assert "d.data" not in (await found.to_command()).sql.partition(" where ")[2]
        assert (await found.one()).id == document.id


@baseline(
    "hierarchy_tests",
    "root_query_returns_polymorphic_instances",
    "subclass_load_by_id_returns_null_for_wrong_subclass",
    "subclass_query_filters_by_discriminator",
    "subclass_round_trips_via_root_storage",
)
@baseline(
    "bulk_loader_tests", "bulk_insert_supports_hierarchical_root_polymorphic", "bulk_insert_round_trips_guid_id_docs"
)
@pytest.mark.parametrize("bulk", [False, True])
async def test_hierarchies(store: DocumentStore, *, bulk: bool) -> None:
    documents = [Animal(name="a"), Cat(name="b", lives=7), Dog(name="c", breed="pug")]
    await (store.bulk_insert(documents) if bulk else save(store, *documents))
    async with store.query_session() as session:
        assert await session.query(Animal).order_by(fields(Animal).name).to_list() == documents
        assert await session.query(Cat).to_list() == [documents[1]]
        assert await session.load(Dog, documents[2].id) == await session.load(Animal, documents[2].id) == documents[2]
        assert await session.load(Cat, documents[2].id) is None


@baseline(
    "storage_metadata_tests",
    "last_modified_server_side_timestamp_is_written_and_round_trips",
    "linq_query_works_with_metadata_columns_present",
    "store_and_load_with_default_metadata_columns_enabled",
)
async def test_time_of_the_last_change(store: DocumentStore) -> None:
    await save(store, Marked(name="a"))
    async with store.query_session() as session:
        found = await session.query(Marked).where(fields(Marked).name == "a").one()
        assert found.changed is not None
        assert abs(found.changed - datetime.now(UTC)) < timedelta(minutes=1)


@baseline(
    "streaming_tests",
    "find_json_by_id_returns_null_for_missing_doc",
    "find_json_by_id_returns_raw_json",
    "load_many_async_returns_in_request_order_when_present",
    "query_streams_many_results_via_linq",
)
async def test_json(store: DocumentStore) -> None:
    documents = [Note(name=name) for name in "abc"]
    await save(store, *documents)
    expected = [{"Id": str(each.id), "Name": each.name} for each in documents]
    async with store.query_session() as session:
        assert json.loads(await session.load_json(Note, documents[0].id) or "") == expected[0]
        assert await session.load_json(Note, uuid4()) is None
        found = await session.load_many(Note, [each.id for each in documents])
        assert sorted(each.name for each in found) == ["a", "b", "c"]
        query = session.query(Note).order_by(fields(Note).name)
        assert json.loads(await query.json().to_text()) == expected


class Booking(BaseModel):
    """Whose fields have names that mean something in SQL."""

    id: UUID = Field(default_factory=uuid4)
    user: UUID | None = None
    order: int = 0
    limit: int = 0
    group: str = ""
    end: str = ""
    desc: str = ""


@pytest.mark.parametrize("partitioned", [False, True])
@pytest.mark.parametrize("later", [False, True])
async def test_columns_with_reserved_names(
    marten_databases: MartenDatabases, *, partitioned: bool, later: bool
) -> None:
    b, schema, conninfo = fields(Booking), f"reserved_{uuid4().hex}", marten_databases.empty()
    options = StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE)
    user, booking = Note(name="Ann"), Booking(order=1, limit=5, group="a", end="x")
    booking.user = user.id
    if later:  # The columns are added to rows that exist.
        async with DocumentStore(conninfo, options) as first:
            await save(first, Booking(order=1, group="a"), Booking(order=2, group="b"))
    for _ in range(2):
        store = DocumentStore(conninfo, options)
        store.documents.register(
            Booking,
            duplicated=["order", "limit", "group", Duplicate("desc", not_null=True)],
            indexes=[
                Index("order", "group", name="by_order"),
                Index("limit", include=["order"], descending=True),
                Index("end", casing=IndexCasing.LOWER),
                NgramIndex("desc"),
            ],
            foreign_keys=[ForeignKey("user", Note)],
            partition_by=ListPartitions("group", {"a": "a"}) if partitioned else None,
        )
        async with store:
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
            await save(store, user, booking.model_copy())
            await store.bulk_insert([booking.model_copy(update={"limit": 6})], BulkInsertMode.OVERWRITE_EXISTING)
            async with store.lightweight_session() as session:
                session.patch(Booking, booking.id).set(b.order, 7)
                await session.save_changes()
                assert await session.query(Booking).where(b.order == 7, b.limit == 6).count() == 1
                session.update(Booking(id=booking.id, order=8, limit=9, group="a", user=user.id))
                await session.save_changes()
                found = session.query(Booking).where(b.order == 8, b.user == user.id).order_by(b.limit, b.order)
                assert [each.id for each in await found.to_list()] == [booking.id]
                assert await session.query(Booking).where(b.group == "a").max(b.limit) == 9
                session.store(Booking(id=booking.id, group="b", order=9))  # Into another partition
                await session.save_changes()
                moved = await session.query(Booking).where(b.id == booking.id).to_list()
                assert [each.order for each in moved] == [9]
