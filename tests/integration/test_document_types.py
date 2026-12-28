"""How a class becomes a document type: its table, its id, its version and its indexes."""

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Duplicate,
    Hilo,
    Index,
    IndexMethod,
    Metadata,
    Query,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases

MAPPING = "DocumentDbTests.DocumentMappingTests"
REGISTRY = "DocumentDbTests.MartenRegistryTests"
VERSIONS = "DocumentDbTests.assigning_versions_to_documents"
SHARED = "DocumentDbTests.document_storage_shared_store_regressions"
IDENTITY = "DocumentDbTests.document_identity_shared_store_regressions"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{group}.{name}" for name in names))


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    first_name: str = ""
    last_name: str = ""


class SuperUser(User):
    role: str = ""


class Numbered(BaseModel):
    id: int = 0


class Holder:
    class Special(BaseModel):
        id: UUID = Field(default_factory=uuid4)


class State[T](BaseModel):
    id: UUID = Field(default_factory=uuid4)
    value: T


class Task(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    description: str = ""


def options(**given: Any) -> StoreOptions:  # noqa: ANN401
    return StoreOptions(schema=f"types_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, **given)


@marks(
    MAPPING,
    "default_alias_for_a_type_that_is_not_nested",
    "document_aliases_are_culture_invariant",
    "default_table_name",
    "override_the_alias",
    "override_the_alias_converts_alias_to_lowercase",
    "override_the_alias_converts_table_name_to_lowercase",
    "table_name_for_document",
)
def test_names_of_tables() -> None:
    store = DocumentStore("")
    assert store.documents.mapping_for(User).table == "mt_doc_user"
    assert store.documents.mapping_for(Holder.Special).table == "mt_doc_holder_special"
    store.documents.register(Task, alias="INVOICE")
    assert store.documents.mapping_for(Task).table == "mt_doc_invoice"
    with pytest.raises(ConfigurationError, match="cannot be the name of a table; give Numbered an alias"):
        store.documents.register(Numbered, alias="with space")


@marks(
    MAPPING,
    "default_table_name_on_other_schema",
    "default_table_name_with_different_schema",
    "table_name_with_schema_for_document_on_other_schema",
    "to_table_without_subclasses_and_no_duplicated_fields",
    "to_table_columns_with_duplicated_fields",
    "to_table_columns_with_subclasses",
    "no_tenant_id_column_when_not_conjoined_tenancy",
    "add_the_tenant_id_column_when_it_is_conjoined_tenancy",
    "default_metadata_columns",
    "duplicate_a_field",
    "is_hierarchy__is_false_for_concrete_type_with_no_subclasses",
    "concrete_type_with_subclasses_is_hierarchy",
)
@pytest.mark.parametrize(
    ("settings", "more"),
    [
        ({}, set()),
        ({"duplicated": ["first_name"]}, {"first_name"}),
        ({"subclasses": [SuperUser]}, {"mt_doc_type"}),
        ({"tenancy": TenancyStyle.CONJOINED}, {"tenant_id"}),
        ({"soft_deleted": True}, {"mt_deleted", "mt_deleted_at"}),
    ],
)
async def test_columns(marten_databases: MartenDatabases, settings: dict[str, Any], more: set[str]) -> None:
    async with DocumentStore(marten_databases.empty(), chosen := options()) as store:
        store.documents.register(User, **settings)
        await store.storage.apply_all_configured_changes_to_database()
        async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:
            rows = await connection.execute(
                "select column_name from information_schema.columns where table_schema = %s and table_name = %s",
                (chosen.schema, "mt_doc_user"),
            )
            columns = {name for (name,) in await rows.fetchall()}
    assert columns == {"id", "data", "mt_last_modified", "mt_version", "mt_dotnet_type"} | more


@marks(
    REGISTRY,
    "picks_up_searchable_on_property",
    "searchable_field_is_also_indexed",
    "can_customize_the_index_on_a_searchable_field",
    "can_set_up_gin_index_on_json_data",
    "mt_last_modified_index_is_added",
    "mt_created_at_index_is_added",
    "mt_deleted_at_index_is_added",
    "tenant_id_index_is_added",
)
@marks(MAPPING, "add_the_tenant_id_index_manually_when_it_is_multi_tenancy")
async def test_indexes(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), chosen := options()) as store:
        store.documents.register(
            User,
            tenancy=TenancyStyle.CONJOINED,
            soft_deleted=True,
            metadata=[Metadata.CREATED_AT],
            duplicated=["first_name", Duplicate("last_name", indexed=False)],
            gin_index=True,
            indexes=[
                Index("first_name"),
                Index("last_name", name="mt_special"),
                Index(Metadata.LAST_MODIFIED, concurrent=True),
                Index(Metadata.CREATED_AT, concurrent=True),
                Index(Metadata.DELETED_AT, method=IndexMethod.BRIN, where="mt_deleted"),
                Index(Metadata.TENANT_ID),
            ],
        )
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:
            rows = await connection.execute(
                "select indexname, split_part(indexdef, ' USING ', 2) from pg_indexes where schemaname = %s"
                " and tablename = 'mt_doc_user'",
                (chosen.schema,),
            )
            found: dict[str, str] = dict(await rows.fetchall())
    del found["pkey_mt_doc_user_tenant_id_id"]
    assert found.pop("mt_special") == "btree (last_name)"
    assert found.pop("mt_doc_user_idx_first_name") == "btree (first_name)"
    assert sorted(found.values()) == [
        "brin (mt_deleted_at) WHERE mt_deleted",
        "btree (mt_created_at)",
        "btree (mt_deleted)",
        "btree (mt_last_modified)",
        "btree (tenant_id)",
        "gin (data jsonb_path_ops)",
    ]


@marks(
    MAPPING,
    "optimistic_versioning_is_turned_off_by_default",
    "cannot_use_a_doc_type_with_no_id",
    "cannot_use_a_doc_type_with_no_id_with_store",
    "trying_to_index_deleted_at_when_not_soft_deleted_document_throws",
    "trying_to_replace_the_hilo_settings_when_not_using_hilo_for_the_sequence_throws",
    "can_replace_hilo_def_settings",
)
@marks(
    VERSIONS,
    "no_version_member_by_default",
    "wrong_version_member",
    "set_the_version_member_through_the_fluent_interface",
)
@marks(
    IDENTITY,
    "can_override_the_identity_member_when_there_is_id_field_with_invalid_type",
    "should_not_set_id_member_property_when_new_value_has_invalid_type",
)
def test_settings_that_fit_the_class_or_not() -> None:
    class NoId(BaseModel):
        name: str = ""

    class WrongVersion(BaseModel):
        id: int = 0
        version: str = ""

    class Revised(BaseModel):
        id: int = 0
        revision: UUID | None = None

    class OddId(BaseModel):
        id: float = 0
        document_id: UUID

    documents = DocumentStore("").documents
    assert documents.mapping_for(User).concurrency is Concurrency.NONE
    with pytest.raises(ConfigurationError):
        documents.mapping_for(NoId)
    with pytest.raises(ConfigurationError, match=r"WrongVersion\.version must be of type UUID"):
        documents.register(WrongVersion, concurrency=Concurrency.OPTIMISTIC)
    documents.register(Revised, concurrency=Concurrency.OPTIMISTIC, version_field="revision")
    with pytest.raises(ConfigurationError):
        documents.mapping_for(OddId)
    documents.register(OddId, id_field="document_id")
    assert documents.id_field_of(OddId) == "document_id"
    with pytest.raises(ConfigurationError):
        documents.register(Task, indexes=[Index(Metadata.DELETED_AT)])
    with pytest.raises(ConfigurationError, match="Special does not count its ids"):
        documents.register(Holder.Special, hilo=Hilo(max_lo=3))
    documents.register(Numbered, hilo=Hilo(max_lo=33))
    assert documents.mapping_for(Numbered).hilo.max_lo == 33


LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)


@marks(
    "DocumentDbTests.soft_deletes",
    *(f"throw_not_supported_when_trying_to_query_against_non_soft_deleted_docs_{i}" for i in range(1, 5)),
)
@pytest.mark.parametrize(
    "ask",
    [
        lambda query: query.deleted_before(LONG_AGO),
        lambda query: query.deleted_since(LONG_AGO),
        lambda query: query.include_deleted(),
        lambda query: query.only_deleted(),
    ],
)
async def test_deleted_documents_of_a_type_that_removes_them(
    marten_databases: MartenDatabases, ask: Callable[[Query[User]], object]
) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store, store.query_session() as session:
        query = session.query(User)
        with pytest.raises(ConfigurationError, match="User"):
            ask(query)


@marks(
    SHARED,
    "can_create_object_name",
    "can_persist_and_load_generic_types",
    "can_persist_and_load_generic_types_nested",
    "can_persist_and_load_nested_types",
    "save_and_load_okay",
)
@pytest.mark.parametrize(
    "document",
    [
        State[dict[str, str]](value={"color": "blue"}),
        State[int](value=3),
        State[State[User]](value=State[User](value=User(first_name="Jo"))),
        Holder.Special(),
        Task(description="this is important"),
    ],
    ids=lambda document: type(document).__name__,
)
async def test_classes_with_unusual_names(marten_databases: MartenDatabases, document: Any) -> None:  # noqa: ANN401
    async with DocumentStore(marten_databases.empty(), options()) as store:
        async with store.lightweight_session() as session:
            session.store(document)
            await session.save_changes()
        async with store.query_session() as query:
            assert await query.load(type(document), document.id) == document
            assert await query.query(type(document)).to_list() == [document]


@marks(SHARED, "can_upsert_deleted_record_with_unique_key")
async def test_a_unique_value_can_be_used_again(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        store.documents.register(User, duplicated=["first_name"], indexes=[Index("first_name", unique=True)])
        old, new = User(first_name="test123"), User(first_name="test123")
        await store.bulk_insert([old])
        async with store.lightweight_session() as session:
            session.delete(old)
            session.store(new)
            await session.save_changes()
            assert await session.query(User).to_list() == [new]


class Marked(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    changed: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None


@marks(IDENTITY, "identity_map_operations_with_records_should_work")
async def test_a_changed_copy(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        first = Marked()
        async with store.lightweight_session() as session:
            session.store(first)
            await session.save_changes()
        async with store.lightweight_session() as session:
            loaded = await session.load(Marked, first.id)
            assert loaded is not None
            session.store(loaded.model_copy())
            await session.save_changes()
            again = await session.load(Marked, first.id)
        assert again is not None
        assert loaded.changed is not None
        assert again.changed is not None
        assert again.changed > loaded.changed


COUNTED = "DocumentDbTests.hilo_tests"


@marks(
    COUNTED,
    "default_values",
    "should_advance_initial_case",
    "advance_to_next_hi_from_initial_state",
    "advance_to_next_hi_several_times",
    "advance_value_from_initial_state",
    "read_from_a_single_thread_from_0_to_5000",
)
@marks("DocumentDbTests.hilo_configuration_overrides", "default_everything")
async def test_ids_in_a_row(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        documents = [Numbered() for _ in range(5000)]
        async with store.lightweight_session() as session:
            session.store(*documents)
            await session.save_changes()
        assert [document.id for document in documents] == list(range(1, 5001))


@pytest.mark.baseline(
    "DocumentDbTests.hilo_prefetch_tests.concurrent_sessions_storing_documents_get_unique_ids",
    "DocumentDbTests.mt_get_next_hi_under_contention.every_concurrent_caller_gets_a_distinct_hi_without_a_retry",
    "DocumentDbTests.hilo_regressions.generate_hilo_in_highly_concurrent_scenarios",
)
@marks(COUNTED, "is_thread_safe")
@marks("DocumentDbTests.hilo_configuration_overrides", "set_default_sequencename")
async def test_ids_of_many_writers(marten_databases: MartenDatabases) -> None:
    class Other(BaseModel):
        id: int = 0

    chosen = options(hilo=Hilo(max_lo=33, sequence_name="ID"))

    async def write(store: DocumentStore, model: type[BaseModel]) -> list[int]:
        documents: list[Any] = [model() for _ in range(100)]
        for document in documents:
            async with store.lightweight_session() as session:
                session.store(document)
                await session.save_changes()
        return [document.id for document in documents]

    conninfo = marten_databases.empty()
    async with DocumentStore(conninfo, chosen) as one, DocumentStore(conninfo, chosen) as two:
        for model in (Numbered, Other):
            await write(one, model)
        found = await asyncio.gather(*(write(store, model) for store in (one, two) for model in (Numbered, Other) * 2))
    ids = [number for each in found for number in each]
    assert len(set(ids)) == len(ids) == 800
    assert min(ids) > 200
