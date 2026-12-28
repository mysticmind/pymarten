"""Settings of indexes and foreign keys that end up in the database as they are given, and stay so."""

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    CascadeAction,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentStore,
    ForeignKey,
    FullTextIndex,
    GinIndex,
    Index,
    StoreOptions,
    TenancyStyle,
    TextWeight,
    fields,
    text_search,
)
from tests.database import MartenDatabases

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class Voucher(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    code: str | None = None
    customer_id: UUID | None = None
    redeemed_at: datetime | None = None


class Achievement(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    title: str = ""
    tagline: str | None = None
    description: str | None = None


class Line(BaseModel):
    item_name: str = ""


class Part(BaseModel):
    lines: list[Line] = []


class Order(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    lines: list[Line] = []
    part: Part = Part()


class Owner(BaseModel):
    some_id: UUID = Field(default_factory=uuid4)


class Pet(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    owner_id: UUID | None = None
    sitter_id: UUID | None = None


class Extra(BaseModel):
    some_id: UUID = Field(default_factory=uuid4)
    note: str = ""


@pytest.fixture
def options() -> StoreOptions:
    return StoreOptions(schema=f"options_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)


async def definitions(conninfo: str, schema: str, what: str) -> dict[str, str]:
    """Of what is in the schema now."""
    queries = {
        "indexes": "select indexname, indexdef from pg_indexes where schemaname = %s",
        "keys": "select conname, pg_get_constraintdef(oid) from pg_constraint"
        " where contype = 'f' and connamespace = %s::regnamespace",
    }
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        rows = await connection.execute(queries[what].encode(), (schema,))
        return dict(await rows.fetchall())


async def settle(store: DocumentStore) -> None:
    """Create everything, and see that there is nothing left to change."""
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()


@marks("index_option_samples", "more_index_options", "collation")
async def test_options_of_indexes(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    conninfo = marten_databases.empty()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(
            Voucher,
            duplicated=["redeemed_at"],
            indexes=[
                Index("code", unique=True, nulls_distinct=False, include=["redeemed_at"], name="codes"),
                Index("customer_id", descending=True, nulls_first=False, fill_factor=80, name="customers"),
                Index("code", collation="C", name="collated"),
            ],
        )
        await settle(store)
        found = await definitions(conninfo, options.schema, "indexes")
        assert found["codes"].endswith("(((data ->> 'Code'::text))) INCLUDE (redeemed_at) NULLS NOT DISTINCT")
        assert found["customers"].endswith("DESC NULLS LAST) WITH (fillfactor='80')")
        assert 'COLLATE "C"' in found["collated"]
        async with store.lightweight_session() as session:
            session.store(Voucher(), Voucher())
            with pytest.raises(DocumentAlreadyExistsError):
                await session.save_changes()


@marks(
    "weighted_full_text_index",
    "the_index_is_built_over_a_pre_weighted_vector",
    "a_document_with_a_null_member_still_indexes_its_other_members",
    "a_weighted_index_with_no_members_is_refused",
)
async def test_an_index_with_weights(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    conninfo = marten_databases.empty()
    weights = {"title": TextWeight.A, "tagline": TextWeight.B, "description": TextWeight.C}
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Achievement, indexes=[FullTextIndex(weights, name="weighted")])
        await settle(store)
        found = (await definitions(conninfo, options.schema, "indexes"))["weighted"]
        assert found.count("setweight(") == 3
        async with store.lightweight_session() as session:
            session.store(achievement := Achievement(title="Dragonslayer"))
            await session.save_changes()
            search = text_search(fields(Achievement), "Dragonslayer")
            assert await session.query(Achievement).where(search).to_list() == [achievement]
    with pytest.raises(ConfigurationError, match="weights only matter"):
        FullTextIndex({})


@marks(
    "gin_index_on_json_data_member", "generates_expression_gin_index_ddl", "nested_member_paths_walk_the_arrow_chain"
)
async def test_an_index_on_a_list(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    conninfo = marten_databases.empty()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Order, indexes=[GinIndex("lines"), GinIndex("part.lines")])
        await settle(store)
        found = await definitions(conninfo, options.schema, "indexes")
        ends = {definition.partition(" USING ")[2] for definition in found.values()}
        assert "gin (((data -> 'Lines'::text)) jsonb_path_ops)" in ends
        assert "gin ((((data -> 'Part'::text) -> 'Lines'::text)) jsonb_path_ops)" in ends


@marks("index_option_samples", "foreign_key_update_action")
@marks(
    "foreign_key_regressions",
    "save",
    "can_build_the_fk_correctly",
    "the_schema_applies_at_the_real_identifier_limit_with_a_custom_name",
)
async def test_foreign_keys(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    conninfo, long = marten_databases.empty(), "k" * 63
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Owner, id_field="some_id")
        store.documents.register(
            Pet,
            foreign_keys=[
                ForeignKey("owner_id", Owner, on_delete=CascadeAction.SET_NULL, on_update=CascadeAction.CASCADE),
                ForeignKey("sitter_id", Owner, name=long),
            ],
        )
        await settle(store)
        found = await definitions(conninfo, options.schema, "keys")
        assert found.pop(long).startswith("FOREIGN KEY (sitter_id)")
        [other] = found.values()
        assert other.endswith("mt_doc_owner(id) ON UPDATE CASCADE ON DELETE SET NULL")
        async with store.lightweight_session() as session:
            session.store(Pet())
            await session.save_changes()


@marks(
    "configuring_foreign_key_fields",
    "should_allow_foreign_key_on_id_field",
    "should_not_include_tenant_id_in_foreign_key_from_tenanted_doc_to_not_tenanted_doc",
)
async def test_foreign_keys_of_ids_and_of_tenants(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    conninfo = marten_databases.empty()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Owner, id_field="some_id")
        store.documents.register(Extra, id_field="some_id", foreign_keys=[ForeignKey("some_id", Owner)])
        store.documents.register(Pet, tenancy=TenancyStyle.CONJOINED, foreign_keys=[ForeignKey("owner_id", Owner)])
        await settle(store)
        found = await definitions(conninfo, options.schema, "keys")
    assert sorted(found.values()) == [
        f"FOREIGN KEY (id) REFERENCES {options.schema}.mt_doc_owner(id)",
        f"FOREIGN KEY (owner_id) REFERENCES {options.schema}.mt_doc_owner(id)",
    ]


@marks(
    "using_natural_identity_keys",
    "can_persist_with_natural_key",
    "can_override_the_identity_member_with_the_fluent_interface",
    "finds_the_right_id_member_for_doc_with_both_id_column_and_identity_attribute",
)
async def test_another_field_as_the_id(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    class Natural(BaseModel):
        id: str = "not this one"
        name: str
        value: Any = None

    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Natural, id_field="name")
        async with store.lightweight_session() as session:
            session.store(document := Natural(name="somebody"))
            await session.save_changes()
            assert await session.load(Natural, "somebody") == document
            assert await session.load(Natural, "not this one") is None


@marks(
    "CombGuidIdGenerationTests",
    "generate_lots_of_guids",
    "When_ids_are_generated_the_first_id_should_be_less_than_the_second",
    "When_documents_are_stored_after_each_other_then_the_first_id_should_be_less_than_the_second",
)
async def test_generated_ids_sort_by_time(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    class Plain(BaseModel):
        id: UUID | None = None

    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        documents = [Plain() for _ in range(1000)]
        session.store(*documents)
        await session.save_changes()
        ids = [document.id for document in documents if document.id]
        assert len(set(ids)) == 1000
        assert ids == sorted(ids)
        assert await session.query(Plain).select(fields(Plain).id).order_by(fields(Plain).id).to_list() == ids
