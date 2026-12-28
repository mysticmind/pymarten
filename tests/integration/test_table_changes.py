"""One setting after another is introduced for a document type that has documents already."""

from datetime import UTC, date, datetime
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentStore,
    Duplicate,
    ForeignKey,
    FullTextIndex,
    GinIndex,
    Index,
    IndexCasing,
    IndexMethod,
    Metadata,
    NgramIndex,
    StoreOptions,
    TextWeight,
)
from tests.database import MartenDatabases
from tests.loose import fields

SCHEMA = "DocumentDbTests.schema_migration_regressions"
INDEXES = "DocumentDbTests.index_regressions"
COMPUTED = "DocumentDbTests.computed_indexes"
DUPLICATED = "DocumentDbTests.duplicated_field_regressions"
FIELD = "DocumentDbTests.duplicated_field"
KEYS = "DocumentDbTests.foreign_key_regressions"
GIN = "DocumentDbTests.gin_index_on_json_data_member"
WEIGHTED = "DocumentDbTests.weighted_full_text_index"


class Boss(BaseModel):
    name: str = ""
    number: int = 0
    since: date | None = None


class Person(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    first_name: str = ""
    last_name: str | None = None
    number: int = 0
    born_on: date = date(1990, 5, 1)
    seen_at: datetime = datetime(2024, 1, 1, tzinfo=UTC)
    parent_id: UUID | None = None
    tags: list[str] = []
    boss: Boss | None = None


class Manager(Person):
    level: int = 0


p = fields(Person)


def new_store(conninfo: str, schema: str, **settings: Any) -> DocumentStore:  # noqa: ANN401
    store = DocumentStore(conninfo, StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE))
    store.documents.register(Person, **settings)
    return store


SETTINGS: dict[str, dict[str, Any]] = {
    "nothing": {},
    "index": {"indexes": [Index("first_name")]},
    "lower": {"indexes": [Index("first_name", casing=IndexCasing.LOWER), Index("last_name", casing=IndexCasing.LOWER)]},
    "upper": {"indexes": [Index("first_name", casing=IndexCasing.UPPER), Index("last_name", casing=IndexCasing.UPPER)]},
    "several": {"indexes": [Index("parent_id", "number"), Index("first_name", "last_name", casing=IndexCasing.UPPER)]},
    "moments": {"indexes": [Index("seen_at", descending=True), Index("born_on"), Index("boss.since")]},
    "lists": {"indexes": [Index("tags"), Index("number", "tags")]},
    "named": {"indexes": [Index("last_name", name="mt_banana_index")]},
    "gin": {"gin_index": True, "indexes": [GinIndex("tags"), GinIndex("boss")]},
    "searches": {
        "indexes": [
            FullTextIndex({"first_name": TextWeight.A, "last_name": TextWeight.B, "boss.name": TextWeight.C}),
            NgramIndex("first_name"),
        ]
    },
    "deep": {"duplicated": ["boss.name", "boss.number", "boss.since"]},
    "two unique": {
        "duplicated": ["first_name", "last_name"],
        "indexes": [Index("first_name", "last_name", unique=True, nulls_distinct=True)],
    },
    "list column": {"duplicated": [Duplicate("tags", type="text[]")]},
    "hashed": {"duplicated": ["first_name"], "indexes": [Index("first_name", method=IndexMethod.HASH, name="idx_foo")]},
    "key": {"foreign_keys": [ForeignKey("parent_id", Person)]},
    "subclass": {"subclasses": [Manager]},
    "alias": {"alias": "alias_name", "foreign_keys": [ForeignKey("parent_id", Person)]},
}


@pytest.mark.baseline(
    f"{SCHEMA}.schema_validation_should_succeed_when_document_has_index",
    f"{SCHEMA}.schema_validation_should_succeed_when_document_has_index_to_upper",
    f"{SCHEMA}.schema_validation_should_succeed_when_document_has_index_to_lower",
    f"{SCHEMA}.schema_validation_should_succeed_when_document_has_foreign_key",
    f"{SCHEMA}.should_add_a_missing_doc_type_column_in_patch",
    f"{SCHEMA}.does_not_recreate_the_table",
    f"{INDEXES}.can_work_after_adding_a_new_index_and_dropping_an_existing_one",
    f"{INDEXES}.should_be_able_to_migrate_schema_with_multiple_schema_changes",
    f"{INDEXES}.do_not_recreate_index_if_not_changed",
    f"{DUPLICATED}.works_just_fine_on_the_first_cut",
    f"{COMPUTED}.smoke_test",
    f"{COMPUTED}.specify_a_deep_index",
    f"{COMPUTED}.create_multi_property_index",
    f"{COMPUTED}.create_multi_property_string_index_with_casing",
    f"{COMPUTED}.creating_index_using_date_should_work",
    f"{COMPUTED}.create_index_with_custom_name",
    f"{COMPUTED}.patch_if_missing",
    f"{COMPUTED}.create_index_on_collection",
    f"{COMPUTED}.create_multi_index_including_collection",
    f"{GIN}.database_round_trip_is_idempotent",
    f"{GIN}.whole_document_gin_index_after_a_member_index_keeps_both",
    f"{GIN}.whole_document_gin_index_before_a_member_index_keeps_both",
    f"{WEIGHTED}.the_index_is_actually_created_in_postgresql",
    f"{WEIGHTED}.a_weighted_index_round_trips_with_no_drift",
)
@pytest.mark.parametrize("name", [name for name in SETTINGS if name != "alias"])
async def test_changes(marten_databases: MartenDatabases, name: str) -> None:
    conninfo, schema = marten_databases.empty(), f"changes_{uuid4().hex}"
    parent = Person(first_name="Ann", last_name="Lee", tags=["a", "b"], boss=Boss(name="Zoe", number=7))
    people = [parent, Person(first_name="Bob", parent_id=parent.id)]
    async with new_store(conninfo, schema) as store, store.lightweight_session() as session:
        session.store(*people)
        await session.save_changes()
    # Once a table has a class for each document, that is never dropped.
    steps = ["nothing", name, name] if name == "subclass" else ["nothing", name, "upper", name, "nothing"]
    for step in steps:
        async with new_store(conninfo, schema, **SETTINGS[step]) as store:
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
        async with new_store(conninfo, schema, **SETTINGS[step]) as store:
            again = await store.storage.apply_all_configured_changes_to_database()
            assert not again.updates
            assert not again.indexes
            async with store.query_session() as session:
                assert await session.query(Person).order_by(p.first_name).to_list() == people
                assert await session.query(Person).where(p.first_name == "Ann").to_list() == [parent]


@pytest.mark.baseline(
    f"{DUPLICATED}.when_enum_is_null_due_to_nesting",
    f"{DUPLICATED}.when_field_is_not_null_due_to_nesting",
    f"{DUPLICATED}.when_field_is_null_due_to_nesting",
    f"{DUPLICATED}.when_bulk_inserting_and_field_is_null_due_to_nesting",
    f"{DUPLICATED}.can_query_on_duplicated_datetimeoffset_field",
    f"{DUPLICATED}.there_should_be_no_error",
    f"{FIELD}.can_bulk_insert_document_with_duplicated_field_with_null_constraint",
    f"{FIELD}.duplicate_and_search_off_of_deep_accessor_by_number",
    f"{FIELD}.duplicate_and_search_off_of_deep_accessor_by_date",
    f"{KEYS}.should_be_able_to_filter_with_null_value",
    f"{KEYS}.should_be_able_to_filter_with_null_value_and_not_equals",
)
@pytest.mark.parametrize("bulk", [False, True])
async def test_columns_without_a_value(marten_databases: MartenDatabases, *, bulk: bool) -> None:
    since = date(2020, 2, 2)
    parent = Person(first_name="Ann", boss=Boss(name="Zoe", number=7, since=since))
    child = Person(first_name="Bob", parent_id=parent.id, seen_at=datetime(2023, 1, 1, tzinfo=UTC))
    async with new_store(
        marten_databases.empty(),
        f"changes_{uuid4().hex}",
        duplicated=["boss.name", "boss.number", "boss.since", "seen_at"],
        foreign_keys=[ForeignKey("parent_id", Person)],
        concurrency=Concurrency.OPTIMISTIC,
    ) as store:
        if bulk:
            await store.bulk_insert([parent, child])
        async with store.lightweight_session() as session:
            if not bulk:
                session.store(parent, child)
                await session.save_changes()
            query = session.query(Person)
            for conditions, expected in (
                ([p.boss.number == 7], [parent]),
                ([p.boss.since == since], [parent]),
                ([p.boss.name.is_(None)], [child]),
                ([p.boss.number.is_(None), p.first_name == "Bob"], [child]),
                ([p.parent_id.is_(None)], [parent]),
                ([p.parent_id.is_not(None)], [child]),
                ([p.seen_at < datetime(2023, 6, 1, tzinfo=UTC)], [child]),
            ):
                filtered = query.where(*conditions)
                assert "d.data -" not in (await filtered.to_command()).sql.replace("d.data ->> 'FirstName'", "")
                assert await filtered.to_list() == expected
            assert await query.min(p.seen_at) == child.seen_at
        async with store.lightweight_session() as session:
            loaded = await session.load(Person, parent.id)
            assert loaded is not None
            session.store(loaded)
            await session.save_changes()


@pytest.mark.baseline(f"{KEYS}.use_the_correct_naming", f"{SCHEMA}.update_patch_should_not_contain_double_semicolon")
async def test_an_alias(marten_databases: MartenDatabases) -> None:
    conninfo, schema = marten_databases.empty(), f"changes_{uuid4().hex}"
    async with new_store(conninfo, schema, **SETTINGS["alias"]) as store:
        assert "add constraint mt_doc_alias_name_parent_id_fkey" in await store.storage.to_database_script()
        await store.storage.apply_all_configured_changes_to_database()
    async with new_store(conninfo, schema, **{**SETTINGS["alias"], "duplicated": ["first_name"]}) as store:
        migration = await store.storage.create_migration()
        assert migration.updates
        assert ";;" not in "".join(migration.updates).replace(" ", "").replace("\n", "")


class Here:
    class Doc(BaseModel):
        id: UUID = Field(default_factory=uuid4)


@pytest.mark.baseline(
    f"{SCHEMA}.TestSchemaNameEndingWith_d_In_Index",
    f"{SCHEMA}.missing_func_mt_immutable_timestamp_when_initializing_with_new_Schema",
    f"{SCHEMA}.do_not_remove_items_out_of_the_main_schema",
)
@pytest.mark.parametrize("ending", ["d", "_d", "data"])
async def test_names_of_schemas(marten_databases: MartenDatabases, ending: str) -> None:
    class User(BaseModel):
        id: UUID = Field(default_factory=uuid4)
        name: str = ""
        day: datetime = datetime(2024, 1, 1, tzinfo=UTC)
        version: int = 0
        boss: Boss = Boss()
        changed: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None

    settings: dict[str, Any] = {
        "indexes": [
            Index("day"),
            NgramIndex("name"),
            FullTextIndex("name"),
            Index("boss.name", method=IndexMethod.HASH, name="idx_manager_name"),
            Index(Metadata.LAST_MODIFIED, "name"),
        ],
        "duplicated": ["boss.name"],
        "concurrency": Concurrency.REVISIONS,
    }
    conninfo = marten_databases.empty()
    names = [f"s{uuid4().hex}{ending}" for _ in range(2)]
    stores = [
        DocumentStore(conninfo, StoreOptions(schema=name, auto_create=AutoCreate.CREATE_OR_UPDATE)) for name in names
    ]
    u = fields(User)
    for store in stores:
        store.documents.register(User, **settings)
    async with stores[0], stores[1]:
        for store in stores:
            async with store.lightweight_session() as session:
                assert await session.query(User).where(u.day > datetime.now(UTC)).first() is None
                session.store(User(name="Ann"))
                await session.save_changes()
            await store.storage.assert_database_matches_configuration()
        await stores[0].clean.completely_remove_all()
        async with stores[1].query_session() as reader:
            assert await reader.query(User).count() == 1
