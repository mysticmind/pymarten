"""Values that only one document can have, whether documents are saved or projected, and indexes with odd settings."""

from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentStore,
    FullTextIndex,
    Index,
    IndexCasing,
    MultiStreamProjection,
    NgramIndex,
    ProjectionLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    email: str = ""
    first_name: str = ""
    surname: str = ""


class UserCreated(BaseModel):
    user_id: UUID = Field(default_factory=uuid4)
    email: str
    first_name: str = "John"
    surname: str = "Doe"


class Users(MultiStreamProjection[User]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(UserCreated, lambda event: event.user_id)

    @applies
    def created(self, event: UserCreated, user: User) -> User:
        return user.model_copy(update=event.model_dump(exclude={"user_id"}))


def options(**given: Any) -> StoreOptions:  # noqa: ANN401
    return StoreOptions(schema=f"unique_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, **given)


SETTINGS: dict[str, dict[str, Any]] = {
    "column": {"duplicated": ["email"], "indexes": [Index("email", unique=True)]},
    "json": {"indexes": [Index("email", unique=True)]},
    "columns": {"duplicated": ["first_name", "surname"], "indexes": [Index("first_name", "surname", unique=True)]},
    "two in json": {"indexes": [Index("first_name", "surname", unique=True, name="fullname")]},
}
SAME = {"column": "same@mail.com", "json": "same@mail.com"}


@marks(
    "unique_indexes",
    "example_using_a_single_property_computed_unique_index",
    "example_using_a_single_property_duplicate_field_unique_index",
    "example_using_a_multiple_properties_computed_unique_index",
    "example_using_a_multiple_properties_duplicate_field_unique_index",
)
@marks(
    "UniqueIndexTests",
    "given_two_documents_with_the_same_value_for_unique_field_with_multiple_properties_when_created_then_throws_exception",
    "given_two_events_with_the_same_value_for_unique_field_with_multiple_properties_when_inline_transformation_is_applied_then_throws_exception",
    "given_two_events_with_the_same_value_for_unique_field_with_single_property_when_inline_transformation_is_applied_then_throws_exception",
)
@marks("index_regressions", "check_database_matches_configuration_with_multi_key_unique_index")
@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("name", SETTINGS)
async def test_a_value_that_is_taken(marten_databases: MartenDatabases, name: str, *, projected: bool) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        if projected:
            store.projections.add(Users(), ProjectionLifecycle.INLINE)
        store.documents.register(User, **SETTINGS[name])
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        email = SAME.get(name, "")
        async with store.lightweight_session() as session:
            for i in range(2):
                values: dict[str, Any] = {"email": email or f"{i}@mail.com", "surname": f"s{i}" if email else "Doe"}
                if projected:
                    session.events.start_stream(uuid4(), UserCreated(**values))
                else:
                    session.store(User(first_name="John", **values))
            with pytest.raises(DocumentAlreadyExistsError, match="breaks the unique index"):
                await session.save_changes()
        async with store.query_session() as query:
            assert await query.query(User).count() == 0


@marks(
    "UniqueIndexMultiTenantTests",
    "given_two_documents_for_different_tenants_succeeds_using_attribute",
    "given_two_documents_with_the_same_value_for_unique_field_with_single_property_for_different_tenants_succeeds_using_computed_index",
    "given_two_documents_with_the_same_value_for_unique_field_with_single_property_for_different_tenants_succeeds_using_duplicated_field",
)
@marks("unique_indexes", "example_using_a_per_tenant_scoped_unique_index")
@pytest.mark.parametrize("duplicated", [[], ["email"]])
async def test_a_value_for_each_tenant(marten_databases: MartenDatabases, duplicated: list[str]) -> None:
    async with DocumentStore(marten_databases.empty(), options(tenancy=TenancyStyle.CONJOINED)) as store:
        store.documents.register(
            User, duplicated=duplicated, indexes=[Index("email", unique=True, per_tenant=True, name="per_tenant")]
        )
        for tenant in ("abc", "def"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(User(email="a"))
                await session.save_changes()
                session.store(User(email="a"))
                with pytest.raises(DocumentAlreadyExistsError, match="breaks the unique index"):
                    await session.save_changes()


@marks(
    "index_regressions",
    "do_not_recreate_the_index",
    "can_migrate_table_with_index_include_clause_from_v3_to_v4",
    "create_full_text_index_with_property_mapping",
)
async def test_indexes_stay_as_they_are(marten_databases: MartenDatabases) -> None:
    conninfo, chosen = marten_databases.empty(), options()

    async def apply(*ignored: str) -> tuple[object, ...]:
        async with DocumentStore(conninfo, chosen) as store:
            store.documents.register(
                User,
                duplicated=["first_name", "surname"],
                indexes=[NgramIndex("email"), FullTextIndex("email")],
                ignored_indexes=ignored,
            )
            result = await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
            return (*result.updates, *result.indexes)

    async def oids() -> dict[str, int]:
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            rows = await connection.execute(
                "select relname, oid from pg_class where relkind = 'i' and relnamespace = %s::regnamespace",
                (chosen.schema,),
            )
            return dict(await rows.fetchall())

    await apply()
    before = await oids()
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        await connection.execute(
            f"create index custom on {chosen.schema}.mt_doc_user (first_name) include (surname)".encode()
        )
    assert await apply("custom") == ()
    after = await oids()
    assert after.pop("custom")
    assert after == before


@marks(
    "index_regressions",
    "full_text_index_named_like_another_index_is_refused",
    "ngram_index_named_like_another_index_is_refused",
)
@marks(
    "duplicate_computed_index_names",
    "the_same_index_twice_throws",
    "a_lower_cased_index_over_an_indexed_member_throws",
)
@marks("duplicated_field_regressions", "index_then_duplicate_of_one_member_is_refused")
@pytest.mark.parametrize(
    "other",
    [
        FullTextIndex("surname", name="mt_doc_user_idx_email"),
        NgramIndex("surname", name="mt_doc_user_idx_email"),
        Index("email", casing=IndexCasing.LOWER),
    ],
)
async def test_two_indexes_with_one_name(marten_databases: MartenDatabases, other: Any) -> None:  # noqa: ANN401
    async with DocumentStore(marten_databases.empty(), options()) as store:
        store.documents.register(User, indexes=[Index("email"), other])
        with pytest.raises(ConfigurationError, match="mt_doc_user_idx_email"):
            await store.storage.apply_all_configured_changes_to_database()


@marks("duplicate_computed_index_names", "two_indexes_over_one_member_with_their_own_names_both_work")
async def test_two_indexes_on_one_field(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        store.documents.register(User, indexes=[Index("email"), Index("email", casing=IndexCasing.LOWER, name="low")])
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
