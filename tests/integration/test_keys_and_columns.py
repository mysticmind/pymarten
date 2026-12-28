"""The names of keys, foreign keys that are given twice, and the columns that queries use."""

from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field, create_model

from pymarten import (
    AutoCreate,
    CascadeAction,
    ConfigurationError,
    DocumentStore,
    ForeignKey,
    Index,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

NAMES = "DocumentDbTests.index_regressions"
TWICE = "DocumentDbTests.duplicate_foreign_keys"
KEYS = "DocumentDbTests.foreign_key_regressions"
FIELDS = "DocumentDbTests.configuring_foreign_key_fields"
COLUMNS = "DocumentDbTests.duplicated_field_regressions"
LONGEST = 63


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class Admin(User):
    pass


class Address(BaseModel):
    city: str = ""
    size: int = 0


class Issue(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    assignee_id: UUID | None = None
    parent_id: UUID | None = None
    address: Address = Address()


class Bug(Issue):
    severity: int = 0


def new_store(databases: MartenDatabases, tenancy: TenancyStyle = TenancyStyle.SINGLE) -> DocumentStore:
    options = StoreOptions(schema=f"keys_{uuid4().hex}", tenancy=tenancy, auto_create=AutoCreate.CREATE_OR_UPDATE)
    return DocumentStore(databases.empty(), options)


async def foreign_keys(store: DocumentStore) -> list[str]:
    """The names of the foreign keys, with what they refer to."""
    script = await store.storage.to_database_script()
    lines = [line.replace(f"{store.options.schema}.", "") for line in script.splitlines() if "FOREIGN KEY" in line]
    return [line.split("add constraint ")[1].rstrip(";") for line in lines]


@pytest.mark.baseline(
    f"{NAMES}.the_primary_key_constraint_name_fits_within_the_identifier_limit",
    f"{NAMES}.two_long_document_type_names_get_distinct_primary_key_constraint_names",
    f"{NAMES}.both_tables_can_actually_be_created_in_one_schema",
    f"{NAMES}.an_ordinary_document_type_keeps_the_name_it_always_had",
)
async def test_long_names_of_types(marten_databases: MartenDatabases) -> None:
    long = "LongDocumentTypeNameForPrimaryKeyConstraintTruncati"
    field = "a_field_with_a_name_that_is_much_too_long_for_an_index"
    content: Any = {"id": (UUID, ...), field: (str, "")}
    models: list[type[BaseModel]] = [create_model(long + end, **content) for end in ("Alpha", "Betaa")]
    store = new_store(marten_databases)
    store.documents.register(User)
    for model in models:
        store.documents.register(model, indexes=[Index(field)])
    script = await store.storage.to_database_script()
    names = [line.split("constraint ")[1].split()[0] for line in script.splitlines() if "primary key" in line.lower()]
    assert len(set(names)) == len(names) == 3
    assert max(map(len, names)) == LONGEST
    assert "pkey_mt_doc_user_id" in names
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        async with store.lightweight_session() as session:
            session.store(*(model(id=uuid4()) for model in models))
            await session.save_changes()
            assert [await session.query(model).count() for model in models] == [1, 1]


@pytest.mark.baseline(
    f"{TWICE}.the_same_foreign_key_twice_is_declared_once",
    f"{TWICE}.the_same_settings_twice_are_declared_once",
    f"{TWICE}.the_same_foreign_key_to_an_external_table_twice_is_declared_once",
    f"{TWICE}.a_different_cascade_action_throws",
    f"{TWICE}.a_different_referenced_document_throws",
    f"{TWICE}.a_second_foreign_key_with_its_own_name_is_kept",
)
async def test_foreign_keys_given_twice(marten_databases: MartenDatabases) -> None:
    plain = ForeignKey("assignee_id", User)
    cascading = ForeignKey("assignee_id", User, on_delete=CascadeAction.CASCADE)
    named = ForeignKey("assignee_id", User, name="second")
    outside = ForeignKey("assignee_id", "crm.users.id")
    to_user = "FOREIGN KEY (assignee_id) REFERENCES mt_doc_user(id)"
    for keys, expected in (
        ([plain, plain], [f"mt_doc_issue_assignee_id_fkey {to_user}"]),
        ([cascading, cascading], [f"mt_doc_issue_assignee_id_fkey {to_user} ON DELETE CASCADE"]),
        ([outside, outside], ["mt_doc_issue_assignee_id_fkey FOREIGN KEY (assignee_id) REFERENCES crm.users(id)"]),
        ([plain, named], [f"mt_doc_issue_assignee_id_fkey {to_user}", f"second {to_user}"]),
    ):
        async with new_store(marten_databases) as store:
            store.documents.register(Issue, foreign_keys=keys)
            assert await foreign_keys(store) == expected
    for other in (cascading, ForeignKey("assignee_id", Issue)):
        async with new_store(marten_databases) as store:
            store.documents.register(Issue, foreign_keys=[plain, other])
            with pytest.raises(ConfigurationError, match="the same name"):
                await store.storage.to_database_script()


@pytest.mark.baseline(
    f"{KEYS}.a_custom_name_survives_the_tenant_id_reordering",
    f"{KEYS}.the_generated_name_is_still_regenerated_with_tenant_id_first",
    f"{KEYS}.single_tenancy_is_untouched",
    f"{KEYS}.can_reference_itself_as_an_fk",
    f"{KEYS}.key_to_a_sub_class_references_the_hierarchy_table",
    f"{FIELDS}.should_get_foreign_key_from_registry",
    f"{FIELDS}.should_allow_self_reference",
    f"{FIELDS}.should_include_tenant_id_in_foreign_key_between_tenanted_docs",
    f"{FIELDS}.should_not_include_tenant_id_between_single_tenanted_docs",
)
@pytest.mark.parametrize("tenancy", list(TenancyStyle))
async def test_what_foreign_keys_refer_to(marten_databases: MartenDatabases, tenancy: TenancyStyle) -> None:
    name, columns = ("", "") if tenancy is TenancyStyle.SINGLE else ("tenant_id_", "tenant_id, ")
    async with new_store(marten_databases, tenancy) as store:
        store.documents.register(User, subclasses=[Admin])
        store.documents.register(
            Issue,
            foreign_keys=[
                ForeignKey("assignee_id", Admin),
                ForeignKey("assignee_id", User, name="mine"),
                ForeignKey("parent_id", Issue),
            ],
        )
        to_user = f"FOREIGN KEY ({columns}assignee_id) REFERENCES mt_doc_user({columns}id)"
        assert sorted(await foreign_keys(store)) == [
            "mine " + to_user,
            f"mt_doc_issue_{name}assignee_id_fkey {to_user}",
            f"mt_doc_issue_{name}parent_id_fkey FOREIGN KEY ({columns}parent_id) REFERENCES mt_doc_issue({columns}id)",
        ]
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        admin = Admin()
        parent = Issue(assignee_id=admin.id)
        async with store.lightweight_session(tenant="acme" if name else None) as session:
            session.store(parent, Issue(parent_id=parent.id), admin)
            await session.save_changes()
            assert await session.query(Issue).count() == 2


@pytest.mark.baseline(
    f"{COLUMNS}.subclass_query_on_a_duplicated_field_uses_the_column_not_jsonb",
    f"{COLUMNS}.subclass_query_on_the_base_id_uses_the_id_column_not_jsonb",
    f"{COLUMNS}.parent_query_is_unchanged",
    f"{COLUMNS}.parent_query_is_unchanged_5777",
    f"{COLUMNS}.subclass_query_on_a_duplicated_field_round_trips",
    f"{COLUMNS}.subclass_filter_on_a_nested_duplicated_field_uses_the_column",
    f"{COLUMNS}.subclass_ordering_on_a_nested_duplicated_field_uses_the_column",
    f"{COLUMNS}.subclass_filter_on_a_nested_member_that_is_not_duplicated_still_uses_jsonb",
    f"{COLUMNS}.subclass_query_on_nested_duplicated_fields_round_trips",
)
async def test_columns_in_queries_for_subclasses(marten_databases: MartenDatabases) -> None:
    b, i = fields(Bug), fields(Issue)
    bug = Bug(severity=2, address=Address(city="Rome", size=3), assignee_id=uuid4())
    issue = Issue(address=Address(city="Rome", size=9), assignee_id=bug.assignee_id)
    async with new_store(marten_databases) as store:
        store.documents.register(Issue, subclasses=[Bug], duplicated=["address.city", "assignee_id"])
        async with store.lightweight_session() as session:
            session.store(bug, issue)
            await session.save_changes()
            of_bugs, of_issues = session.query(Bug), session.query(Issue)
            for query, used, expected in (
                (of_bugs.where(b.assignee_id == bug.assignee_id), "d.assignee_id =", [bug]),
                (of_bugs.where(b.id == bug.id), "d.id =", [bug]),
                (of_bugs.where(b.address.city == "Rome"), "d.address_city =", [bug]),
                (of_bugs.order_by(b.address.city), "ORDER BY d.address_city", [bug]),
                (of_issues.where(i.address.city == "Rome").order_by(i.id), "d.address_city =", [bug, issue]),
                (of_issues.where(i.assignee_id == bug.assignee_id).order_by(i.id), "d.assignee_id =", [bug, issue]),
            ):
                sql = (await query.to_command()).sql
                assert used in sql
                assert "d.data -" not in sql
                found: list[Issue] = list(await query.to_list())
                assert found == sorted(expected, key=lambda each: each.id)
            not_duplicated = of_bugs.where(b.address.size == 3)
            assert "d.data -" in (await not_duplicated.to_command()).sql
            assert await not_duplicated.to_list() == [bug]
