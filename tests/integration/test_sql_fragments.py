"""Searching documents with SQL that follows the from clause, and rows with values of PostgreSQL's own types."""

from collections.abc import AsyncIterator
from ipaddress import IPv4Address
from string.templatelib import Template
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field

from pymarten import AutoCreate, DocumentStore, StoreOptions, TenancyStyle
from tests.database import MartenDatabases

SQL = "DocumentDbTests.query_by_sql"
REGRESSIONS = "DocumentDbTests.querying_regressions"


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    first_name: str
    last_name: str


class Company(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str


USERS = [
    User(first_name="Frank", last_name="with select"),
    User(first_name="Jeremy", last_name="Miller"),
    User(first_name="Lindsey", last_name="Miller"),
    User(first_name="Max", last_name="Miller"),
]


@pytest.fixture(params=list(TenancyStyle))
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"sql_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=request.param)
    async with DocumentStore(marten_databases.empty(), options) as store:
        for tenant in ("acme", "other") if request.param is TenancyStyle.CONJOINED else (None,):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(*USERS, Company(name="Miller"))
                await session.save_changes()
        yield store


@pytest.mark.baseline(
    f"{SQL}.can_query_by_document_type",
    f"{SQL}.query_by_one_parameter",
    f"{SQL}.query_by_one_parameter_async",
    f"{SQL}.query_ignores_case_of_where_keyword",
    f"{SQL}.query_by_two_parameters",
    f"{SQL}.query_two_fields_by_one_named_parameter",
    f"{SQL}.query_with_null_named_parameter_GH_3045",
    f"{SQL}.query_for_multiple_documents",
    f"{SQL}.query_for_multiple_documents_with_ordering",
    f"{SQL}.query_for_single_document",
    f"{SQL}.query_for_single_document_where_clause_trimmed",
    f"{SQL}.query_with_matches_sql",
    f"{REGRESSIONS}.with_inside_a_string_literal_is_not_a_common_table_expression",
    f"{REGRESSIONS}.a_join_fragment_containing_where",
    f"{REGRESSIONS}.a_fragment_starting_with_a_clause_keyword",
    "DocumentDbTests.query_by_sql.query_by_one_named_parameter",
    "DocumentDbTests.query_by_sql.query_by_two_named_parameters",
)
async def test_fragments(store: DocumentStore) -> None:
    frank, jeremy, lindsey, maximilian = USERS
    millers = USERS[1:]
    name, jeremys, nothing, some = "Miller", "Jeremy", None, "Miller"
    cases: list[tuple[Template, list[User]]] = [
        (t"where id = {frank.id}", [frank]),
        (t"where data ->> 'LastName' = {name} order by data ->> 'FirstName'", millers),
        (t"WHERE data ->> 'LastName' = 'Miller' ORDER BY data ->> 'FirstName'", millers),
        (t"where data ->> 'FirstName' = {jeremys} and data ->> 'LastName' = {name}", [jeremy]),
        (t"where data ->> 'FirstName' = {jeremys} or data ->> 'LastName' = {jeremys}", [jeremy]),
        (t"where data ->> 'FirstName' = 'Max' or false", [maximilian]),
        (t"where ({nothing}::text is null or data ->> 'LastName' = {nothing}) order by data ->> 'FirstName'", USERS),
        (t"where ({some}::text is null or data ->> 'LastName' = {some}) order by data ->> 'FirstName'", millers),
        (t"\n   \t where data ->> 'FirstName' = 'Lindsey'", [lindsey]),
        (t"where data ->> 'LastName' = 'with select'", [frank]),
        (t"order by data ->> 'FirstName' limit 1 offset 2", [lindsey]),
        (
            t"join {Company} c on c.data ->> 'Name' = d.data ->> 'LastName' where d.data ->> 'FirstName' = {jeremys}",
            [jeremy],
        ),
    ]
    is_conjoined = store.options.tenancy is TenancyStyle.CONJOINED
    async with store.query_session(tenant="acme" if is_conjoined else None) as session:
        for clauses, expected in cases:
            if is_conjoined and " c on " in "".join(clauses.strings):
                clauses += t" and c.tenant_id = d.tenant_id"
            assert await session.query_sql(User, clauses) == expected
        assert len(await session.query_sql(User, t"limit 2")) == 2
        assert len(await session.query_sql(User, t"offset 1")) == 3
        assert len(await session.query_sql(User)) == 4


@pytest.mark.baseline(
    f"{SQL}.query_with_select_in_query",
    f"{SQL}.query_with_select_in_query_async",
    f"{SQL}.get_sum_of_integers_asynchronously",
    f"{SQL}.get_count_asynchronously",
    f"{SQL}.can_query_using_with_select",
    f"{REGRESSIONS}.query",
    f"{REGRESSIONS}.can_query_single_bytea_scalar",
    f"{REGRESSIONS}.can_query_single_inet_scalar",
    f"{REGRESSIONS}.can_query_bytea_column_in_row_tuple",
    f"{REGRESSIONS}.can_query_single_bytea_scalar_via_raw_sql",
)
async def test_whole_queries(store: DocumentStore) -> None:
    content, address, blob_id = b"hello \x00 blob", IPv4Address("203.0.113.42"), uuid4()
    tenant = "acme" if store.options.tenancy is TenancyStyle.CONJOINED else None
    everyone = t"" if tenant is None else t"where u.tenant_id = {tenant}"
    async with store.query_session(tenant=tenant) as session:
        found = await session.query_rows(User, t"select {User:u} from {User} as u {everyone:q}")
        assert sorted(found, key=lambda user: user.first_name) == USERS
        assert await session.query_rows(int, t"select count(*) from {User} as u {everyone:q}") == [4]
        assert await session.query_rows(int, t"select sum(n) from generate_series(1, 4) n") == [10]
        named = t"with u as (select * from {User} u {everyone:q}) select {User:u} from u where u.id = {USERS[0].id}"
        assert await session.query_rows(User, named) == USERS[:1]
        blob = t"(select {blob_id}::uuid as id, {content}::bytea as data, '203.0.113.42'::inet as sender)"
        assert await session.query_rows(bytes, t"select data from {blob:q} b") == [content]
        assert await session.query_rows(IPv4Address, t"select sender from {blob:q} b") == [address]
        assert await session.query_rows((UUID, bytes, IPv4Address), t"select id, data, sender from {blob:q} b") == [
            (blob_id, content, address)
        ]


async def test_queued(store: DocumentStore) -> None:
    class Leaflet(BaseModel):
        id: str

    tenant = "acme" if store.options.tenancy is TenancyStyle.CONJOINED else None
    condition = t"data ->> 'FirstName' = {USERS[0].first_name}"
    async with store.lightweight_session(tenant=tenant) as session:
        session.queue_sql(t'update {User} set data = data || \'{{"LastName": "new"}}\' where {condition:q}')
        session.queue_sql(t"delete from {Leaflet}")  # Its table is not there yet.
        await session.save_changes()
        frank = await session.load(User, USERS[0].id)
        assert frank is not None
        assert frank.last_name == "new"


async def test_mistakes(store: DocumentStore) -> None:
    tenant = "acme" if store.options.tenancy is TenancyStyle.CONJOINED else None
    async with store.query_session(tenant=tenant) as session:
        with pytest.raises(psycopg.errors.SyntaxError):
            await session.query_sql(User, t"where")
        assert len(await session.query_sql(User)) == 4


async def test_conditions_without_where(store: DocumentStore) -> None:
    is_conjoined = store.options.tenancy is TenancyStyle.CONJOINED
    async with store.query_session(tenant="acme" if is_conjoined else None) as session:
        everyone = await session.query_sql(User, t"where true order by d.id")
        assert everyone
        nested, name = t"d.id is not null", sql.SQL("order by d.id")
        for clauses in (
            t"true order by d.id",
            t"\n  d.id is not null order by d.id",
            t"{True} order by d.id",
            t"{nested:q} order by d.id",
            t"(d.id is not null or false) order by d.id",
            t"left(d.id::text, 0) = '' order by d.id",
            t"d.data ->> 'x' is distinct from ' where ' order by d.id",
            t"{name:q}",
            t"-- a comment\nwhere true order by d.id",
            t"left join (select 1) as o(x) on true order by d.id",
            t", (select 1) as o(x) order by d.id",
        ):
            assert await session.query_sql(User, clauses) == everyone
        assert await session.query_sql(User, t"false") == []
        assert await session.query_sql(User, t"  ") != []
