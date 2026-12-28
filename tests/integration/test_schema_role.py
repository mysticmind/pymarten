"""Schemas that belong to another role than the one that uses them."""

from uuid import uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, Index, SchemaMigrationError, StoreOptions
from tests.database import MartenDatabases


class Deed(BaseModel):
    id: int
    owner: str = ""


class Signed(BaseModel):
    by: str


OWNERS = """
    select distinct pg_get_userbyid(relowner) from pg_class where relnamespace = %(schema)s::text::regnamespace
    union select pg_get_userbyid(nspowner) from pg_namespace where nspname = %(schema)s::text
"""


async def test_owner_of_the_schema(marten_databases: MartenDatabases) -> None:
    conninfo, schema = marten_databases.empty(), f"role_{uuid4().hex}"
    owner, user, reader = (f'{name} "{uuid4().hex[:8]}"' for name in ("owner", "user", "reader"))
    with psycopg.connect(conninfo, autocommit=True) as connection:
        connection.execute(t"create role {owner:i}")
        connection.execute(t"create role {reader:i}")
        connection.execute(t"create role {user:i} login password 'x' in role {owner:i}")
        connection.execute(t"grant create on database {connection.info.dbname:i} to {owner:i}")
        connection.execute(t"alter default privileges for role {owner:i} grant select on tables to {reader:i}")
    member = make_conninfo(conninfo, user=user, password="x")  # noqa: S106

    options = StoreOptions(schema=schema, schema_role=owner, auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(member, options) as store:
        store.events.register(Signed)
        store.documents.register(Deed)
        # Both when it is needed, and all at once.
        async with store.lightweight_session() as session:
            session.store(Deed(id=1))
            await session.save_changes()
        await store.storage.apply_all_configured_changes_to_database()
        assert not (await store.storage.create_migration()).update_sql
        async with store.lightweight_session() as session:
            session.events.start_stream(uuid4(), Signed(by="Ann"))
            await session.save_changes()
        script = await store.storage.to_database_script()
    store = DocumentStore(member, options)
    store.events.register(Signed)
    store.documents.register(Deed, indexes=[Index("owner", concurrent=True)])
    assert (await store.storage.apply_all_configured_changes_to_database()).indexes
    await store.storage.assert_database_matches_configuration()
    with psycopg.connect(conninfo) as connection:
        assert connection.execute(OWNERS, {"schema": schema}).fetchall() == [(owner,)]
        connection.execute(t"set role {reader:i}")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute(t"select id from {schema:i}.mt_doc_deed")

    # The script does the same.
    with psycopg.connect(conninfo, autocommit=True) as connection:
        connection.execute(t"drop schema {schema:i} cascade")
        connection.execute(script.encode())
        assert connection.execute("select current_user = session_user").fetchone() == (True,)
        assert connection.execute(OWNERS, {"schema": schema}).fetchall() == [(owner,)]
        # Rights that were promised for all tables of the owner are there, once the schema may be used.
        connection.execute(t"grant usage on schema {schema:i} to {reader:i}")
        connection.execute(t"set role {reader:i}")
        assert connection.execute(t"select count(*) from {schema:i}.mt_doc_deed").fetchone() == (0,)


async def test_role_of_others(marten_databases: MartenDatabases) -> None:
    conninfo, schema = marten_databases.empty(), f"role_{uuid4().hex}"
    options = StoreOptions(schema=schema, schema_role="nobody_there")
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Deed)
        with pytest.raises(SchemaMigrationError, match="nobody_there"):
            await store.storage.apply_all_configured_changes_to_database()
