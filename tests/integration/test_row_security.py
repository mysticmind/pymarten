"""Row level security: PostgreSQL itself keeps the documents of tenants apart."""

from collections.abc import AsyncIterator, Callable
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentStore,
    ManagedTenantPartitions,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
    fields,
)
from tests.database import MartenDatabases

UNIT = "CoreTests.row_level_security_unit_tests"
CONJOINED = "DocumentDbTests.row_level_security_with_conjoined_tenancy"
RESET = "DocumentDbTests.row_level_security_reset_on_dispose"

POLICY = """
select c.relrowsecurity, c.relforcerowsecurity, pg_get_expr(polqual, polrelid), pg_get_expr(polwithcheck, polrelid)
from pg_class c left join pg_policy p on p.polrelid = c.oid and p.polname = 'marten_tenant_isolation'
where c.relname = %s
"""


class Added(BaseModel):
    amount: int


class Sum(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def added(self, event: Added) -> None:
        self.total += event.amount


class Total(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def added(self, event: Added) -> None:
        self.total += event.amount


class Note(BaseModel):
    id: str
    text: str = ""


class Shared(BaseModel):
    id: str


class Database:
    """A database with an owner to whom policies apply, unlike to the superuser."""

    def __init__(self, conninfo: str) -> None:
        self.admin = conninfo
        with psycopg.connect(conninfo, autocommit=True) as connection:
            if not connection.execute("select 1 from pg_roles where rolname = 'app'").fetchone():
                connection.execute("create role app login password 'app'")
            name = sql.Identifier(connection.info.dbname)
            connection.execute(sql.SQL("alter database {} owner to app").format(name))
            connection.execute("alter schema public owner to app")
        self.conninfo = make_conninfo(conninfo, user="app", password="app")  # noqa: S106

    def options(self, *, security: bool | str = True, **settings: Any) -> StoreOptions:  # noqa: ANN401
        return StoreOptions(
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            tenancy=TenancyStyle.CONJOINED,
            row_level_security=security,
            **settings,
        )

    def store(self, *, own: bool | str | None = None, **settings: Any) -> DocumentStore:  # noqa: ANN401
        store = DocumentStore(self.conninfo, self.options(**settings))
        store.documents.register(Note, row_level_security=own)
        store.documents.register(Shared, tenancy=TenancyStyle.SINGLE)
        store.projections.snapshot(Sum, SnapshotLifecycle.INLINE)
        store.projections.snapshot(Total, SnapshotLifecycle.ASYNC)
        return store

    def policy(self, table: str = "mt_doc_note") -> tuple[Any, ...] | None:
        with psycopg.connect(self.admin) as connection:
            return connection.execute(POLICY, (table,)).fetchone()

    def rows(self, tenant: str | None, table: str = "mt_doc_note", setting: str = "app.tenant_id") -> list[str]:
        """What somebody sees who has never heard of Marten."""
        with psycopg.connect(self.conninfo) as connection:
            connection.execute("select set_config(%s, %s, true)", (setting, tenant or ""))
            query = sql.SQL("select tenant_id from {} order by 1").format(sql.Identifier(table))
            return [found for (found,) in connection.execute(query).fetchall()]


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.new(None))


@pytest.fixture
async def store(database: Database) -> AsyncIterator[DocumentStore]:
    async with database.store() as store:
        yield store


async def note(store: DocumentStore, tenant: str, document_id: str = "same") -> Note | None:
    async with store.query_session(tenant=tenant) as session:
        return await session.load(Note, document_id)


@pytest.mark.baseline(
    f"{UNIT}.can_enable_row_level_security_with_default_setting_name",
    f"{UNIT}.rls_policy_schema_object_writes_expected_create_and_drop_sql",
    f"{UNIT}.document_schema_includes_rls_policy_when_enabled_for_conjoined_tenancy",
    f"{UNIT}.mapping_without_override_inherits_store_rls_setting",
    f"{CONJOINED}.applies_rls_policy_during_schema_migration",
    f"{CONJOINED}.applies_rls_flags_and_policy_to_document_table",
    f"{CONJOINED}.postgres_blocks_cross_tenant_reads_when_rls_enabled",
)
async def test_tenants_are_kept_apart(database: Database, store: DocumentStore) -> None:
    await store.storage.apply_all_configured_changes_to_database()
    for tenant in ("a", "b"):
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(Note(id="same", text=tenant), Shared(id=tenant))
            await session.save_changes()
    assert await note(store, "a") == Note(id="same", text="a")
    assert await note(store, "b") == Note(id="same", text="b")
    assert [database.rows(tenant) for tenant in ("a", "b", None)] == [["a"], ["b"], []]
    own = "((tenant_id)::text = ( SELECT current_setting('app.tenant_id'::text) AS current_setting))"
    assert database.policy() == (True, True, own, own)
    assert database.policy("mt_doc_shared") == database.policy("mt_events") == (False, False, None, None)
    with psycopg.connect(database.conninfo) as connection:
        connection.execute("select set_config('app.tenant_id', 'a', true)")
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="violates row-level security"):
            connection.execute("update mt_doc_note set tenant_id = 'b'")


@pytest.mark.baseline(
    f"{CONJOINED}.sets_session_tenant_setting_for_auto_closing_lifetime",
    f"{CONJOINED}.sets_session_tenant_setting_for_a_pinned_connection",
    f"{CONJOINED}.does_not_set_tenant_setting_when_rls_is_disabled",
    f"{UNIT}.can_enable_row_level_security_with_custom_setting_name",
    f"{RESET}.asynchronous_dispose_still_resets_the_tenant_setting",
)
@pytest.mark.parametrize("security", [False, True, "security.tenant"])
async def test_the_setting(database: Database, security: bool | str) -> None:
    name = "app.tenant_id" if security is True else security or "app.tenant_id"
    query = "select coalesce(current_setting(%s, true), '')"
    async with database.store(security=security) as store:
        for tenant in ("a", "it's"):
            seen: list[str] = []
            async with store.lightweight_session(tenant=tenant) as session:
                for _ in range(2):
                    async with session._connection() as connection:
                        seen += await (await connection.execute(query, (name,))).fetchone() or ()
                    await session._connection.begin()
            assert seen == ([tenant] * 2 if security else ["", ""])
            async with store._pool.connection() as connection:
                assert await (await connection.execute(query, (name,))).fetchone() == ("",)


async def test_changes_of_several_tenants(database: Database, store: DocumentStore) -> None:
    n = fields(Note)
    stream = uuid4()
    async with store.lightweight_session(tenant="a") as session:
        for tenant in ("a", "b", "c"):
            nested = session.for_tenant(tenant)
            nested.store(Note(id="same", text=tenant), Note(id="more"), Note(id="other", text=tenant))
            nested.events.start_stream(stream, Added(amount=ord(tenant)))
        session.for_tenant("b").store(Note(id="last"))
        await session.save_changes()
        b = session.for_tenant("b")
        b.delete(Note, "more")
        b.patch_where(Note, n.id == "other").set(n.text, "new")
        session.delete_where(Note, n.id == "other")
        await session.save_changes()
        # While the transaction is kept, both are read over the same connection.
        await session.events.fetch_for_exclusive_writing(Sum, stream)
        for _ in range(2):
            assert await session.load(Note, "other") is None
            assert await b.load(Note, "other") == Note(id="other", text="new")
            assert await b.load(Note, "more") is None
            assert await session.load(Sum, stream) == Sum(id=stream, total=ord("a"))
            assert await b.load(Sum, stream) == Sum(id=stream, total=ord("b"))
    assert [len(database.rows(tenant)) for tenant in ("a", "b", "c")] == [2, 3, 3]


async def test_reading_at_once(store: DocumentStore) -> None:
    async with store.lightweight_session(tenant="a") as session:
        for tenant in ("a", "b"):
            session.for_tenant(tenant).store(Note(id="same", text=tenant))
        await session.save_changes()
        b = session.for_tenant("b")
        for reader in (session, b):
            found = await session.batch(reader.load(Note, "same"), reader.query(Note).count())
            assert found == (Note(id="same", text=reader.tenant_id), 1)
        with pytest.raises(ConfigurationError, match="two tenants at the same time"):
            await session.batch(session.load(Note, "same"), b.load(Note, "same"))
        assert await b.load(Note, "same") == Note(id="same", text="b")


async def test_the_tenant_comes_back(store: DocumentStore) -> None:
    """Work for another tenant, in the middle of something, has no effect on what comes after it."""
    query = "select current_setting('app.tenant_id')"
    async with store.lightweight_session(tenant="a") as session:
        await session._connection.begin()
        async with session._connection() as connection:
            for tenant in ("a", "b"):
                await session.for_tenant(tenant).load(Note, "same")
                assert await (await connection.execute(query)).fetchone() == ("a",)


async def test_queries_about_other_tenants(database: Database, store: DocumentStore) -> None:
    for tenant in ("a", "b"):
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(Note(id="same", text=tenant))
            await session.save_changes()
    async with store.query_session(tenant="a") as session:
        assert await session.query(Note).for_tenants("b").to_list() == [Note(id="same", text="b")]
        # The policy lets nobody see several tenants. An error is better than leaving some out.
        for query in (session.query(Note).for_all_tenants(), session.query(Note).for_tenants("a", "b")):
            with pytest.raises(psycopg.errors.InsufficientPrivilege, match="row-level security"):
                await query.to_list()
            with pytest.raises(psycopg.errors.InsufficientPrivilege, match="row-level security"):
                await query.count()
    async with (
        DocumentStore(database.admin, database.options()) as admin,
        admin.query_session(tenant="a") as session,
    ):
        assert await session.query(Note).for_all_tenants().count() == 2


async def test_changes_for_other_tenants(database: Database, store: DocumentStore) -> None:
    text = fields(Note).text
    for tenant in ("a", "b"):
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(Note(id="same", text=tenant))
            await session.save_changes()
    async with store.lightweight_session(tenant="a") as session:
        session.patch_where(Note, text == "b", tenants=["b"]).set(text, "new")
        session.patch_where(Note, text == "a").set(text, "own")
        await session.save_changes()
        assert (await note(store, "a"), await note(store, "b")) == (
            Note(id="same", text="own"),
            Note(id="same", text="new"),
        )
        for tenants in (None, ["a", "b"]):
            session.delete_where(Note, text != "", tenants=tenants)
            with pytest.raises(psycopg.errors.InsufficientPrivilege, match="row-level security"):
                await session.save_changes()
            session.eject_all_pending_changes()
        assert database.rows("a") + database.rows("b") == ["a", "b"]
    async with (
        DocumentStore(database.admin, database.options()) as admin,
        admin.lightweight_session(tenant="a") as session,
    ):
        session.delete_where(Note, text != "", tenants=None)
        await session.save_changes()
    assert database.rows("a") + database.rows("b") == []


@pytest.mark.baseline(f"{CONJOINED}.bulk_insert_succeeds_under_rls_for_conjoined_tenant")
@pytest.mark.parametrize("mode", BulkInsertMode)
async def test_bulk_insert(database: Database, store: DocumentStore, mode: BulkInsertMode) -> None:
    notes = [Note(id=str(number)) for number in range(3)]
    for tenant in ("a", "b"):
        assert await store.bulk_insert(notes, mode, tenant=tenant) == 3
    assert database.rows("a") == ["a"] * 3
    if mode is BulkInsertMode.INSERTS_ONLY:
        for wrong in ([Note(id="new"), notes[0]], [Note(id="new"), Note(id="new")]):
            with pytest.raises(DocumentAlreadyExistsError):
                await store.bulk_insert(wrong, tenant="a")
        assert database.rows("a") == ["a"] * 3


@pytest.mark.baseline(
    f"{CONJOINED}.sets_session_tenant_setting_for_caller_supplied_transaction",
    f"{RESET}.a_caller_supplied_connection_is_left_alone_by_synchronous_dispose",
)
async def test_bulk_insert_in_a_transaction(database: Database, store: DocumentStore) -> None:
    async with await psycopg.AsyncConnection.connect(database.conninfo) as connection:
        await connection.execute("select set_config('app.tenant_id', 'mine', true)")
        await store.bulk_insert([Note(id="same")], tenant="a", connection=connection)
        cursor = await connection.execute("select current_setting('app.tenant_id')")
        assert await cursor.fetchone() == ("mine",)
    assert database.rows("a") == ["a"]


@pytest.mark.parametrize("by_events", [False, True])
async def test_the_daemon(database: Database, by_events: bool) -> None:
    stream = uuid4()
    async with database.store(partition_events_by_tenant=by_events) as store:
        if by_events:
            await store.storage.add_tenants(["a", "b"])
        for tenant in ("a", "b"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(stream, Added(amount=ord(tenant)))
                await session.save_changes()
        daemon = store.projection_daemon()
        await daemon.catch_up()
        assert [database.rows(tenant, "mt_doc_total") for tenant in ("a", "b")] == [["a"], ["b"]]
        with psycopg.connect(database.admin) as connection:
            connection.execute("""update mt_doc_total set data = '{"total": 1}'""")
            connection.execute(
                "insert into mt_doc_total (tenant_id, id, data) select 'gone', gen_random_uuid(), data"
                " from mt_doc_total limit 1"
            )
        for projection in (Total, Sum):
            await daemon.rebuild(projection)
        for tenant in ("a", "b"):
            async with store.query_session(tenant=tenant) as session:
                assert await session.load(Total, stream) == Total(id=stream, total=ord(tenant))
                assert await session.load(Sum, stream) == Sum(id=stream, total=ord(tenant))
        assert by_events or database.rows("gone", "mt_doc_total") == []


async def test_deleting_a_tenant(database: Database, store: DocumentStore) -> None:
    for tenant in ("a", "b"):
        await store.bulk_insert([Note(id="same")], tenant=tenant)
    await store.clean.delete_all_tenant_data("a")
    assert [database.rows(tenant) for tenant in ("a", "b")] == [[], ["b"]]
    await store.clean.delete_all_documents()
    assert database.rows("b") == []


@pytest.mark.baseline(
    f"{CONJOINED}.reapplies_policy_when_setting_name_changes",
    f"{CONJOINED}.removes_rls_policy_when_configuration_disables_row_level_security",
    f"{CONJOINED}.mapping_opt_out_excludes_only_that_table_when_store_rls_enabled",
    f"{CONJOINED}.mapping_custom_setting_writes_policy_with_that_setting",
    f"{CONJOINED}.mapping_opt_out_drops_previously_applied_policy_on_next_migration",
    f"{CONJOINED}.global_setting_switches_to_table_specific_setting_on_next_migration",
    f"{CONJOINED}.table_specific_setting_reverts_to_global_setting_when_override_removed",
    f"{CONJOINED}.mapping_level_opt_in_creates_policy_when_store_rls_is_off",
    f"{UNIT}.document_schema_includes_rls_policy_object_when_disabled_for_conjoined_tenancy",
)
async def test_the_policy_changes(database: Database) -> None:
    choices: list[tuple[bool | str, bool | str | None, str | None]] = [
        (True, None, "app.tenant_id"),
        ("security.tenant", None, "security.tenant"),
        (True, "app.org", "app.org"),
        (True, False, None),
        (False, True, "app.tenant_id"),
        ("security.tenant", True, "security.tenant"),
        (False, None, None),
        (True, None, "app.tenant_id"),
    ]
    for number, (security, own, setting) in enumerate(choices):
        async with database.store(security=security, own=own) as store:
            migration = await store.storage.create_migration()
            assert migration
            await store.storage.apply_all_configured_changes_to_database()
            assert not await store.storage.create_migration()
            found = database.policy()
            assert found is not None
            assert found[:2] == (setting is not None,) * 2
            assert setting is None or all(f"current_setting('{setting}'::text)" in text for text in found[2:])
            assert setting or found[2:] == (None, None)
            await store.bulk_insert([Note(id=str(number))], tenant="a")
            assert await note(store, "a", str(number)) == Note(id=str(number))
            if setting:
                assert database.rows("a", setting=setting) == ["a"] * (number + 1)
            # There is a way back.
            if number:
                with psycopg.connect(database.conninfo) as connection:
                    before = connection.execute(POLICY, ("mt_doc_note",)).fetchone()
                    connection.execute(migration.rollback_sql.encode())
                    connection.execute(migration.update_sql.encode())
                    assert connection.execute(POLICY, ("mt_doc_note",)).fetchone() == before


@pytest.mark.parametrize("split", [False, True])
async def test_rows_that_move(database: Database, store: DocumentStore, split: bool) -> None:
    """The owner of the table is subject to the policy, but must not lose what others have when it is changed."""
    for tenant in ("a", "b"):
        await store.bulk_insert([Note(id="same", text=tenant)], tenant=tenant)
    options = database.options(partition_tenants=ManagedTenantPartitions() if split else None)
    async with DocumentStore(database.conninfo, options) as changed:
        changed.documents.register(Note, duplicated=["text"])
        if split:
            await changed.storage.add_tenants(["a", "b"])
        else:
            await changed.storage.apply_all_configured_changes_to_database()
        policy = database.policy()
        assert policy is not None
        assert policy[:2] == (True, True)
        with psycopg.connect(database.admin) as connection:
            found = connection.execute("select tenant_id, text from mt_doc_note order by 1").fetchall()
            assert found == [("a", "a"), ("b", "b")]
        assert await note(changed, "b") == Note(id="same", text="b")
        assert not await changed.storage.create_migration()


async def test_a_policy_of_your_own_stays(database: Database) -> None:
    async with database.store(security=False) as store:
        await store.storage.apply_all_configured_changes_to_database()
        with psycopg.connect(database.conninfo) as connection:
            connection.execute("alter table mt_doc_note enable row level security")
            connection.execute("create policy mine on mt_doc_note using (true)")
        assert not await store.storage.create_migration()


@pytest.mark.baseline(f"{UNIT}.use_row_level_security_rejects_invalid_setting_name")
def test_wrong_settings() -> None:
    wrong: list[Callable[[], object]] = [
        *(lambda name=name: StoreOptions(row_level_security=name) for name in ("tenant", "a.b.c", "a.b'", "a.", "")),
        lambda: DocumentStore("", StoreOptions(tenancy=TenancyStyle.CONJOINED)).documents.register(
            Note, row_level_security="nope"
        ),
        lambda: DocumentStore("").documents.register(Note, row_level_security=True),
    ]
    for attempt in wrong:
        with pytest.raises(ConfigurationError):
            attempt()


@pytest.mark.baseline(
    f"{UNIT}.mapping_disable_override_wins_even_when_store_enabled",
    f"{UNIT}.mapping_enable_override_uses_explicit_setting",
    f"{UNIT}.mapping_enable_override_with_null_setting_falls_back_to_store_setting",
    f"{UNIT}.mapping_enable_override_with_null_setting_and_no_store_setting_falls_back_to_default",
    f"{UNIT}.single_tenancy_resolves_disabled_regardless_of_override",
)
def test_exceptions_from_the_setting_of_the_store() -> None:
    def setting(own: bool | str | None, store: bool | str) -> str | None:
        registry = DocumentStore("", StoreOptions(row_level_security=store)).documents
        registry.register(Note, tenancy=TenancyStyle.CONJOINED, row_level_security=own)
        return registry.mapping_for(Note).tenant_setting

    assert setting(own=False, store=True) is None
    assert setting(own="app.org_id", store=True) == "app.org_id"
    for own in (None, True):
        assert setting(own=own, store="security.tenant") == "security.tenant"
        assert setting(own=own, store=True) == "app.tenant_id"
    assert setting(own=True, store=False) == "app.tenant_id"
    assert setting(own=None, store=False) is None

    registry = DocumentStore("", StoreOptions(row_level_security=True)).documents
    with pytest.raises(ConfigurationError, match="Shared is not multi-tenant"):
        registry.register(Shared, tenancy=TenancyStyle.SINGLE, row_level_security=True)
    registry.register(Shared, tenancy=TenancyStyle.SINGLE)
    assert registry.mapping_for(Shared).tenant_setting is None


@pytest.mark.baseline(f"{RESET}.a_failed_reset_does_not_throw_and_does_not_return_the_connection_to_the_pool")
async def test_a_connection_that_breaks(database: Database, store: DocumentStore) -> None:
    """The session still ends, and nobody else gets its connection, or the tenant that was set on it."""
    state = t"select pg_backend_pid(), coalesce(current_setting('app.tenant_id', true), '')"
    async with store.lightweight_session(tenant="one") as session:
        await session._connection.begin()
        [(broken, setting)] = await session.query_rows((int, str), state)
        assert setting == "one"
        with psycopg.connect(database.admin, autocommit=True) as connection:
            connection.execute("select pg_terminate_backend(%s)", (broken,))
    for tenant in ("two", "three"):
        async with store.query_session(tenant=tenant) as other:
            [(pid, setting)] = await other.query_rows((int, str), state)
            assert pid != broken
            assert setting == tenant
