"""Which database each tenant has, for `MultiDatabaseStore`."""

import asyncio
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any, override

from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import DuplicateDatabase, UniqueViolation
from psycopg.rows import scalar_row

from pymarten.errors import ConfigurationError, DisabledTenantError, UnknownTenantError
from pymarten.liveness import OwnConnection
from pymarten.npgsql import command_timeout_of, from_npgsql, to_npgsql
from pymarten.options import check_schema


@dataclass(frozen=True, slots=True)
class TenantDatabase:
    """A database for one tenant or several."""

    identifier: str
    """The same as in .NET, because positions of events have it; see `EventPosition.database`."""
    conninfo: str
    tenants: frozenset[str]
    """Those that are known by now."""
    exists: bool = True
    """Whether it is there already. See `Tenancy.planned`."""
    command_timeout: timedelta | None = None
    """How long each statement of a session may take there, unless `StoreOptions.command_timeout` says it for all."""

    @classmethod
    def of_dotnet(cls, identifier: str, text: str, tenants: frozenset[str]) -> TenantDatabase:
        """From a connection string of .NET, whose `Command Timeout` counts too."""
        return cls(identifier, from_npgsql(text), tenants, command_timeout=command_timeout_of(text))


class Tenancy(ABC):
    """Finds the database of a tenant. Derive from this for a way of your own."""

    @abstractmethod
    async def find(self, tenant: str) -> TenantDatabase | None:
        """The database of a tenant, or `None` if the tenant is not known. This must not create anything."""

    @abstractmethod
    async def databases(self) -> Sequence[TenantDatabase]:
        """All databases, as they are now. Daemons ask for this again and again, to notice new ones."""

    async def planned(self) -> Sequence[TenantDatabase]:
        """The same, if `databases` creates those that are missing. This must not, and tells which ones they are."""
        return await self.databases()

    @abstractmethod
    def holds(self, identifier: str, tenant: str) -> bool:
        """Whether a tenant is in this database, by what is known already.

        A session for a tenant of another database is refused, as it would mix up their data.
        """

    async def provide(self, tenant: str) -> TenantDatabase:
        """The database for a session of a tenant."""
        found = await self.find(tenant)
        if found is None:
            raise UnknownTenantError(tenant)
        return found


class KnownTenants:
    """The databases of tenants, as last read. What was read before a change of this process is not kept."""

    def __init__(self) -> None:
        self._databases: dict[str, TenantDatabase] = {}
        self._changes = 0

    def get(self, tenant: str) -> TenantDatabase | None:
        return self._databases.get(tenant)

    def forget(self, tenant: str) -> None:
        self._changes += 1
        self._databases.pop(tenant, None)

    def forget_all(self) -> None:
        self._changes += 1
        self._databases = {}

    async def find(self, tenant: str, read: Callable[[], Awaitable[TenantDatabase | None]]) -> TenantDatabase | None:
        while (known := self._databases.get(tenant)) is None:
            changes = self._changes
            found = await read()
            if changes == self._changes:
                if found is not None:
                    self._databases[tenant] = found
                return found
        return known

    async def replace(self, read: Callable[[], Awaitable[Mapping[str, TenantDatabase]]]) -> None:
        while True:
            changes = self._changes
            found = await read()
            if changes == self._changes:
                self._databases = dict(found)
                return


class StaticDatabases(Tenancy):
    """Databases that are known in advance. The tenants of one database share it::

    StaticDatabases({"europe": (europe_dsn, ["acme", "globex"]), "initech": (initech_dsn, ["initech"])})
    """

    def __init__(self, databases: Mapping[str, tuple[str, Collection[str]]]) -> None:
        self._databases = [
            TenantDatabase(identifier, conninfo, frozenset(tenants))
            for identifier, (conninfo, tenants) in databases.items()
        ]
        self._by_tenant: dict[str, TenantDatabase] = {}
        for database in self._databases:
            for tenant in database.tenants:
                if self._by_tenant.setdefault(tenant, database) is not database:
                    raise ConfigurationError(f"tenant {tenant!r} has two databases")

    @override
    async def find(self, tenant: str) -> TenantDatabase | None:
        return self._by_tenant.get(tenant)

    @override
    async def databases(self) -> Sequence[TenantDatabase]:
        return self._databases

    @override
    def holds(self, identifier: str, tenant: str) -> bool:
        return tenant in self._by_tenant and self._by_tenant[tenant].identifier == identifier


@dataclass(frozen=True, slots=True, kw_only=True)
class NewDatabase:
    """How `SingleServer` creates databases. What is not given is as on the server.

    An encoding or a locale other than that of `template1` also needs ``template="template0"``.
    """

    owner: str | None = None
    template: str | None = None
    encoding: str | None = None
    lc_collate: str | None = None
    lc_ctype: str | None = None
    tablespace: str | None = None
    connection_limit: int | None = None
    timeout: timedelta | None = timedelta(minutes=2)
    """How long creating one may take, whatever `StoreOptions.command_timeout` says. `None` is without limit."""

    def __post_init__(self) -> None:
        if self.timeout is not None and self.timeout < timedelta(milliseconds=1):
            raise ConfigurationError("the timeout for creating databases must be at least a millisecond")

    def statement(self, name: str) -> sql.Composed:
        options: list[sql.Composable] = [
            sql.SQL(" {} = {}").format(sql.SQL(option), sql.Identifier(value))
            for option, value in (("owner", self.owner), ("template", self.template), ("tablespace", self.tablespace))
            if value is not None
        ]
        options += [
            sql.SQL(" {} = {}").format(sql.SQL(option), sql.Literal(value))
            for option, value in (
                ("encoding", self.encoding),
                ("lc_collate", self.lc_collate),
                ("lc_ctype", self.lc_ctype),
                ("connection limit", self.connection_limit),
            )
            if value is not None
        ]
        return sql.SQL("create database {}{}").format(sql.Identifier(name), sql.Composed(options))


class SingleServer(Tenancy):
    """A database for each tenant on one server, which is created when the tenant first has a session.

    `conninfo` must be allowed to create databases. The name of a database is that of the tenant, unless `databases`
    says that tenants share one::

        SingleServer(admin_dsn, {"small_customers": ["acme", "globex"]}, tenants=["initech"])

    A session of any other tenant is accepted too, and creates a database, so check names that you get from outside.
    Until then such a tenant is not known, and a daemon does not work for it.

    `new_databases` says how they are created, for example ``NewDatabase(owner="app")``.
    """

    def __init__(
        self,
        conninfo: str,
        databases: Mapping[str, Collection[str]] | None = None,
        *,
        tenants: Collection[str] = (),
        new_databases: NewDatabase = NewDatabase(),
    ) -> None:
        self._conninfo = conninfo
        self._new = new_databases
        self._names = {tenant: tenant for tenant in tenants}
        for name, own in (databases or {}).items():
            for tenant in own:
                if self._names.setdefault(tenant, name) != name:
                    raise ConfigurationError(f"tenant {tenant!r} has two databases")
        self._existing: set[str] = set()
        self._lock = asyncio.Lock()

    @override
    async def find(self, tenant: str) -> TenantDatabase | None:
        name = self._names.get(tenant)
        return self._describe(name) if name is not None and await self.has_database(name) else None

    @override
    async def databases(self) -> Sequence[TenantDatabase]:
        """Those of the known tenants. Missing ones are created."""
        names = dict.fromkeys(self._names.values())
        for name in names:
            await self._create(name)
        return [self._describe(name) for name in names]

    @override
    async def planned(self) -> Sequence[TenantDatabase]:
        names = dict.fromkeys(self._names.values())
        return [replace(self._describe(name), exists=await self.has_database(name)) for name in names]

    @override
    def holds(self, identifier: str, tenant: str) -> bool:
        return self._names.get(tenant, tenant) == identifier

    @override
    async def provide(self, tenant: str) -> TenantDatabase:
        name = self._names.get(tenant, tenant)
        await self._create(name)
        self._names[tenant] = name
        return self._describe(name)

    def _describe(self, name: str) -> TenantDatabase:
        tenants = frozenset(tenant for tenant, database in self._names.items() if database == name)
        return TenantDatabase(name, make_conninfo(self._conninfo, dbname=name), tenants)

    async def has_database(self, name: str) -> bool:
        """Whether the server has a database with this name, whatever is in it."""
        if name not in self._existing:
            async with await OwnConnection.connect(self._conninfo, autocommit=True) as connection:
                found = await connection.execute("select from pg_database where datname = %s", (name,))
                if not found.rowcount:
                    return False
            self._existing.add(name)
        return True

    async def _create(self, name: str) -> None:
        async with self._lock:
            if await self.has_database(name):
                return
            async with await OwnConnection.connect(self._conninfo, autocommit=True) as connection:
                limit = 0 if self._new.timeout is None else self._new.timeout // timedelta(milliseconds=1)
                await connection.execute("select set_config('statement_timeout', %s, false)", (str(limit),))
                with suppress(DuplicateDatabase, UniqueViolation):  # Another process was faster.
                    await connection.execute(self._new.statement(name))
            self._existing.add(name)


_CREATE = """
create schema if not exists {schema};
create table if not exists {table} (
    tenant_id varchar not null, connection_string varchar not null, disabled boolean not null default false,
    constraint pkey_mt_tenant_databases_tenant_id primary key (tenant_id)
);
alter table {table} add column if not exists disabled boolean not null default false
"""


class DatabaseTable(Tenancy):
    """Databases that are listed in the table `mt_tenant_databases` of one of them, which .NET can use as well.

    Tenants can be added while the application runs::

        tenants = DatabaseTable(dsn)
        await tenants.add("acme", acme_dsn)

    The table contains connection strings with their passwords, in the form of .NET. So does its backup. The table is
    created when it is first needed, unless `create` is false.
    """

    def __init__(self, conninfo: str, schema: str = "public", *, create: bool = True) -> None:
        check_schema(schema)
        self._conninfo = conninfo
        self._schema = schema
        self._known = KnownTenants()
        self._is_ready = not create

    async def add(self, tenant: str, conninfo: str) -> None:
        """Add a tenant, or change its connection string."""
        await self._run(
            "insert into {} (tenant_id, connection_string) values (%s, %s) on conflict (tenant_id)"
            " do update set connection_string = excluded.connection_string",
            tenant,
            to_npgsql(conninfo),
        )
        self._known.forget(tenant)

    async def remove(self, tenant: str) -> None:
        """Forget a tenant. Its database stays."""
        await self._run("delete from {} where tenant_id = %s", tenant)
        self._known.forget(tenant)

    async def remove_all(self) -> None:
        """Forget all tenants. Their databases stay."""
        await self._run("delete from {}")
        self._known.forget_all()

    async def disable(self, tenant: str) -> None:
        """Refuse new sessions of a tenant with `DisabledTenantError`, and stop its daemons.

        Other processes notice this when they look at the table again, as their daemons do.
        """
        await self._run("update {} set disabled = true where tenant_id = %s", tenant)
        self._known.forget(tenant)

    async def enable(self, tenant: str) -> None:
        await self._run("update {} set disabled = false where tenant_id = %s", tenant)

    async def disabled(self) -> list[str]:
        """The tenants that are disabled."""
        return [tenant for (tenant,) in await self._run("select tenant_id from {} where disabled order by tenant_id")]

    @override
    async def find(self, tenant: str) -> TenantDatabase | None:
        return await self._known.find(tenant, lambda: self._read(tenant))

    async def _read(self, tenant: str) -> TenantDatabase | None:
        for conninfo, disabled in await self._run(
            "select connection_string, disabled from {} where tenant_id = %s", tenant
        ):
            if disabled:
                raise DisabledTenantError(tenant)
            return _describe(tenant, conninfo)
        return None

    @override
    async def databases(self) -> Sequence[TenantDatabase]:
        found: dict[str, TenantDatabase] = {}

        async def read() -> dict[str, TenantDatabase]:
            nonlocal found
            rows = await self._run("select tenant_id, connection_string from {} where not disabled order by tenant_id")
            found = {tenant: _describe(tenant, conninfo) for tenant, conninfo in rows}
            return found

        await self._known.replace(read)
        return list(found.values())

    @override
    def holds(self, identifier: str, tenant: str) -> bool:
        return identifier == tenant

    async def _run(self, query: str, *values: str) -> list[tuple[Any, ...]]:
        table = sql.Identifier(self._schema, "mt_tenant_databases")
        async with await OwnConnection.connect(self._conninfo) as connection:
            if not self._is_ready:
                async with connection.cursor(row_factory=scalar_row) as cursor:
                    # Two processes that create the same table at once would get in each other's way.
                    await cursor.execute("select pg_advisory_xact_lock(hashtext('mt_tenant_databases'))")
                    create = sql.SQL(_CREATE).format(schema=sql.Identifier(self._schema), table=table)
                    await cursor.execute(create)
            cursor = await connection.execute(sql.SQL(query).format(table), values or None)
            rows = await cursor.fetchall() if cursor.description else []
        self._is_ready = True
        return rows


def _describe(tenant: str, conninfo: str) -> TenantDatabase:
    # As in .NET, tenants that share a database each have an entry for it.
    return TenantDatabase.of_dotnet(tenant, conninfo, frozenset({tenant}))
