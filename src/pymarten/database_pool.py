"""A pool of databases that shares out new tenants, as `MultiTenantedWithShardedDatabases` in .NET does."""

import asyncio
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, override

from psycopg import AsyncConnection, sql

from pymarten.errors import ConfigurationError, DisabledTenantError, UnknownTenantError
from pymarten.liveness import OwnConnection
from pymarten.npgsql import from_npgsql, to_npgsql
from pymarten.options import check_schema
from pymarten.tenancy import KnownTenants, Tenancy, TenantDatabase

_ASSIGNING = 4173_0001
"""The lock that .NET takes too while it chooses the database of a tenant."""

_CREATE = """
create schema if not exists {schema};
create table if not exists {pool} (
    database_id varchar not null, connection_string varchar not null, is_full boolean not null default false,
    tenant_count integer not null default 0,
    constraint pkey_mt_database_pool_database_id primary key (database_id)
);
create table if not exists {assignments} (
    tenant_id varchar not null, database_id varchar not null, assigned_at timestamptz not null default now(),
    disabled boolean not null default false,
    constraint pkey_mt_tenant_assignments_tenant_id primary key (tenant_id),
    constraint fk_tenant_assignment_database foreign key (database_id) references {pool} (database_id)
);
alter table {assignments} add column if not exists disabled boolean not null default false
"""

_ADD = """
insert into {pool} (database_id, connection_string) values (%s, %s)
on conflict (database_id) do update set connection_string = excluded.connection_string
"""

_FIND = """
select a.disabled, a.database_id, p.connection_string from {assignments} a left join {pool} p using (database_id)
where a.tenant_id = %s
"""

_ASSIGN = """
insert into {assignments} (tenant_id, database_id) values (%s, %s)
on conflict (tenant_id) do update set database_id = excluded.database_id, disabled = false
"""

_COUNT = """
update {pool} p set tenant_count = n.count from (
    select p.database_id, count(a.tenant_id) as count
    from {pool} p left join {assignments} a on a.database_id = p.database_id and not a.disabled group by 1
) n where n.database_id = p.database_id and n.count <> p.tenant_count
"""

_LIST = "select database_id, connection_string, is_full, tenant_count from {pool} order by database_id"

_TENANTS = """
select p.database_id, p.connection_string, array_remove(array_agg(a.tenant_id), null)
from {pool} p left join {assignments} a on a.database_id = p.database_id and not a.disabled group by 1, 2 order by 1
"""


@dataclass(frozen=True, slots=True)
class PooledDatabase:
    """A database of a `DatabasePool`."""

    identifier: str
    conninfo: str
    is_full: bool
    """Whether it gets no more tenants."""
    tenant_count: int
    """How many tenants it has, without those that are disabled."""


class TenantAssignment(ABC):
    """Chooses the database of a new tenant. Derive from this for a way of your own."""

    @abstractmethod
    async def choose(self, tenant: str, databases: Sequence[PooledDatabase]) -> str | None:
        """The identifier of one of these databases, or `None` to refuse the tenant.

        There is at least one, and none that is full. This is called for one tenant at a time in all processes.
        """


class HashAssignment(TenantAssignment):
    """Shares out tenants evenly, by a hash of their ids."""

    @override
    async def choose(self, tenant: str, databases: Sequence[PooledDatabase]) -> str | None:
        # The hash of .NET. There, the order of the databases is by chance, so the same tenant can get another one.
        encoded = tenant.encode("utf-16-le", "surrogatepass")
        result = 0x811C9DC5
        for low, high in zip(encoded[::2], encoded[1::2], strict=True):
            result = (result ^ (low | high << 8)) * 0x01000193 & 0xFFFFFFFF
        return databases[result % len(databases)].identifier


class SmallestDatabase(TenantAssignment):
    """Chooses the database with the fewest tenants. Override `size_of` to go by something else."""

    async def size_of(self, database: PooledDatabase) -> float:
        return database.tenant_count

    @override
    async def choose(self, tenant: str, databases: Sequence[PooledDatabase]) -> str | None:
        sizes = [(await self.size_of(database), database.identifier) for database in databases]
        return min(sizes)[1]


class ExplicitAssignment(TenantAssignment):
    """Refuses tenants that nobody has assigned with `MultiDatabaseStore.add_tenant`."""

    @override
    async def choose(self, tenant: str, databases: Sequence[PooledDatabase]) -> str | None:
        return None


class DatabasePool(Tenancy):
    """Databases that share out the tenants, each of which has partitions of its own in the one it gets::

        pool = DatabasePool(main_dsn, {"shard_01": first_dsn, "shard_02": second_dsn}, schema="tenants")
        options = StoreOptions(
            tenancy=TenancyStyle.CONJOINED,
            partition_tenants=ManagedTenantPartitions(schema="tenants"),
            partition_events_by_tenant=True,
        )
        async with MultiDatabaseStore(pool, options) as store:
            ...

    A new tenant gets a database with its first session, and keeps that. So check names that you get from outside, or
    use `ExplicitAssignment`. `MultiDatabaseStore.add_tenant` and `remove_tenant` do this without a session.

    The pool and its tenants are listed in the tables `mt_database_pool` and `mt_tenant_assignments` of the database
    `conninfo`, which .NET can use as well. They contain connection strings with their passwords. The given `databases`
    are added there, or get these connection strings, and others that are listed stay. Unless `create` is false, the
    tables are created when they are first needed.
    """

    def __init__(
        self,
        conninfo: str,
        databases: Mapping[str, str] | None = None,
        *,
        schema: str = "public",
        assignment: TenantAssignment | None = None,
        create: bool = True,
    ) -> None:
        check_schema(schema)
        self._conninfo = conninfo
        self._given = dict(databases or {})
        self._schema = schema
        self._assignment = assignment or HashAssignment()
        self._create = create
        self._is_ready = False
        self._preparing = asyncio.Lock()
        self._known = KnownTenants()

    async def add_database(self, identifier: str, conninfo: str) -> None:
        """Add a database at any time, or change its connection string. Tenants stay where they are."""
        async with await self._connect() as connection:
            await connection.execute(self._sql(_ADD), (identifier, to_npgsql(conninfo)))
        self._known.forget_all()

    async def mark_full(self, identifier: str, *, is_full: bool = True) -> None:
        """Give a database no more tenants. It keeps those that it has."""
        async with await self._connect() as connection:
            query = self._sql("update {pool} set is_full = %s where database_id = %s")
            if not (await connection.execute(query, (is_full, identifier))).rowcount:
                raise ConfigurationError(f"there is no database {identifier!r} in the pool")

    async def pooled_databases(self) -> list[PooledDatabase]:
        """Every database of the pool, with the number of its tenants."""
        async with await self._connect() as connection:
            return await self._list(connection)

    async def assign(self, tenant: str, identifier: str | None = None) -> str:
        """Give a tenant a database, and return which. This only writes that down; see `MultiDatabaseStore.add_tenant`.

        A tenant that has one keeps it, unless you name another. **Its data stays in the old one**, so move that before.
        If you name one, a tenant that was disabled is enabled again.
        """
        self._known.forget(tenant)
        async with await self._connect() as connection:
            await connection.execute("select pg_advisory_xact_lock(%s)", (_ASSIGNING,))
            databases = await self._list(connection)
            if identifier is None:
                if (found := await self._find(connection, tenant)) is not None:
                    return found.identifier
                if not (available := [database for database in databases if not database.is_full]):
                    raise ConfigurationError(f"there is no database for tenant {tenant!r}, because all are full")
                if (identifier := await self._assignment.choose(tenant, available)) is None:
                    raise UnknownTenantError(tenant)
            if identifier not in {database.identifier for database in databases}:
                raise ConfigurationError(f"there is no database {identifier!r} in the pool")
            await connection.execute(self._sql(_ASSIGN), (tenant, identifier))
            await connection.execute(self._sql(_COUNT))
        self._known.forget(tenant)
        return identifier

    async def forget(self, tenant: str) -> None:
        """Take a tenant off the list. Its data stays; see `MultiDatabaseStore.remove_tenant`."""
        await self._change("delete from {assignments} where tenant_id = %s", tenant)

    async def disable(self, tenant: str) -> None:
        """Refuse new sessions of a tenant with `DisabledTenantError`. All that it has stays.

        Other processes notice this when they look at the tables again, as their daemons do.
        """
        await self._change("update {assignments} set disabled = true where tenant_id = %s", tenant)

    async def enable(self, tenant: str) -> None:
        await self._change("update {assignments} set disabled = false where tenant_id = %s", tenant)

    async def disabled(self) -> list[str]:
        """The tenants that are disabled."""
        async with await self._connect() as connection:
            query = self._sql("select tenant_id from {assignments} where disabled order by tenant_id")
            return [tenant for (tenant,) in await (await connection.execute(query)).fetchall()]

    async def locate(self, tenant: str) -> TenantDatabase | None:
        """The database of a tenant, even if that is disabled."""
        async with await self._connect() as connection:
            return await self._find(connection, tenant, even_disabled=True)

    def knows(self, tenant: str) -> bool:
        """Whether the database of a tenant is remembered since the tables were last looked at."""
        return self._known.get(tenant) is not None

    @override
    async def find(self, tenant: str) -> TenantDatabase | None:
        async def read() -> TenantDatabase | None:
            async with await self._connect() as connection:
                return await self._find(connection, tenant)

        return await self._known.find(tenant, read)

    @override
    async def databases(self) -> Sequence[TenantDatabase]:
        result: list[TenantDatabase] = []

        async def read() -> dict[str, TenantDatabase]:
            nonlocal result
            async with await self._connect() as connection:
                rows = await (await connection.execute(self._sql(_TENANTS))).fetchall()
            result = [TenantDatabase(name, from_npgsql(dsn), frozenset(tenants)) for name, dsn, tenants in rows]
            return {tenant: database for database in result for tenant in database.tenants}

        await self._known.replace(read)
        return result

    @override
    def holds(self, identifier: str, tenant: str) -> bool:
        return (known := self._known.get(tenant)) is not None and known.identifier == identifier

    @override
    async def provide(self, tenant: str) -> TenantDatabase:
        if (found := await self.find(tenant)) is None:
            await self.assign(tenant)
            found = await self.find(tenant)
        if found is None:  # Somebody else has removed it at once.
            raise UnknownTenantError(tenant)
        return found

    async def _change(self, query: str, tenant: str) -> None:
        async with await self._connect() as connection:
            await connection.execute("select pg_advisory_xact_lock(%s)", (_ASSIGNING,))
            await connection.execute(self._sql(query), (tenant,))
            await connection.execute(self._sql(_COUNT))
        self._known.forget(tenant)

    async def _find(
        self, connection: AsyncConnection[Any], tenant: str, *, even_disabled: bool = False
    ) -> TenantDatabase | None:
        row = await (await connection.execute(self._sql(_FIND), (tenant,))).fetchone()
        if row is None:
            return None
        disabled, identifier, conninfo = row
        if disabled and not even_disabled:
            raise DisabledTenantError(tenant)
        if conninfo is None:
            raise ConfigurationError(f"the database {identifier!r} of tenant {tenant!r} is not in the pool any more")
        return TenantDatabase(identifier, from_npgsql(conninfo), frozenset({tenant}))

    async def _list(self, connection: AsyncConnection[Any]) -> list[PooledDatabase]:
        rows = await (await connection.execute(self._sql(_LIST))).fetchall()
        return [PooledDatabase(name, from_npgsql(conninfo), full, count) for name, conninfo, full, count in rows]

    async def _connect(self) -> AsyncConnection[Any]:
        if not self._is_ready:
            async with self._preparing:
                if not self._is_ready:
                    await self._prepare()
                    self._is_ready = True
        return await OwnConnection.connect(self._conninfo)

    async def _prepare(self) -> None:
        async with await OwnConnection.connect(self._conninfo) as connection:
            if self._create:
                # Two processes that create the same table at once would get in each other's way.
                await connection.execute("select pg_advisory_xact_lock(%s)", (_ASSIGNING,))
                await connection.execute(self._sql(_CREATE))
            for identifier, conninfo in sorted(self._given.items()):
                await connection.execute(self._sql(_ADD), (identifier, to_npgsql(conninfo)))

    def _sql(self, query: str) -> sql.Composed:
        return sql.SQL(query).format(
            schema=sql.Identifier(self._schema),
            pool=sql.Identifier(self._schema, "mt_database_pool"),
            assignments=sql.Identifier(self._schema, "mt_tenant_assignments"),
        )
