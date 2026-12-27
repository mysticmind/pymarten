"""Partitions for tenants that are registered in the table `mt_tenant_partitions`, as in .NET."""

import re
from collections import defaultdict
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection, sql

from pymarten.errors import ConfigurationError
from pymarten.naming import MAX_IDENTIFIER
from pymarten.options import AutoCreate, StoreOptions
from pymarten.partitioning import ManagedTenantPartitions
from pymarten.schema.migration import SchemaPart, bring_up_to_date
from pymarten.schema.partitions import listed_values
from pymarten.schema.snapshot import TEMPORARY

TENANTS_TABLE = "mt_tenant_partitions"
_SUFFIX = re.compile(r"\w+", re.ASCII)

_TABLE = SchemaPart(
    (
        f"create table {TEMPORARY}.{TENANTS_TABLE} (partition_value varchar not null, partition_suffix varchar null,"
        f" constraint pkey_{TENANTS_TABLE}_partition_value primary key (partition_value))",
    ),
    table=TENANTS_TABLE,
)

_PARTITIONS = """
select p.relname, c.relname, pg_get_expr(c.relpartbound, c.oid) from pg_inherits
join pg_class c on c.oid = inhrelid join pg_class p on p.oid = inhparent
where p.relnamespace = (select oid from pg_namespace where nspname = %s) and p.relname = any(%s)
"""


def tenant_registry(options: StoreOptions) -> dict[str, SchemaPart]:
    """The table with the tenants, by its schema, if the store has one."""
    managed = options.partition_tenants
    if not isinstance(managed, ManagedTenantPartitions):
        return {}
    return {managed.schema or options.schema: _TABLE}


async def registered_tenants(connection: AsyncConnection[Any], options: StoreOptions) -> dict[str, str]:
    """The tenants that have partitions, with the ends of the names of these."""
    for schema in tenant_registry(options):
        [[exists]] = await (
            await connection.execute(
                "select exists (select from pg_tables where schemaname = %s and tablename = %s)",
                (schema, TENANTS_TABLE),
            )
        ).fetchall()
        if exists:
            query = sql.SQL("select partition_value, coalesce(partition_suffix, partition_value) from {} order by 1")
            table = sql.Identifier(schema, TENANTS_TABLE)
            return dict(await (await connection.execute(query.format(table))).fetchall())
    return {}


async def open_registry(
    connection: AsyncConnection[Any], options: StoreOptions, auto_create: AutoCreate
) -> dict[str, str]:
    """Create the table if that is allowed, and read it."""
    for schema, part in tenant_registry(options).items():
        await bring_up_to_date(connection, schema, [part], auto_create)
    return await registered_tenants(connection, options)


def with_suffixes(
    options: StoreOptions, tenants: Iterable[str | UUID] | Mapping[str, str] | Mapping[UUID, str]
) -> dict[str, str]:
    """What the partitions of new tenants should be called."""
    correct = options.tenant_id_style.correct
    if isinstance(tenants, Mapping):
        return {correct(str(tenant)): suffix for tenant, suffix in tenants.items()}
    # Without hyphens, because a name could not have them.
    return {correct(str(tenant)): tenant.hex if isinstance(tenant, UUID) else correct(tenant) for tenant in tenants}


def check_suffixes(suffixes: Collection[str], tables: Collection[str]) -> None:
    if wrong := [suffix for suffix in suffixes if not _SUFFIX.fullmatch(suffix)]:
        raise ConfigurationError(
            f"{', '.join(map(repr, wrong))} cannot be in the name of a partition, which can only have letters, digits"
            " and _. Give each tenant a name for it: {'tenant-1': 'tenant_1'}"
        )
    longest = max(map(len, tables), default=0)
    if wrong := [suffix for suffix in suffixes if longest + 1 + len(suffix) > MAX_IDENTIFIER]:
        raise ConfigurationError(
            f"{', '.join(map(repr, wrong))} is too long for the name of a partition, which can have"
            f" {MAX_IDENTIFIER - longest - 1} characters after that of the table"
        )


async def register_tenants(
    connection: AsyncConnection[Any], options: StoreOptions, tenants: Mapping[str, str], tables: Sequence[str]
) -> None:
    """Note new tenants. Those that are there stay where they are."""
    # The partition of a tenant that was removed may still be meant for it, if others share it.
    rows = await (await connection.execute(_PARTITIONS, (options.schema, list(tables)))).fetchall()
    present = {
        value: partition.removeprefix(f"{table}_") for table, partition, bound in rows for value in listed_values(bound)
    }
    for schema in tenant_registry(options):
        query = sql.SQL("insert into {} (partition_value, partition_suffix) values (%s, %s) on conflict do nothing")
        async with connection.cursor() as cursor:
            await cursor.executemany(
                query.format(sql.Identifier(schema, TENANTS_TABLE)),
                [(tenant, present.get(tenant, suffix)) for tenant, suffix in tenants.items()],
            )


async def drop_partitions(
    connection: AsyncConnection[Any], options: StoreOptions, suffixes: Collection[str], tables: Sequence[str]
) -> None:
    """Remove partitions with all that is in them, and their tenants. Tables that refer to others come first."""
    lowered = {suffix.lower() for suffix in suffixes}
    found: dict[str, list[str]] = defaultdict(list)
    for table, partition, _ in await (await connection.execute(_PARTITIONS, (options.schema, list(tables)))).fetchall():
        if partition.removeprefix(f"{table}_") in lowered:
            found[table].append(partition)
    for table in tables:
        for partition in found[table]:
            own, parent = (sql.Identifier(options.schema, name) for name in (partition, table))
            # A table can refer to itself. PostgreSQL would not let go of the partition then.
            await connection.execute(sql.SQL("delete from {}").format(own))
            await connection.execute(sql.SQL("alter table {} detach partition {}").format(parent, own))
            await connection.execute(sql.SQL("drop table {}").format(own))
    for schema in tenant_registry(options):
        await connection.execute(
            sql.SQL("delete from {} where lower(coalesce(partition_suffix, partition_value)) = any(%s)").format(
                sql.Identifier(schema, TENANTS_TABLE)
            ),
            (list(lowered),),
        )


_TENANT_TABLES = r"""
select c.oid::bigint, c.relname, array(
    select confrelid::bigint from pg_constraint where conrelid = c.oid and contype = 'f' and confrelid <> c.oid
)
from pg_class c join pg_attribute a on a.attrelid = c.oid
where c.relnamespace = (select oid from pg_namespace where nspname = %s) and c.relkind in ('r', 'p')
and not c.relispartition and c.relname like 'mt\_%%' and a.attname = 'tenant_id' and not a.attisdropped
order by 1
"""
_NOT_OF_TENANTS = {"mt_tenant_databases"}


async def tables_of_tenants(connection: AsyncConnection[Any], schema: str) -> list[str]:
    """The tables with rows of tenants. Those that refer to others come first."""
    rows = await (await connection.execute(_TENANT_TABLES, (schema,))).fetchall()
    waiting = {oid: (name, set(targets)) for oid, name, targets in rows if name not in _NOT_OF_TENANTS}
    ordered = []
    while waiting:
        needed = set().union(*(targets for _, targets in waiting.values()))
        # If all are needed, some refer to each other. No order is right for these.
        ready = [oid for oid in waiting if oid not in needed] or [next(iter(waiting))]
        ordered += [waiting.pop(oid)[0] for oid in ready]
    return ordered


async def delete_tenant(connection: AsyncConnection[Any], options: StoreOptions, tenant: str) -> list[str]:
    """Delete all that a tenant has, and its partition if no other tenant shares that. Returns the tables."""
    tables = await tables_of_tenants(connection, options.schema)
    tenants = await registered_tenants(connection, options)
    if (suffix := tenants.pop(tenant, None)) is not None:
        if suffix.lower() not in {other.lower() for other in tenants.values()}:
            await drop_partitions(connection, options, [suffix], tables)
        for schema in tenant_registry(options):
            table = sql.Identifier(schema, TENANTS_TABLE)
            await connection.execute(sql.SQL("delete from {} where partition_value = %s").format(table), (tenant,))
    for name in tables:
        table = sql.Identifier(options.schema, name)
        await connection.execute(sql.SQL("delete from {} where tenant_id = %s").format(table), (tenant,))
    return tables


def bounds_of(tenants: Mapping[str, str]) -> dict[str, list[str]]:
    """The tenants in each partition."""
    result: dict[str, list[str]] = defaultdict(list)
    for tenant, suffix in tenants.items():
        result[suffix.lower()].append(tenant)
    return dict(result)
