"""Partitions for tenants that are registered in the table `mt_tenant_partitions`, as in .NET."""

import re
import unicodedata
from collections import defaultdict
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import replace
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection, sql

from pymarten.errors import NO_PARTITION, ConfigurationError, SchemaMismatchError, UnknownTenantError
from pymarten.events.base import parse_shard_name
from pymarten.naming import MAX_IDENTIFIER, Location
from pymarten.options import DEFAULT_TENANT, AutoCreate, StoreOptions
from pymarten.partitioning import ManagedTenantPartitions, TenantTable
from pymarten.row_security import access_of, apply_access, settings_in_use
from pymarten.schema.migration import SchemaPart, bring_up_to_date
from pymarten.schema.partitions import BY_TENANT, EVENT_TABLES, listed_values, tenant_sequence
from pymarten.schema.snapshot import TEMPORARY

TENANTS_TABLE = "mt_tenant_partitions"
DEFAULT_SUFFIX = "__default__"
_SUFFIX = re.compile(r"\w+", re.ASCII)

_TABLE = SchemaPart(
    (
        f"create table {TEMPORARY}.{TENANTS_TABLE} (partition_value varchar not null, partition_suffix varchar null,"
        f" constraint pkey_{TENANTS_TABLE}_partition_value primary key (partition_value))",
    ),
    table=TENANTS_TABLE,
)

_PARTITIONS = """
select n.nspname, p.relname, c.relname, pg_get_expr(c.relpartbound, c.oid) from pg_inherits
join pg_class c on c.oid = inhrelid join pg_class p on p.oid = inhparent join pg_namespace n on n.oid = p.relnamespace
where (n.nspname, p.relname) in (select * from unnest(%s::text[], %s::text[]))
"""


async def _partitions(
    connection: AsyncConnection[Any], tables: Collection[Location]
) -> list[tuple[str, str, str, str]]:
    """Those of some tables: the schema, the name of the table, that of the partition, and what belongs there."""
    schemas, names = [schema for schema, _ in tables], [name for _, name in tables]
    return await (await connection.execute(_PARTITIONS, (schemas, names))).fetchall()


def partition_name(suffix: str) -> str:
    """What .NET makes of the suffix of a tenant for the names of tables. The one of the sequence stays as it is."""
    return re.sub("[^a-z0-9_]", "_", suffix.lower())


def tenant_registry(options: StoreOptions) -> dict[str, SchemaPart]:
    """The table with the tenants, by its schema, if the store has one."""
    managed = options.partition_tenants
    if isinstance(managed, ManagedTenantPartitions):
        return {managed.schema or options.schema: _TABLE}
    return {options.schema: _TABLE} if options.partition_events_by_tenant else {}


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
            tenants = dict(await (await connection.execute(query.format(table))).fetchall())
            # These become parts of names, also in the function that appends events, which does not expect such text.
            if wrong := {tenant: suffix for tenant, suffix in tenants.items() if _is_unsafe(suffix)}:
                raise ConfigurationError(
                    f"{schema}.{TENANTS_TABLE} has names for partitions with a quote, \\ or control character, which"
                    f" neither PyMarten nor .NET Marten writes: {wrong}. Find out where they come from and delete them"
                )
            return tenants
    return {}


async def hold_tenant(connection: AsyncConnection[Any], options: StoreOptions, tenant: str) -> None:
    """Make sure that a tenant has partitions, and is not removed until the transaction ends."""
    for schema in tenant_registry(options):
        query = sql.SQL("select from {} where partition_value = %s for key share")
        cursor = await connection.execute(query.format(sql.Identifier(schema, TENANTS_TABLE)), (tenant,))
        if await cursor.fetchone() is None:
            raise UnknownTenantError(tenant, NO_PARTITION)


async def _take_tenants(connection: AsyncConnection[Any], options: StoreOptions, tenants: Collection[str]) -> None:
    """Wait for daemons that work for these tenants. This comes first, so that nobody waits for each other."""
    for schema in tenant_registry(options):
        query = sql.SQL("select from {} where partition_value = any(%s) order by partition_value for update")
        await connection.execute(query.format(sql.Identifier(schema, TENANTS_TABLE)), (list(tenants),))


async def open_registry(
    connection: AsyncConnection[Any], options: StoreOptions, auto_create: AutoCreate
) -> dict[str, str]:
    """Create the table if that is allowed, and read it."""
    for schema, part in tenant_registry(options).items():
        await bring_up_to_date(
            connection, options.schema, [replace(part, schema=schema)], auto_create, options.schema_role
        )
    return await registered_tenants(connection, options)


def with_suffixes(
    options: StoreOptions, tenants: Iterable[str | UUID] | Mapping[str, str] | Mapping[UUID, str]
) -> dict[str, str]:
    """What the partitions of new tenants should be called."""
    correct = options.tenant_id_style.correct
    if isinstance(tenants, Mapping):
        return {correct(str(tenant)): suffix for tenant, suffix in tenants.items()}

    def suffix_of(tenant: str | UUID) -> str:
        if tenant == DEFAULT_TENANT:
            return DEFAULT_SUFFIX
        # Without hyphens, because a name could not have them.
        return tenant.hex if isinstance(tenant, UUID) else correct(tenant)

    return {correct(str(tenant)): suffix_of(tenant) for tenant in tenants}


def with_default_tenant(tenants: Mapping[str, str]) -> dict[str, str]:
    """Add the partition for streams that belong to all tenants."""
    return {DEFAULT_TENANT: DEFAULT_SUFFIX, **tenants}


def check_reserved(tenants: Mapping[str, str]) -> None:
    for tenant, suffix in tenants.items():
        if partition_name(suffix) == DEFAULT_SUFFIX and tenant != DEFAULT_TENANT:
            raise ConfigurationError(
                f"the name {suffix!r} is reserved for the partition of global projections, so {tenant!r} needs another"
            )


def _is_unsafe(name: str) -> bool:
    return any(character in "\"'\\" or unicodedata.category(character) == "Cc" for character in name)


def check_tenant_name(tenant: str) -> None:
    """Refuse what .NET refuses in names that it derives from a tenant."""
    if _is_unsafe(tenant):
        raise ConfigurationError(f"tenant {tenant!r} cannot have partitions, with a quote, \\ or control character")


def check_suffixes(suffixes: Collection[str], tables: Collection[str], *, any_character: bool = False) -> None:
    if wrong := [suffix for suffix in suffixes if not any_character and not _SUFFIX.fullmatch(suffix)]:
        raise ConfigurationError(
            f"{', '.join(map(repr, wrong))} cannot be in the name of a partition, which can only have letters, digits"
            " and _. Give each tenant a name for it: {'tenant-1': 'tenant_1'}"
        )
    longest = max(map(len, tables), default=0)
    if wrong := [suffix for suffix in suffixes if longest + 1 + len(suffix.encode()) > MAX_IDENTIFIER]:
        raise ConfigurationError(
            f"{', '.join(map(repr, wrong))} is too long for the name of a partition, which can have"
            f" {MAX_IDENTIFIER - longest - 1} characters after that of the table"
        )


async def check_can_partition(connection: AsyncConnection[Any], options: StoreOptions) -> None:
    """Refuse to split the tables of events that others have made without partitions."""
    query = """
        select c.relname from pg_class c where c.relnamespace = (select oid from pg_namespace where nspname = %s)
        and c.relname = any(%s) and coalesce(pg_get_partkeydef(c.oid), '') <> %s order by 1
    """
    if not options.partition_events_by_tenant:
        return
    rows = await (await connection.execute(query, (options.schema_of_events, list(EVENT_TABLES), BY_TENANT))).fetchall()
    if rows:
        raise SchemaMismatchError(
            f"{' and '.join(name for (name,) in rows)} in schema {options.schema_of_events!r} cannot be split by"
            " tenant, because each tenant has its own sequence then; copy the events into a new event store"
        )


async def register_tenants(
    connection: AsyncConnection[Any], options: StoreOptions, tenants: Mapping[str, str], tables: Sequence[Location]
) -> None:
    """Note new tenants. Those that are there stay where they are."""
    # The partition of a tenant that was removed may still be meant for it, if others share it.
    present = {
        value: partition.removeprefix(f"{table}_")
        for _, table, partition, bound in await _partitions(connection, tables)
        for value in listed_values(bound)
    }
    for schema in tenant_registry(options):
        query = sql.SQL("insert into {} (partition_value, partition_suffix) values (%s, %s) on conflict do nothing")
        async with connection.cursor() as cursor:
            await cursor.executemany(
                query.format(sql.Identifier(schema, TENANTS_TABLE)),
                [(tenant, present.get(tenant, suffix)) for tenant, suffix in tenants.items()],
            )


_SPLIT_BY_TENANT = """
select n.nspname, c.relname from pg_class c join pg_namespace n on n.oid = c.relnamespace
where n.nspname = any(%s) and c.relkind = 'p' and not c.relispartition and pg_get_partkeydef(c.oid) = %s
order by 1, 2
"""


_LOST = """
select n.nspname, c.relname, c.relname || '_' || s.suffix from pg_class c join pg_namespace n on n.oid = c.relnamespace
cross join unnest(%s::text[]) as s(suffix)
join pg_class p on p.relnamespace = c.relnamespace and p.relname = c.relname || '_' || s.suffix and p.relkind = 'r'
where n.nspname = any(%s) and c.relkind = 'p' and not c.relispartition and pg_get_partkeydef(c.oid) = %s
and not p.relispartition order by 1, 2, 3
"""


async def lost_partitions(
    connection: AsyncConnection[Any], options: StoreOptions, schemas: Collection[str]
) -> list[str]:
    """What attaches the partitions of tenants again that somebody has detached, with what is in them."""
    bounds = tenant_bounds(await registered_tenants(connection, options))
    rows = await (await connection.execute(_LOST, (list(bounds), list(schemas), BY_TENANT))).fetchall()
    return [
        f"alter table {sql.Identifier(schema, table).as_string(connection)} attach partition"
        f" {sql.Identifier(schema, partition).as_string(connection)} {bounds[partition.removeprefix(f'{table}_')]}"
        for schema, table, partition in rows
    ]


async def lacks_partitions(connection: AsyncConnection[Any], schemas: Collection[str], tenant: str) -> bool:
    """Whether some table with a partition for each tenant has none for this one."""
    rows = await (await connection.execute(_SPLIT_BY_TENANT, (list(schemas), BY_TENANT))).fetchall()
    placed = {
        (schema, table)
        for schema, table, _, bound in await _partitions(connection, rows)
        if bound == "DEFAULT" or tenant in listed_values(bound)
    }
    return not placed.issuperset(rows)


async def missing_sequences(
    connection: AsyncConnection[Any], options: StoreOptions, tenants: Mapping[str, str]
) -> dict[str, list[str]]:
    """The names of the sequences that are not there, each with its tenants."""
    query = "select sequencename from pg_sequences where schemaname = %s"
    rows = await (await connection.execute(query, (options.schema_of_events,))).fetchall()
    found = {name for (name,) in rows}
    result: dict[str, list[str]] = defaultdict(list)
    for tenant, suffix in tenants.items():
        if (name := tenant_sequence(suffix)) not in found:
            result[name].append(tenant)
    return dict(result)


async def continue_sequences(
    connection: AsyncConnection[Any], options: StoreOptions, made: Mapping[str, Collection[str]]
) -> None:
    """Let new sequences go on after the events that their tenants have already, because another one was lost."""
    events = sql.Identifier(options.schema_of_events, "mt_events")
    query = sql.SQL(
        "select setval(%s::regclass, last) from (select max(seq_id) as last from {} where tenant_id = any(%s)) e"
        " where last is not null"
    ).format(events)
    for name, tenants in made.items():
        sequence = sql.Identifier(options.schema_of_events, name).as_string(connection)
        await connection.execute(query, (sequence, list(tenants)))


_REFERENCES = """
select n.nspname, c.relname, k.conname, pg_get_constraintdef(k.oid) from pg_constraint k
join pg_class c on c.oid = k.conrelid join pg_namespace n on n.oid = c.relnamespace
join pg_class r on r.oid = k.confrelid join pg_namespace s on s.oid = r.relnamespace
where k.contype = 'f' and k.conparentid = 0
and (s.nspname, r.relname) in (select * from unnest(%s::text[], %s::text[]))
order by 1, 2, 3
"""


async def missing_partitions(
    connection: AsyncConnection[Any], options: StoreOptions, schemas: Collection[str], known: Collection[Location]
) -> list[str]:
    """What gives all tenants partitions in tables that this store does not know, but another one does.

    A program that only adds tenants may know no document types at all. A table with a partition for all that have none
    is left alone, because it needs no others.
    """
    rows = await (await connection.execute(_SPLIT_BY_TENANT, (list(schemas), BY_TENANT))).fetchall()
    tables = [table for table in rows if table not in known]
    tenants = await registered_tenants(connection, options)
    found: dict[Location, dict[str, str]] = {table: {} for table in tables}
    for schema, name, partition, bound in await _partitions(connection, tables):
        found[schema, name][partition] = bound
    statements: list[str] = []
    wider: list[Location] = []
    for table, partitions in found.items():
        if "DEFAULT" in partitions.values():
            continue
        parent = sql.Identifier(*table).as_string(connection)
        placed = {tenant for bound in partitions.values() for tenant in listed_values(bound)}
        for suffix, group in bounds_of(tenants).items():
            if placed.issuperset(group):
                continue
            name = f"{table[1]}_{suffix}"
            own = sql.Identifier(table[0], name).as_string(connection)
            together = {*listed_values(partitions.get(name, "")), *(set(group) - placed)}
            values = ", ".join(map(_literal, sorted(together)))
            if name in partitions:
                wider.append(table)
                statements.append(f"alter table {parent} detach partition {own}")
                statements.append(f"alter table {parent} attach partition {own} for values in ({values})")
            else:
                statements.append(f"create table {own} partition of {parent} for values in ({values})")
    if not wider:
        return statements
    # PostgreSQL does not let go of a partition that other rows refer to.
    parents = [schema for schema, _ in wider], [name for _, name in wider]
    drop, restore = [], []
    references = await (await connection.execute(_REFERENCES, parents)).fetchall()
    for schema, name, constraint, definition in references:
        change = f"alter table {sql.Identifier(schema, name).as_string(connection)}"
        key = sql.Identifier(constraint).as_string(connection)
        drop.append(f"{change} drop constraint {key}")
        restore.append(f"{change} add constraint {key} {definition}")
    return [*drop, *statements, *restore]


async def drop_partitions(
    connection: AsyncConnection[Any], options: StoreOptions, suffixes: Collection[str], tables: Sequence[Location]
) -> None:
    """Remove partitions with all that is in them, and their tenants. Tables that refer to others come first."""
    names = set(map(partition_name, suffixes))
    registered = await registered_tenants(connection, options)
    gone = [tenant for tenant, suffix in registered.items() if partition_name(suffix) in names]
    await _take_tenants(connection, options, gone)
    if options.partition_events_by_tenant:
        # What belongs to events has no partitions, but can refer to them.
        for table in tables:
            if table[1] not in EVENT_TABLES and not table[1].startswith("mt_doc_"):
                await _delete_rows(connection, table, gone)
    found: dict[Location, list[str]] = defaultdict(list)
    for schema, name, partition, _ in await _partitions(connection, tables):
        if partition.removeprefix(f"{name}_") in names:
            found[schema, name].append(partition)
    for table in tables:
        for partition in found[table]:
            own, parent = sql.Identifier(table[0], partition), sql.Identifier(*table)
            # A table can refer to itself. PostgreSQL would not let go of the partition then.
            await connection.execute(sql.SQL("delete from {}").format(own))
            await connection.execute(sql.SQL("alter table {} detach partition {}").format(parent, own))
            await connection.execute(sql.SQL("drop table {}").format(own))
    for schema in tenant_registry(options):
        await connection.execute(
            sql.SQL("delete from {} where partition_value = any(%s)").format(sql.Identifier(schema, TENANTS_TABLE)),
            (gone,),
        )
    if options.partition_events_by_tenant:
        await _forget_progress(connection, options, gone)
        for suffix in {registered[tenant] for tenant in gone}:
            sequence = sql.Identifier(options.schema_of_events, tenant_sequence(suffix))
            await connection.execute(sql.SQL("drop sequence if exists {}").format(sequence))


async def _delete_rows(connection: AsyncConnection[Any], table: Location, tenants: Collection[str]) -> None:
    query = sql.SQL("delete from {} where tenant_id = any(%s)").format(sql.Identifier(*table))
    await connection.execute(query, (list(tenants),))


async def _forget_progress(connection: AsyncConnection[Any], options: StoreOptions, tenants: Collection[str]) -> None:
    """Delete how far projections have come for tenants, whose events would start from 1 again."""
    table = sql.Identifier(options.schema_of_events, "mt_event_progression")
    found = await connection.execute("select to_regclass(%s) is null", (table.as_string(connection),))
    if await found.fetchone() == (True,):
        return
    rows = await (await connection.execute(sql.SQL("select name from {}").format(table))).fetchall()
    names = [name for (name,) in rows if parse_shard_name(name).tenant_id in tenants]
    await connection.execute(sql.SQL("delete from {} where name = any(%s)").format(table), (names,))


_TENANT_TABLES = r"""
select c.oid::bigint, c.relnamespace::regnamespace::name::text, c.relname, array(
    select confrelid::bigint from pg_constraint where conrelid = c.oid and contype = 'f' and confrelid <> c.oid
)
from pg_class c join pg_attribute a on a.attrelid = c.oid
where c.relnamespace in (select oid from pg_namespace where nspname = any(%s)) and c.relkind in ('r', 'p')
and not c.relispartition and c.relname like 'mt\_%%' and a.attname = 'tenant_id' and not a.attisdropped
order by 1
"""
_NOT_OF_TENANTS = {"mt_tenant_databases"}


async def tables_of_tenants(
    connection: AsyncConnection[Any], options: StoreOptions, schemas: Collection[str]
) -> list[Location]:
    """The tables with rows of tenants. Those that refer to others come first."""
    rows = await (await connection.execute(_TENANT_TABLES, (list(schemas),))).fetchall()
    waiting = {
        oid: ((schema, name), set(targets)) for oid, schema, name, targets in rows if name not in _NOT_OF_TENANTS
    }
    names = [found.table.name for found in options.schema_objects if isinstance(found, TenantTable)]
    query = "select tablename from pg_tables where schemaname = %s and tablename = any(%s) order by 1"
    own = await (await connection.execute(query, (options.schema, names))).fetchall()
    ordered = [(options.schema, name) for (name,) in own]
    while waiting:
        needed = set().union(*(targets for _, targets in waiting.values()))
        # If all are needed, some refer to each other. No order is right for these.
        ready = [oid for oid in waiting if oid not in needed] or [next(iter(waiting))]
        ordered += [waiting.pop(oid)[0] for oid in ready]
    return ordered


async def delete_tenant(
    connection: AsyncConnection[Any], options: StoreOptions, schemas: Collection[str], tenant: str
) -> list[Location]:
    """Delete all that a tenant has, and its partition if no other tenant shares that. Returns the tables."""
    tables = await tables_of_tenants(connection, options, schemas)
    tenants = await registered_tenants(connection, options)
    if (suffix := tenants.pop(tenant, None)) is not None:
        await _take_tenants(connection, options, [tenant])
        if partition_name(suffix) not in set(map(partition_name, tenants.values())):
            await drop_partitions(connection, options, [suffix], tables)
        for schema in tenant_registry(options):
            query = sql.SQL("delete from {} where partition_value = %s").format(sql.Identifier(schema, TENANTS_TABLE))
            await connection.execute(query, (tenant,))
    await apply_access(connection, access_of(await settings_in_use(connection, schemas), (tenant,)))
    for table in tables:
        await _delete_rows(connection, table, [tenant])
    if options.partition_events_by_tenant and tables:
        await _forget_progress(connection, options, [tenant])
    return tables


def bounds_of(tenants: Mapping[str, str]) -> dict[str, list[str]]:
    """The tenants in each partition."""
    result: dict[str, list[str]] = defaultdict(list)
    for tenant, suffix in tenants.items():
        result[partition_name(suffix)].append(tenant)
    return dict(result)


def tenant_bounds(tenants: Mapping[str, str]) -> dict[str, str]:
    """What belongs in each partition, as PostgreSQL wants it."""

    return {name: f"FOR VALUES IN ({', '.join(map(_literal, group))})" for name, group in bounds_of(tenants).items()}


def _literal(tenant: str) -> str:
    return "'" + tenant.replace("'", "''") + "'"
