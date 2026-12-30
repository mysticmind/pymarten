"""Finds out how a schema differs from what the store needs, and changes it.

PostgreSQL does the comparison: what the store needs is created among the temporary objects of the connection, described
in the same way as what is there, and undone.
"""

import logging
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Any

import psycopg
from psycopg import AsyncConnection, sql

from pymarten.errors import ConfigurationError, SchemaMigrationError, SchemaMismatchError
from pymarten.options import AutoCreate
from pymarten.partitioning import Hypertable, PartitionOwner
from pymarten.row_security import POLICY
from pymarten.schema import hypertables
from pymarten.schema.concurrent import ConcurrentIndex
from pymarten.schema.parameters import written
from pymarten.schema.partitions import BY_ARCHIVED, BY_TENANT, EVENT_TABLES, listed_values
from pymarten.schema.snapshot import (
    TAG_INDEX,
    WITHOUT_LIST,
    Column,
    Constraint,
    Snapshot,
    Table,
    indexes_with_lists,
    rename_schema,
    take_snapshot,
)

logger = logging.getLogger("pymarten.schema")

_APPLY_CHANGES_LOCK = 4004
"""The advisory lock .NET Marten takes while it changes a schema."""
_ADD_TENANTS_LOCK = 4596
"""The first half of the one it takes while it makes partitions for tenants. The other half depends on the schema."""

_BEFORE = "mt_before_rebuild"
"""The name of a table while its rows move to a new one."""

_VERSION = "mt_version"
_NEVER_DROPPED = {
    "mt_doc_type": "holds documents of several classes; register its model with `subclasses`",
    "mt_binary": "holds the bytes of documents; give its model a field of type `BinaryData`",
}


@dataclass(frozen=True, slots=True)
class Reference:
    """A foreign key. There is no statement for it, because a temporary table can only refer to temporary ones."""

    name: str
    columns: tuple[str, ...]
    table: tuple[str, ...]
    """With its schema, unless that is the one of the referring table."""
    linked: tuple[str, ...]
    actions: str = ""
    """As PostgreSQL writes them."""


@dataclass(frozen=True, slots=True)
class SchemaPart:
    """Objects that belong together, as statements that create them in the schema `pg_temp`."""

    statements: tuple[str, ...]
    schema: str | None = None
    """Where they belong, unless that is the schema of the store."""
    is_shared: bool = False
    """Whether these are the functions that tables in any schema can use."""
    table: str | None = None
    """The table, if that is what the statements create."""
    refills: Mapping[str, str] = field(default_factory=dict)
    """For columns that hold a copy of other data: the SQL expression for it."""
    fills: Mapping[str, str] = field(default_factory=dict)
    """What to do after creating one of the tables."""
    archived: Mapping[str, str] = field(default_factory=dict)
    """For tables with a copy of `is_archived`: the SQL expression for it, when all rows move from the table `old`."""
    partition_owner: PartitionOwner = PartitionOwner.STORE
    tenant_tables: frozenset[str] = frozenset()
    """Those of several tables that have partitions for the tenants that are registered."""
    ignored_indexes: frozenset[str] = frozenset()
    concurrent_indexes: frozenset[str] = frozenset()
    """Those to build without blocking those who write, if the table exists."""
    references: tuple[Reference, ...] = ()
    hypertable: tuple[str, Hypertable] | None = None
    """The column with the time, if TimescaleDB is to split the table."""
    extensions: frozenset[str] = frozenset()
    """Those that the statements need. They name their objects with `extension_object`."""


def extension_object(extension: str, name: str) -> str:
    """Stands for something of an extension, which can be in any schema."""
    return f"extension_{extension}.{name}"


@dataclass(frozen=True, slots=True)
class Migration:
    """How a database differs from what the store needs."""

    updates: tuple[str, ...] = ()
    """The statements that change the database."""
    rollbacks: tuple[str, ...] = ()
    """Those that change it back. They cannot restore data that was dropped."""
    creates_only: bool = True
    """Whether nothing that exists has to change."""
    obstacles: tuple[str, ...] = ()
    """Changes that existing tables do not allow. `AutoCreate.ALL` replaces those tables."""
    role: str | None = None
    """Who makes the changes, and owns what is created, if that is not the user of the connection."""
    indexes: tuple[ConcurrentIndex, ...] = ()
    """What has to be built after the updates, and outside of a transaction."""

    def __bool__(self) -> bool:
        """Whether there is any difference."""
        return bool(self.updates or self.indexes)

    @property
    def update_sql(self) -> str:
        """All changes as a script. It cannot run in one transaction if it has a ``create index concurrently``."""
        built = tuple(statement for index in self.indexes for statement in (*index.drop, *index.create))
        return _script(self._as_role(self.updates + built))

    @property
    def rollback_sql(self) -> str:
        return _script(self._as_role(self.rollbacks))

    def _as_role(self, statements: tuple[str, ...]) -> tuple[str, ...]:
        if self.role is None or not statements:
            return statements
        return (f"set role {_quoted(self.role)}", *statements, "reset role")

    def __add__(self, other: Migration) -> Migration:
        return Migration(
            updates=self.updates + other.updates,
            rollbacks=other.rollbacks + self.rollbacks,
            creates_only=self.creates_only and other.creates_only,
            obstacles=self.obstacles + other.obstacles,
            role=self.role or other.role,
            indexes=self.indexes + other.indexes,
        )


def _quoted(name: str) -> str:
    return f'"{name.replace('"', '""')}"'


def _script(statements: Sequence[str]) -> str:
    return "".join(f"{statement.strip().removesuffix(';')};\n" for statement in statements)


async def plan(
    connection: AsyncConnection[Any],
    schema: str,
    parts: Sequence[SchemaPart],
    auto_create: AutoCreate,
    *,
    from_nothing: bool = False,
) -> Migration:
    """Compare the schema of a store, and any others that its parts are for, with what they should have.

    With `AutoCreate.CREATE_ONLY`, only what is missing counts. `from_nothing` compares with an empty database instead.
    """
    groups: dict[str, list[SchemaPart]] = {schema: []}
    for part in parts:
        groups.setdefault(part.schema or schema, []).append(part)
    # Tables in other schemas use the functions, so these come first.
    plans = [
        await _plan(connection, name, own, auto_create, schema, _shared(parts), from_nothing=from_nothing)
        for name, own in groups.items()
        if own
    ]
    return Migration(
        updates=_in_order([found.updates for found in plans]),
        rollbacks=_in_order([found.rollbacks for found in reversed(plans)]),
        creates_only=all(found.creates_only for found in plans),
        obstacles=tuple(obstacle for found in plans for obstacle in found.obstacles),
        indexes=tuple(index for found in plans for index in found.indexes),
    )


def _shared(parts: Iterable[SchemaPart]) -> list[SchemaPart]:
    return [part for part in parts if part.is_shared]


@dataclass(frozen=True, slots=True)
class _Steps:
    """Statements for one schema. Foreign keys can lead to others, so they go before all else, and come after it."""

    first: list[str]
    main: list[str]
    last: list[str]


@dataclass(frozen=True, slots=True)
class _Plan:
    updates: _Steps
    rollbacks: _Steps
    creates_only: bool
    obstacles: list[str]
    indexes: list[ConcurrentIndex]


def _in_order(steps: Sequence[_Steps]) -> tuple[str, ...]:
    return tuple(
        statement
        for part in ([step.first for step in steps], [step.main for step in steps], [step.last for step in steps])
        for statements in part
        for statement in statements
    )


async def _plan(
    connection: AsyncConnection[Any],
    schema: str,
    parts: Sequence[SchemaPart],
    auto_create: AutoCreate,
    store_schema: str,
    shared: Sequence[SchemaPart],
    *,
    from_nothing: bool,
) -> _Plan:
    own_functions = schema == store_schema
    try:
        async with connection.transaction(force_rollback=True):
            if not own_functions:
                shared, _ = await _with_extensions(connection, shared, from_nothing=from_nothing)
                await _execute(connection, [statement for part in shared for statement in part.statements])
            parts, extensions = await _with_extensions(connection, parts, from_nothing=from_nothing)
            await _execute(connection, [statement for part in parts for statement in part.statements])
            await connection.execute("set local search_path to pg_catalog")
            await _check_kinds(connection)
            [[quoted, quoted_store, oid, temporary]] = await (
                await connection.execute(
                    "select quote_ident(%(name)s), quote_ident(%(store)s),"
                    " (select oid from pg_namespace where nspname = %(name)s), pg_my_temp_schema()",
                    {"name": schema, "store": store_schema},
                )
            ).fetchall()
            functions = None if own_functions else quoted_store
            wanted = await take_snapshot(connection, temporary, move_to=quoted, functions_in=functions)
            references = await _describe_references(connection, schema, parts)
            missing = from_nothing or oid is None
            actual = Snapshot() if missing else await take_snapshot(connection, oid, move_to=quoted, like=wanted)
            is_ignored = any(TAG_INDEX in part.ignored_indexes for part in parts)
            lists = [] if missing or is_ignored else await indexes_with_lists(connection, oid, TAG_INDEX)
            timescale = await _timescale(connection, schema, parts, from_nothing=from_nothing)
            pairs = "select format_type(castsource, null), format_type(casttarget, null) from pg_cast"
            casts = frozenset(await (await connection.execute(pairs)).fetchall())
    except psycopg.errors.InsufficientPrivilege as error:
        raise SchemaMigrationError(
            f"comparing the schema needs the right to create temporary tables: {error}"
        ) from error

    _check_supported(schema, wanted, actual)
    actual, keeps_index = _with_same_tag_index(actual, wanted)
    lists = lists if keeps_index and auto_create is not AutoCreate.CREATE_ONLY else []
    wanted = _tolerate(
        _with_sources(wanted, parts, partial(rename_schema, schema=quoted, functions=functions), references),
        actual,
        parts,
        creates_only=auto_create is AutoCreate.CREATE_ONLY,
    )
    converts = False
    obstacles = {
        name: reasons
        for name, table in wanted.tables.items()
        if name in actual.tables and (reasons := list(_obstacles(actual.tables[name], table, casts)))
    }
    # Never the tables of the event store itself: events cannot be made again.
    may_replace = {name for name, table in wanted.tables.items() if table.source and auto_create is AutoCreate.ALL}
    replaced = obstacles.keys() & may_replace
    first, indexes = _set_apart(actual, wanted, parts, quoted, replaced)
    updates = _Changes(quoted, actual, first, replaced).steps()
    updates.last.extend(
        rename_schema(statement, quoted)
        for part in parts
        for name, statement in part.fills.items()
        if name not in actual.tables and name in wanted.tables
    )
    conversions, views = [], []
    for part in parts:
        if part.table is None or part.hypertable is None or timescale is None:
            continue
        column, options = part.hypertable
        is_new = part.table not in actual.tables or part.table in replaced
        if is_new or (part.table not in timescale.tables and auto_create is not AutoCreate.CREATE_ONLY):
            conversions += hypertables.convert(part.table, column, options, timescale.functions)
        added = [view for view in options.aggregates if is_new or view.name not in timescale.views]
        conversions += [hypertables.create_view(part.table, column, view, timescale.functions) for view in added]
        views += [rename_schema(hypertables.drop_view(view), quoted) for view in added]
        converts = converts or (bool(conversions) and not is_new)
    updates.last.extend(rename_schema(statement, quoted) for statement in conversions)
    for index in lists:
        updates.last.append(f"alter index {index} set (fastupdate = off)")
        updates.last.append(f"select gin_clean_pending_list({_literal(index)}::regclass)")
    if missing and (updates.main or updates.last):
        updates.main.insert(0, f"create schema if not exists {quoted}")
    updates.first[:0] = extensions
    rollbacks = _Changes(quoted, wanted, actual, replaced).steps()
    rollbacks.first[:0] = [*views, *(f"alter index {index} reset (fastupdate)" for index in lists)]
    return _Plan(
        updates=updates,
        rollbacks=rollbacks,
        creates_only=not (converts or lists)
        and all(actual.tables[name] == wanted.tables[name] for name in actual.tables)
        and all(wanted.functions.get(signature) == function for signature, function in actual.functions.items()),
        obstacles=[
            f"{schema}.{name}: {reason}"
            for name, reasons in obstacles.items()
            if name not in replaced
            for reason in reasons
        ],
        indexes=indexes,
    )


def _with_same_tag_index(actual: Snapshot, wanted: Snapshot) -> tuple[Snapshot, bool]:
    """Do not build the index of the tags again if only its setting differs, which can change in place.

    PostgreSQL cannot change it for all partitions together, so the index of the whole table may never have it.
    Returns whether the index can stay.
    """
    table, new = actual.tables.get("mt_events"), wanted.tables.get("mt_events")
    if table is None or new is None or table.partition_key != new.partition_key:
        return actual, False
    found, index = table.indexes.get(TAG_INDEX), new.indexes.get(TAG_INDEX)
    if found is None or index is None or not found.valid:
        return actual, False
    if found.definition.removesuffix(WITHOUT_LIST) != index.definition.removesuffix(WITHOUT_LIST):
        return actual, False
    same = replace(table, indexes={**table.indexes, TAG_INDEX: replace(found, definition=index.definition)})
    return replace(actual, tables={**actual.tables, "mt_events": same}), True


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _set_apart(
    actual: Snapshot, wanted: Snapshot, parts: Sequence[SchemaPart], schema: str, replaced: Collection[str]
) -> tuple[Snapshot, list[ConcurrentIndex]]:
    """Leave out the indexes that are to be built concurrently, and describe them."""
    names = frozenset[str]().union(*(part.concurrent_indexes for part in parts))
    tables, apart = dict(wanted.tables), []
    for key, table in wanted.tables.items():
        old = actual.tables.get(key)
        if old is None or key in replaced or old.partition_key != table.partition_key:
            continue  # Nobody uses the new table yet.
        afresh = _afresh(old, table)
        indexes = dict(table.indexes)
        for name in table.indexes.keys() & names:
            index, found = table.indexes[name], old.indexes.get(name)
            goes = found is not None and bool(found.columns & afresh)
            if found == index and not goes:
                continue
            split = tuple(table.partitions) if table.partition_key else None
            apart.append(ConcurrentIndex(schema, index.name, table.name, index.definition, split))
            if found is None or goes:
                del indexes[name]
            else:
                indexes[name] = found  # Dropping it here could wait for somebody who builds it, who waits for us.
        tables[key] = replace(table, indexes=indexes)
    return replace(wanted, tables=tables), sorted(apart, key=lambda index: index.full_name)


async def _check_kinds(connection: AsyncConnection[Any]) -> None:
    """Refuse what would be left out silently."""
    query = """
        select relname from pg_class where relnamespace = pg_my_temp_schema() and relkind in ('v', 'm', 'f')
        union all select typname from pg_type
        where typnamespace = pg_my_temp_schema() and typtype in ('e', 'd', 'r') order by 1
    """
    if found := [name for (name,) in await (await connection.execute(query)).fetchall()]:
        raise ConfigurationError(f"only tables, functions and sequences can be updated, not {', '.join(found)}")


@dataclass(frozen=True, slots=True)
class _Timescale:
    functions: str
    """The schema of the extension."""
    tables: Collection[str]
    views: Collection[str]


async def _timescale(
    connection: AsyncConnection[Any], schema: str, parts: Sequence[SchemaPart], *, from_nothing: bool
) -> _Timescale | None:
    if not any(part.hypertable for part in parts):
        return None
    query = (
        "select quote_ident(nspname) from pg_extension join pg_namespace n on n.oid = extnamespace where extname = %s"
    )
    [[functions]] = await (await connection.execute(query, (hypertables.EXTENSION,))).fetchall()
    tables, views = ((), ()) if from_nothing else await hypertables.existing(connection, schema)
    return _Timescale(functions, tables, views)


async def _with_extensions(
    connection: AsyncConnection[Any], parts: Sequence[SchemaPart], *, from_nothing: bool
) -> tuple[Sequence[SchemaPart], list[str]]:
    """Create the extensions that are missing. Returns the parts with the schemas of all, and what created them."""
    created = []
    for extension in sorted(
        frozenset[str]().union(
            *(part.extensions for part in parts), {hypertables.EXTENSION for part in parts if part.hypertable}
        )
    ):
        query = "select quote_ident(nspname) from pg_extension join pg_namespace n on n.oid = extnamespace"
        find = f"{query} where extname = %s"
        found = await (await connection.execute(find, (extension,))).fetchone()
        create = sql.SQL("create extension if not exists {}").format(sql.Identifier(extension)).as_string(connection)
        if found is None or from_nothing:
            created.append(create)
        if found is None:
            try:
                await connection.execute(sql.SQL(create))
            except psycopg.errors.InsufficientPrivilege as error:
                raise SchemaMigrationError(f"creating the extension {extension} needs more rights: {error}") from error
            except psycopg.Error as error:
                raise SchemaMigrationError(f"the extension {extension} cannot be created: {error}") from error
            found = await (await connection.execute(find, (extension,))).fetchone()
        assert found is not None  # noqa: S101
        [schema] = found
        prefix = extension_object(extension, "")
        parts = [
            replace(part, statements=tuple(statement.replace(prefix, f"{schema}.") for statement in part.statements))
            for part in parts
        ]
    return parts, created


async def apply(connection: AsyncConnection[Any], migration: Migration) -> None:
    """Change the database, in the current transaction."""
    if migration.obstacles:
        raise SchemaMigrationError(f"the schema cannot be updated: {'; '.join(migration.obstacles)}")
    if migration.updates:
        logger.info("Changing the schema, in %s statements", len(migration.updates))
        logger.debug("%s", migration.update_sql)
    try:
        async with connection.transaction():
            if migration.role is None or not migration.updates:
                await _execute(connection, migration.updates)
            else:
                before = await (await connection.execute("select current_user")).fetchone()
                await connection.execute(t"set local role {migration.role:i}")
                await _execute(connection, migration.updates)
                assert before is not None  # noqa: S101
                await connection.execute(t"set local role {before[0]:i}")
    except psycopg.OperationalError:
        raise
    except psycopg.DatabaseError as error:
        raise SchemaMigrationError(f"the schema could not be updated, and is unchanged: {error}") from error


async def bring_up_to_date(
    connection: AsyncConnection[Any],
    schema: str,
    parts: Sequence[SchemaPart],
    auto_create: AutoCreate,
    role: str | None,
) -> None:
    """Do what `auto_create` allows to give a store all it needs, in the current transaction.

    `schema` is that of the store, for all parts that do not name another one.

    That leaves out indexes that have to be built outside of one.
    """
    if auto_create is not AutoCreate.NONE:
        await lock_schema(connection)
        migration = await plan(connection, schema, parts, auto_create)
        await apply(connection, replace(migration, role=role))
        for index in migration.indexes:
            logger.warning(
                "The index %s is missing. store.storage.apply_all_configured_changes_to_database() builds it",
                index.full_name,
            )


async def lock_schema(connection: AsyncConnection[Any]) -> None:
    """Keep other processes, also .NET ones, from changing the schema until the transaction ends."""
    await connection.execute("select pg_advisory_xact_lock(%s)", (_APPLY_CHANGES_LOCK,))


async def lock_tenants(connection: AsyncConnection[Any], schema: str) -> None:
    """Keep other processes, also .NET ones, from adding tenants until the transaction ends.

    Take this before `lock_schema`, so that no two processes wait for each other.
    """
    await connection.execute("select pg_advisory_xact_lock(%s, %s)", (_ADD_TENANTS_LOCK, tenants_key(schema)))


def tenants_key(schema: str) -> int:
    """The FNV-1a hash of a schema's name, as the signed number that .NET makes of it."""
    key = 2166136261
    for byte in schema.lower().encode():
        key = (key ^ byte) * 16777619 % 2**32
    return key - 2**32 if key >= 2**31 else key


async def _execute(connection: AsyncConnection[Any], statements: Sequence[str]) -> None:
    if statements:
        # Not user input: made from checked names, and from what PostgreSQL says about the schema.
        await connection.execute(sql.SQL(_script(statements)))


def _check_supported(schema: str, wanted: Snapshot, actual: Snapshot) -> None:
    """Refuse to change what .NET made for features that PyMarten does not have. It would destroy them."""
    problems = []
    for name, table in actual.tables.items():
        # It can get other partitions, but only a store that knows of them may remove them.
        if table.partition_key and not wanted.tables[name].partition_key:
            hint = "partition_archived_streams" if table.partition_key == BY_ARCHIVED else "partition_by"
            if name in EVENT_TABLES and table.partition_key == BY_TENANT:
                hint = "partition_events_by_tenant"
            problems.append(f"{name} is partitioned by {table.partition_key}; use `{hint}`")
        extra = table.columns.keys() - wanted.tables[name].columns.keys()
        problems += [f"{name} {problem}" for column, problem in _NEVER_DROPPED.items() if column in extra]
    if problems:
        raise SchemaMismatchError(f"schema {schema!r} cannot be used as it is: {'; '.join(problems)}")


async def _describe_references(
    connection: AsyncConnection[Any], schema: str, parts: Sequence[SchemaPart]
) -> dict[str, dict[str, Constraint]]:
    """The foreign keys of each table, as PostgreSQL would describe them."""
    names = {
        name
        for part in parts
        for reference in part.references
        for name in (schema, reference.name, *reference.table, *reference.columns, *reference.linked)
    }
    if not names:
        return {}
    cursor = await connection.execute("select name, quote_ident(name) from unnest(%s::text[]) name", (list(names),))
    quoted: dict[str, str] = dict(await cursor.fetchall())

    def describe(reference: Reference) -> Constraint:
        target = ".".join(quoted[name] for name in (schema, *reference.table)[-2:])
        columns, linked = (", ".join(quoted[name] for name in names) for names in (reference.columns, reference.linked))
        definition = f"FOREIGN KEY ({columns}) REFERENCES {target}({linked}){reference.actions}"
        return Constraint(quoted[reference.name], "f", definition, frozenset(reference.columns))

    return {
        part.table: {reference.name: describe(reference) for reference in part.references}
        for part in parts
        if part.table is not None
    }


def _with_sources(
    wanted: Snapshot,
    parts: Sequence[SchemaPart],
    moved: Callable[[str], str],
    references: Mapping[str, Mapping[str, Constraint]],
) -> Snapshot:
    """Add what PostgreSQL does not know about the tables."""
    tables = dict(wanted.tables)
    for part in parts:
        for name, expression in part.archived.items():
            tables[name] = replace(tables[name], archived=moved(expression))
        for name in part.tenant_tables:
            tables[name] = replace(tables[name], partition_owner=PartitionOwner.TENANTS)
        if part.table is None:
            continue
        table = tables[part.table]
        refills = {name: moved(expression) for name, expression in part.refills.items()}
        tables[part.table] = replace(
            table,
            columns={name: replace(column, refill=refills.get(name)) for name, column in table.columns.items()},
            constraints={**table.constraints, **references.get(part.table, {})},
            source=tuple(map(moved, part.statements)),
            references=frozenset(references.get(part.table, ())),
            partition_owner=part.partition_owner,
        )
    return replace(wanted, tables=tables)


def _tolerate(wanted: Snapshot, actual: Snapshot, parts: Sequence[SchemaPart], *, creates_only: bool) -> Snapshot:
    """Accept the differences that do not matter, by wanting what is there."""
    ignored = frozenset[str]().union(*(part.ignored_indexes for part in parts))
    tables = {
        name: replace(table, indexes=_without(table.indexes, ignored))
        if name not in actual.tables
        else actual.tables[name]
        if creates_only
        else _tolerate_in(table, actual.tables[name], ignored)
        for name, table in wanted.tables.items()
    }
    functions = {
        signature: actual.functions[signature]
        if signature in actual.functions and (creates_only or function.same_as(actual.functions[signature]))
        else function
        for signature, function in wanted.functions.items()
    }
    if creates_only:
        # An older version of a function is one that exists.
        names = {function.name for function in actual.functions.values()}
        functions = {key: function for key, function in functions.items() if function.name not in names}
        functions |= actual.functions
    return replace(wanted, tables=tables, functions=functions)


def _tolerate_in(wanted: Table, actual: Table, ignored: frozenset[str]) -> Table:
    def tolerate(name: str, column: Column) -> Column:
        found = actual.columns.get(name)
        if found is None:
            return column
        if found.generated != column.generated:
            # Whoever made the database compute this column had a reason.
            return column if column.generated else found
        # As in .NET, defaults and whether a column can be null are not compared, nor are wider versions made narrower.
        wider = name == _VERSION and (found.type, column.type) == ("bigint", "integer")
        return found if wider or found.type == column.type else column

    partitions = wanted.partitions
    if actual.partition_key is not None and wanted.partition_owner is not PartitionOwner.STORE:
        added: Mapping[str, str] = {}
        if wanted.partition_owner is PartitionOwner.CLOCK:
            added = wanted.partitions
        elif wanted.partition_owner is PartitionOwner.TENANTS:
            added = dict(_missing_tenants(wanted.partitions, actual.partitions))
        partitions = {**actual.partitions, **added}
    return replace(
        wanted,
        name=actual.name,
        partitions=partitions,
        parameters={**actual.parameters, **wanted.parameters},
        columns={name: tolerate(name, column) for name, column in wanted.columns.items()},
        constraints={
            **{name: constraint for name, constraint in actual.constraints.items() if constraint.kind in "cx"},
            **wanted.constraints,
        },
        indexes={
            **_without(wanted.indexes, ignored),
            **{name: index for name, index in actual.indexes.items() if name in ignored},
        },
    )


def _without[T](indexes: Mapping[str, T], ignored: frozenset[str]) -> dict[str, T]:
    return {name: index for name, index in indexes.items() if name not in ignored}


def _missing_tenants(wanted: Mapping[str, str], actual: Mapping[str, str]) -> Iterator[tuple[str, str]]:
    """The partitions that lack tenants. They can have more: a tenant that is gone may have shared its partition."""
    for name, bound in wanted.items():
        found = listed_values(actual.get(name, ""))
        if missing := [tenant for tenant in listed_values(bound) if tenant not in found]:
            values = ", ".join(f"'{tenant.replace("'", "''")}'" for tenant in (*found, *missing))
            yield name, f"FOR VALUES IN ({values})"


def _obstacles(actual: Table, wanted: Table, casts: frozenset[tuple[str, str]]) -> list[str]:
    """Why a table cannot be altered."""
    reasons = []
    for name, column in wanted.columns.items():
        found = actual.columns.get(name)
        if found is None:
            has_value = column.default or column.generated or column.identity or column.refill
            if column.required and not has_value:
                reasons.append(f"existing rows have no value for the new column {name}")
        elif (
            not _starts_afresh(name, found, column)
            and found.base_type != column.base_type
            and not (found.is_text or column.is_text or (found.base_type, column.base_type) in casts)
        ):
            reasons.append(f"{name} cannot change from {found.type} to {column.type}")
    return reasons


def _starts_afresh(name: str, old: Column, new: Column) -> bool:
    """Whether a changed column is added again, because the old values are of no use."""
    if old.generated != new.generated:
        return True
    if old.type == new.type:
        return False
    is_version = name == _VERSION and "uuid" in (old.type, new.type)
    return is_version or bool(old.refill or new.refill)


def _afresh(old: Table, new: Table) -> set[str]:
    return {
        name
        for name, found in old.columns.items()
        if (wanted := new.columns.get(name)) and _starts_afresh(name, found, wanted)
    }


class _Changes:
    """The statements that turn one snapshot into another."""

    def __init__(self, schema: str, old: Snapshot, new: Snapshot, replaced: set[str]) -> None:
        self._schema = schema
        self._old = old
        self._new = new
        self._replaced = replaced
        kept = [name for name in old.tables if name in new.tables and name not in replaced]
        self._rebuilt = [name for name in kept if old.tables[name].partition_key != new.tables[name].partition_key]
        """These keep their rows, but have to be created again."""
        self._altered = [name for name in kept if name not in self._rebuilt]
        self._afresh = {name: _afresh(old.tables[name], new.tables[name]) for name in self._altered}
        self._split_again = {
            f"REFERENCES {self._table(new.tables[name])}("
            for name in self._altered
            if old.tables[name].partitions.items() - new.tables[name].partitions.items()
            or ("DEFAULT" in old.tables[name].partitions.values() and self._made(name))
        }
        """The start of references to tables that lose partitions, which PostgreSQL does not allow meanwhile."""

    def _made(self, name: str) -> dict[str, str]:
        """The partitions that a table does not have yet, or that get other rows."""
        old = self._old.tables[name].partitions
        return {part: bound for part, bound in self._new.tables[name].partitions.items() if old.get(part) != bound}

    def steps(self) -> _Steps:
        same = {*self._altered, *self._rebuilt}
        gone = [name for name in self._old.tables if name not in same]
        made = [name for name in self._new.tables if name not in same]
        altered = {name: self._alter(name) for name in self._altered}
        moving = {*self._rebuilt, *(name for name, statements in altered.items() if statements)}
        """The tables whose rows may be read or written, which a policy would not allow."""
        # In an order that never leaves anything without what it depends on.
        first = [
            *(statement for name in same for statement in self._lift_policy(name, name in moving)),
            *self._drop_foreign_keys(),
        ]
        main = [
            *self._write_functions(late=False),
            *(
                f"create sequence {self._schema}.{name}" + (f" start {start}" if start != 1 else "")
                for key, (name, start) in self._new.sequences.items()
                if key not in self._old.sequences
            ),
            *(f"drop table {self._table(self._old.tables[name])}" for name in reversed(gone)),
            *(statement for name in made for statement in self._create(self._new.tables[name])),
            *(statement for statements in altered.values() for statement in statements),
            *(statement for name in self._rebuilt for statement in self._rebuild(name)),
            *self._write_functions(late=True),
            *(
                f"drop function {signature}"
                for signature in self._old.functions
                if signature not in self._new.functions
            ),
            *(
                f"drop sequence {self._schema}.{name}"
                for key, (name, _) in self._old.sequences.items()
                if key not in self._new.sequences
            ),
        ]
        last = [
            *self._add_foreign_keys(made),
            *(statement for name in same for statement in self._restore_policy(name, name in moving)),
        ]
        return _Steps(first, main, last)

    def _lift_policy(self, name: str, moving: bool) -> list[str]:
        """Let the owner of a table see all rows, and drop a policy that changes."""
        old, new = self._old.tables[name], self._new.tables[name]
        alter = f"alter table {self._table(old)}"
        if old.policy is None:
            return []
        if (old.policy, old.is_forced) == (new.policy, new.is_forced):
            return [f"{alter} no force row level security"] if moving and old.is_forced else []
        return [
            f"drop policy {POLICY} on {self._table(old)}",
            f"{alter} no force row level security",
            f"{alter} disable row level security",
        ]

    def _restore_policy(self, name: str, moving: bool) -> list[str]:
        old, new = self._old.tables[name], self._new.tables[name]
        if name not in self._rebuilt and (old.policy, old.is_forced) == (new.policy, new.is_forced):
            return [f"alter table {self._table(new)} force row level security"] if moving and new.is_forced else []
        return self._create_policy(new)

    def _create_policy(self, table: Table) -> list[str]:
        if table.policy is None:
            return []
        alter = f"alter table {self._table(table)}"
        return [
            *([f"{alter} enable row level security", f"{alter} force row level security"] if table.is_forced else []),
            f"create policy {POLICY} on {self._table(table)} {table.policy}",
        ]

    def _table(self, table: Table) -> str:
        return f"{self._schema}.{table.name}"

    def _keeps(self, name: str, key: str, constraint: Constraint) -> bool:
        """Whether a constraint of an altered table can stay as it is."""
        return (
            self._old.tables[name].constraints.get(key) == self._new.tables[name].constraints.get(key)
            and not constraint.columns & self._afresh[name]
            and not (constraint.kind == "f" and any(target in constraint.definition for target in self._split_again))
        )

    def _drop_foreign_keys(self) -> list[str]:
        return [
            f"alter table {self._table(table)} drop constraint {constraint.name}"
            for name, table in self._old.tables.items()
            for key, constraint in table.constraints.items()
            if constraint.kind == "f" and not (name in self._altered and self._keeps(name, key, constraint))
        ]

    def _add_foreign_keys(self, made: list[str]) -> list[str]:
        return [
            f"alter table {self._table(table)} add constraint {constraint.name} {constraint.definition}"
            for name, table in self._new.tables.items()
            for key, constraint in table.constraints.items()
            if not (name in made and table.source and key not in table.references)
            if constraint.kind == "f" and not (name in self._altered and self._keeps(name, key, constraint))
        ]

    def _write_functions(self, *, late: bool) -> list[str]:
        statements = []
        names = [table.name for table in self._new.tables.values()]
        names += [name for name, _ in self._new.sequences.values()]
        for signature, function in self._new.functions.items():
            old = self._old.functions.get(signature)
            # PostgreSQL looks for what a function in SQL uses when it is created. Tables can need the others.
            uses = "LANGUAGE sql" in function.definition and any(
                f"{self._schema}.{name}" in function.definition for name in names
            )
            if old == function or uses is not late:
                continue
            if old and old.interface != function.interface:
                statements.append(f"drop function {signature}")
            statements.append(function.definition)
        return statements

    def _create(self, table: Table) -> list[str]:
        if table.source:
            return list(table.source)
        return [*self._create_bare(table), *self._create_policy(table)]

    def _create_bare(self, table: Table) -> list[str]:
        constraints = [
            f"constraint {constraint.name} {constraint.definition}"
            for constraint in table.constraints.values()
            if constraint.kind != "f"
        ]
        body = ", ".join([*(column.definition for column in table.columns.values()), *constraints])
        split = f" partition by {table.partition_key}" if table.partition_key else ""
        settings = f" with ({written(table.parameters)})" if table.parameters and not split else ""
        return [
            f"create table {self._table(table)} ({body}){split}{settings}",
            *(
                f"create table {self._schema}.{name} partition of {self._table(table)} {bound}"
                for name, bound in table.partitions.items()
            ),
            *(index.definition for index in table.indexes.values()),
        ]

    def _rebuild(self, name: str) -> list[str]:
        """Move all rows to a new table."""
        old, new = self._old.tables[name], self._new.tables[name]
        before = f"{self._schema}.{_BEFORE}"
        columns, values = [], []
        for key, column in new.columns.items():
            if key == "is_archived" and new.archived:
                columns.append(column.name)
                values.append(new.archived)
            elif key not in old.columns and column.refill:
                columns.append(column.name)
                values.append(column.refill)
            elif key in old.columns and not column.generated:
                columns.append(column.name)
                fallback = column.required and column.default
                values.append(f"coalesce({column.name}, {column.default})" if fallback else column.name)
        return [
            f"alter table {self._table(old)} rename to {_BEFORE}",
            # Their names are needed again.
            *(f"drop index {self._schema}.{index.name}" for index in old.indexes.values()),
            *(
                f"alter table {before} drop constraint {constraint.name}"
                for constraint in old.constraints.values()
                if constraint.kind != "f"
            ),
            *(f"alter table {self._schema}.{part} rename to {_BEFORE}_{i}" for i, part in enumerate(old.partitions)),
            *self._create_bare(new),
            f"insert into {self._table(new)} ({', '.join(columns)}) select {', '.join(values)} from {before} old",
            f"drop table {before}",
        ]

    def _repartition(self, name: str) -> list[str]:
        """Give a table other partitions. Only the rows of those that change, and of the default one, move."""
        old, new, made = self._old.tables[name], self._new.tables[name], self._made(name)
        gone = {part: bound for part, bound in old.partitions.items() if new.partitions.get(part) != bound}
        table, columns = self._table(new), ", ".join(c.name for c in new.columns.values() if not c.generated)
        wider = {}
        if "DEFAULT" not in old.partitions.values():
            # Without rows for others somewhere else, partitions of lists can stay if they only get more values.
            wider = {
                part: bound
                for part, bound in made.items()
                if " IN " in bound and {*listed_values(bound)} > {*listed_values(gone.get(part, ""))} > set()
            }
        elif made:
            # It can have rows that belong into the new ones.
            default = {part: bound for part, bound in new.partitions.items() if bound == "DEFAULT"}
            gone |= {part: bound for part, bound in default.items() if part in old.partitions}
            made |= default
        before = {part: f"{_BEFORE}_{i}" for i, part in enumerate(part for part in gone if part not in wider)}
        return [
            *(f"alter table {table} detach partition {self._schema}.{part}" for part in gone),
            *(f"alter table {table} attach partition {self._schema}.{part} {bound}" for part, bound in wider.items()),
            *(f"alter table {self._schema}.{part} rename to {moved}" for part, moved in before.items()),
            *(
                f"create table {self._schema}.{part} partition of {table} {bound}"
                for part, bound in made.items()
                if part not in wider
            ),
            *(
                f"insert into {table} ({columns}) select {columns} from {self._schema}.{moved}"
                for moved in before.values()
            ),
            *(f"drop table {self._schema}.{moved}" for moved in before.values()),
        ]

    def _alter(self, name: str) -> list[str]:
        old, new, afresh = self._old.tables[name], self._new.tables[name], self._afresh[name]
        alter = f"alter table {self._table(new)}"
        kept = {
            key for key, index in old.indexes.items() if new.indexes.get(key) == index and not index.columns & afresh
        }
        statements = [
            f"drop index {self._schema}.{index.name}" for key, index in old.indexes.items() if key not in kept
        ]

        old_key, new_key = old.primary_key, new.primary_key
        renamed = (
            old_key
            and new_key
            and old_key.name != new_key.name
            and old_key.definition == new_key.definition
            and not old_key.columns & afresh
        )
        own = [
            {key: constraint for key, constraint in table.constraints.items() if constraint.kind != "f"}
            for table in (old, new)
        ]
        for key, constraint in own[0].items():
            if not self._keeps(name, key, constraint) and not (renamed and constraint is old_key):
                statements.append(f"{alter} drop constraint {constraint.name}")

        for key, column in new.columns.items():
            found = old.columns.get(key)
            if found and key in afresh:
                statements.append(f"{alter} drop column {column.name}")
            if found is None or key in afresh:
                # Rows that exist only get their value after that.
                is_late = column.required and column.refill is not None
                first = replace(column, required=False) if is_late else column
                statements.append(f"{alter} add column {first.definition}")
                if column.refill:
                    statements.append(f"update {self._table(new)} set {column.name} = {column.refill}")
                if is_late:
                    statements.append(f"{alter} alter column {column.name} set not null")
            elif found.type != column.type:
                statements += self._change_type(alter, found, column)

        if renamed and old_key and new_key:
            statements.append(f"{alter} rename constraint {old_key.name} to {new_key.name}")
        for key, constraint in own[1].items():
            if not self._keeps(name, key, constraint) and not (renamed and constraint is new_key):
                statements.append(f"{alter} add constraint {constraint.name} {constraint.definition}")
        statements += [index.definition for key, index in new.indexes.items() if key not in kept]
        statements += [
            f"{alter} drop column {column.name}" for key, column in old.columns.items() if key not in new.columns
        ]
        changed = {key: value for key, value in new.parameters.items() if old.parameters.get(key) != value}
        if changed:
            statements.append(f"{alter} set ({written(changed)})")
        if gone := old.parameters.keys() - new.parameters.keys():
            statements.append(f"{alter} reset ({', '.join(sorted(gone))})")
        return statements + self._repartition(name)

    @staticmethod
    def _change_type(alter: str, old: Column, new: Column) -> list[str]:
        column = f"{alter} alter column {new.name}"
        # Without its length: an explicit cast to a shorter type would cut values off instead of failing.
        cast = f" using {new.name}::{new.base_type}" if new.base_type != old.base_type else ""
        statements = [f"{column} type {new.type}{cast}"]
        if old.default:
            # It may not have a value of the new type.
            statements.insert(0, f"{column} drop default")
        if new.default:
            statements.append(f"{column} set default {new.default}")
        return statements
