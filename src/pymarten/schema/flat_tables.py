"""Creates and checks the tables of flat table projections."""

from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import sqlalchemy as sa
from psycopg import AsyncConnection, sql
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex, CreateTable

from pymarten.errors import SchemaMismatchError
from pymarten.options import AutoCreate, StoreOptions
from pymarten.partitioning import Hypertable, PartitionOwner, TenantTable
from pymarten.schema.creation import table_exists
from pymarten.schema.migration import SchemaPart, bring_up_to_date, extension_object
from pymarten.schema.snapshot import TEMPORARY
from pymarten.schema.tenants import tenant_bounds

_COLUMNS = """
select a.attname, coalesce(a.attnum = any(i.indkey), false)
from pg_attribute a join pg_class c on c.oid = a.attrelid join pg_namespace n on n.oid = c.relnamespace
    left join pg_index i on i.indrelid = c.oid and i.indisprimary
where n.nspname = %s and c.relname = %s and c.relkind in ('r', 'p') and a.attnum > 0 and not a.attisdropped
"""


class Vector(sa.types.UserDefinedType[Any]):
    """The type of a column with vectors."""

    cache_ok = True

    def __init__(self, dimensions: int) -> None:
        self.dimensions = dimensions

    def get_col_spec(self, **_: object) -> str:
        return f"{extension_object('vector', 'vector')}({self.dimensions:d})"


def tenant_table(found: TenantTable, tenants: Mapping[str, str]) -> SchemaPart:
    """A table with a partition for each of these tenants."""
    table = found.table.to_metadata(sa.MetaData())
    table.dialect_options["postgresql"]["partition_by"] = "LIST (tenant_id)"
    part = flat_table(table)
    own = [
        f'create table {TEMPORARY}."{table.name}_{name}" partition of {TEMPORARY}."{table.name}" {bound}'
        for name, bound in tenant_bounds(tenants).items()
    ]
    return replace(part, statements=(*part.statements, *own), partition_owner=PartitionOwner.TENANTS)


def flat_table(table: sa.Table, hypertable: Hypertable | None = None) -> SchemaPart:
    schema, table = table.schema, table.to_metadata(sa.MetaData(), schema=TEMPORARY)
    if table.primary_key.name is None:
        # The name that .NET would give it, and uses.
        table.primary_key.name = f"pkey_{table.name}_{'_'.join(column.name for column in table.primary_key)}"
    # With the usual parameters, it would double percent signs, which psycopg leaves alone here.
    dialect = postgresql.dialect(paramstyle="named")  # type: ignore[no-untyped-call]
    indexes = sorted(table.indexes, key=lambda index: str(index.name))
    statements: list[sa.DDLElement] = [CreateTable(table), *map(CreateIndex, indexes)]
    return SchemaPart(
        tuple(str(statement.compile(dialect=dialect)) for statement in statements),
        schema=schema,
        table=table.name,
        hypertable=(hypertable.field, hypertable) if hypertable else None,
        extensions=frozenset({"vector"} if any(isinstance(column.type, Vector) for column in table.columns) else ()),
    )


async def open_flat_table(
    connection: AsyncConnection[Any], table: sa.Table, options: StoreOptions, hypertable: Hypertable | None = None
) -> None:
    """Find the table, create or update it if the options allow, and check that it has the columns it should."""
    schema = table.schema or options.schema
    if options.auto_create is not AutoCreate.CREATE_ONLY or not await table_exists(connection, schema, table.name):
        await bring_up_to_date(
            connection, options.schema, [flat_table(table, hypertable)], options.auto_create, options.schema_role
        )
    found = dict(await (await connection.execute(sql.SQL(_COLUMNS), (schema, table.name))).fetchall())
    if not found:
        raise SchemaMismatchError(
            f"schema {schema!r} has no table {table.name}; create it, or let PyMarten do so with"
            " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )
    # Which events can add rows depends on what all the columns are.
    expected = {column.name: column.primary_key for column in table.columns}
    if problems := [
        *(f"it has no column {name}" for name in expected if name not in found),
        *(f"its column {name} is not in the projection" for name in found if name not in expected),
        *(
            f"{name} is {'' if found[name] else 'not '}its primary key"
            for name in expected
            if name in found and found[name] != expected[name]
        ),
    ]:
        raise SchemaMismatchError(f"{schema}.{table.name} does not fit its projection: {'; '.join(problems)}")
