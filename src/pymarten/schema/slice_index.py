"""Creates and checks the tables that say which documents each event went to."""

from typing import Any

from psycopg import AsyncConnection

from pymarten.errors import SchemaMismatchError
from pymarten.naming import shorten
from pymarten.options import AutoCreate, StoreOptions
from pymarten.schema.creation import table_exists
from pymarten.schema.migration import SchemaPart, bring_up_to_date
from pymarten.schema.snapshot import TEMPORARY


def slice_index_table(name: str, id_type: str, options: StoreOptions) -> SchemaPart:
    """The table and its index, equivalent to those of .NET Marten."""
    columns = [
        "tenant_id varchar not null",
        f"identity {id_type} not null",
        "seq_id bigint not null",
        f'constraint "{shorten(f"pk_{name}")}" primary key (tenant_id, identity, seq_id)',
    ]
    return SchemaPart(
        (
            f'create table {TEMPORARY}."{name}" ({", ".join(columns)})',
            f'create index "{shorten(f"idx_{name}_seq_id")}" on {TEMPORARY}."{name}" (seq_id)',
        ),
        schema=options.schema_of_events,
        table=name,
    )


async def open_slice_index(connection: AsyncConnection[Any], name: str, id_type: str, options: StoreOptions) -> None:
    """Find the table, or create or update it if the options allow."""
    if options.auto_create is not AutoCreate.CREATE_ONLY or not await table_exists(
        connection, options.schema_of_events, name
    ):
        await bring_up_to_date(
            connection,
            options.schema,
            [slice_index_table(name, id_type, options)],
            options.auto_create,
            options.schema_role,
        )
    if not await table_exists(connection, options.schema_of_events, name):
        raise SchemaMismatchError(
            f"schema {options.schema_of_events!r} has no table {name}; create it, or let PyMarten do so with"
            " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )
