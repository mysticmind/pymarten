"""Creates and checks the tables that map natural keys to streams."""

from typing import Any

from psycopg import AsyncConnection

from pymarten.errors import SchemaMismatchError
from pymarten.naming import shorten
from pymarten.options import AutoCreate, StoreOptions, StreamIdentity, TenancyStyle
from pymarten.schema.creation import table_exists
from pymarten.schema.migration import Reference, SchemaPart, bring_up_to_date
from pymarten.schema.snapshot import TEMPORARY


def stream_column(options: StoreOptions) -> str:
    return "stream_id" if options.stream_identity is StreamIdentity.GUID else "stream_key"


def key_table(name: str, column_type: str, options: StoreOptions) -> SchemaPart:
    """The table and its index, equivalent to those of .NET Marten."""
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    stream = stream_column(options)
    tenant, by_tenant = (("tenant_id",), "_tenant") if conjoined else ((), "")
    key = ("natural_key_value", *tenant)
    columns = [
        f"natural_key_value {column_type} not null",
        f"{stream} {'uuid' if options.stream_identity is StreamIdentity.GUID else 'varchar(250)'} not null",
        *(["tenant_id varchar not null default '*DEFAULT*'"] if conjoined else []),
        "is_archived boolean default false",
        f'constraint "{shorten("_".join(("pkey", name, *key)))}" primary key ({", ".join(key)})',
    ]
    return SchemaPart(
        (
            f'create table {TEMPORARY}."{name}" ({", ".join(columns)})',
            f'create index "{shorten(f"idx_{name}_{stream}")}" on {TEMPORARY}."{name}" ({stream})',
        ),
        table=name,
        references=(
            Reference(
                shorten(f"fk_{name}_stream{by_tenant}"),
                (stream, *tenant),
                ("mt_streams",),
                ("id", *tenant),
                " ON DELETE CASCADE",
            ),
        ),
    )


async def open_key_table(connection: AsyncConnection[Any], name: str, column_type: str, options: StoreOptions) -> None:
    """Find the table, or create or update it if the options allow."""
    if options.auto_create is not AutoCreate.CREATE_ONLY or not await table_exists(connection, options.schema, name):
        await bring_up_to_date(connection, options.schema, [key_table(name, column_type, options)], options.auto_create)
    if not await table_exists(connection, options.schema, name):
        raise SchemaMismatchError(
            f"schema {options.schema!r} has no table {name}; create it, or let PyMarten do so with"
            " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )
