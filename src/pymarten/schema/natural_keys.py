"""Creates and checks the tables that map natural keys to streams."""

from typing import Any

from psycopg import AsyncConnection

from pymarten.errors import SchemaMismatchError
from pymarten.naming import shorten
from pymarten.options import AutoCreate, StoreOptions, StreamIdentity, TenancyStyle
from pymarten.schema.creation import table_exists
from pymarten.schema.migration import Reference, SchemaPart, bring_up_to_date
from pymarten.schema.partitions import by_archived
from pymarten.schema.snapshot import TEMPORARY


def stream_column(options: StoreOptions) -> str:
    return "stream_id" if options.stream_identity is StreamIdentity.GUID else "stream_key"


def key_table(name: str, column_type: str, options: StoreOptions) -> SchemaPart:
    """The table and its index, equivalent to those of .NET Marten."""
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    stream = stream_column(options)
    tenant, by_tenant = (("tenant_id",), "_tenant") if conjoined else ((), "")
    key = ("natural_key_value", *tenant)
    partitioned = options.partition_archived_streams
    archived, by_flag = (("is_archived",), "_is_archived") if partitioned else ((), "")
    own = " and s.tenant_id = old.tenant_id" if conjoined else ""
    full_key = (*key, *archived)
    columns = [
        f"natural_key_value {column_type} not null",
        f"{stream} {'uuid' if options.stream_identity is StreamIdentity.GUID else 'varchar(250)'} not null",
        *(["tenant_id varchar not null default '*DEFAULT*'"] if conjoined else []),
        f"is_archived boolean {'not null ' if partitioned else ''}default false",
        f'constraint "{shorten("_".join(("pkey", name, *full_key)))}" primary key ({", ".join(full_key)})',
    ]
    body = ", ".join(columns)
    create = by_archived(TEMPORARY, name, body) if partitioned else (f'create table {TEMPORARY}."{name}" ({body})',)
    return SchemaPart(
        (
            *create,
            f'create index "{shorten(f"idx_{name}_{stream}")}" on {TEMPORARY}."{name}" ({stream})',
        ),
        schema=options.schema_of_events,
        table=name,
        # Without partitions, this column is not kept up to date.
        archived={name: f"(select s.is_archived from {TEMPORARY}.mt_streams s where s.id = old.{stream}{own})"},  # noqa: S608
        references=(
            Reference(
                shorten(f"fk_{name}_stream{by_tenant}{by_flag}"),
                (stream, *tenant, *archived),
                ("mt_streams",),
                ("id", *tenant, *archived),
                " ON DELETE CASCADE",
            ),
        ),
    )


async def open_key_table(connection: AsyncConnection[Any], name: str, column_type: str, options: StoreOptions) -> None:
    """Find the table, or create or update it if the options allow."""
    if options.auto_create is not AutoCreate.CREATE_ONLY or not await table_exists(
        connection, options.schema_of_events, name
    ):
        await bring_up_to_date(
            connection,
            options.schema,
            [key_table(name, column_type, options)],
            options.auto_create,
            options.schema_role,
        )
    if not await table_exists(connection, options.schema_of_events, name):
        raise SchemaMismatchError(
            f"schema {options.schema_of_events!r} has no table {name}; create it, or let PyMarten do so with"
            " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )
