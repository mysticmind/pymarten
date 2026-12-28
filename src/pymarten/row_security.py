"""Row level security, with which PostgreSQL itself keeps the documents of tenants apart."""

import re
from collections.abc import Collection
from typing import Any

from psycopg import AsyncConnection, sql

from pymarten.errors import ConfigurationError

TENANT_SETTING = "app.tenant_id"
"""The setting of PostgreSQL that .NET uses too, unless told otherwise."""

POLICY = "marten_tenant_isolation"

type Access = tuple[tuple[str, str], ...]
"""Settings of PostgreSQL that decide which rows can be seen."""


def tenant_setting(given: bool | str) -> str | None:
    """The name of the setting that `row_level_security` stands for."""
    name = {True: TENANT_SETTING, False: None}[given] if isinstance(given, bool) else given
    if name is not None and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", name):
        raise ConfigurationError(f"{name!r} is not the name of a setting, such as {TENANT_SETTING!r}")
    return name


def access_of(settings: Collection[str], tenants: tuple[str, ...] | None) -> Access:
    """What to set for some tenants, or for all. There is nothing to do without `settings`."""
    if not settings:
        return ()
    if tenants is not None and len(tenants) == 1:
        return (("row_security", "on"), *((name, tenants[0]) for name in sorted(settings)))
    # A policy can only let one tenant through. Like this, PostgreSQL refuses instead of leaving out the others.
    return (("row_security", "off"),)


async def apply_access(connection: AsyncConnection[Any], access: Access) -> None:
    """Set this until the transaction ends."""
    if access:
        calls = ", ".join(["set_config(%s, %s, true)"] * len(access))
        await connection.execute(sql.SQL(f"select {calls}"), [text for pair in access for text in pair])


async def current_settings(connection: AsyncConnection[Any], settings: Collection[str]) -> Access:
    """What to set after work for another tenant in somebody else's transaction."""
    if not settings:
        return ()
    query = "select name, coalesce(current_setting(name, true), '') from unnest(%s::text[]) name"
    return tuple(await (await connection.execute(query, (["row_security", *settings],))).fetchall())


async def settings_in_use(connection: AsyncConnection[Any], schemas: Collection[str]) -> list[str]:
    """The settings that the policies of tables look at, whoever made these."""
    query = r"""
        select distinct substring(pg_get_expr(p.polqual, p.polrelid) from $$current_setting\('([^']+)'$$)
        from pg_policy p join pg_class c on c.oid = p.polrelid join pg_namespace n on n.oid = c.relnamespace
        where n.nspname = any(%s) and p.polname = %s
    """
    rows = await (await connection.execute(query, (list(schemas), POLICY))).fetchall()
    return [name for (name,) in rows if name]


async def is_restricted(connection: AsyncConnection[Any], table: sql.Identifier) -> bool:
    """Whether policies apply to the current user. They never do to a superuser."""
    cursor = await connection.execute("select row_security_active(%s::regclass)", (table.as_string(connection),))
    return await cursor.fetchone() == (True,)


def policy_statements(table: str, setting: str) -> list[str]:
    """What .NET does to a table."""
    own = f"(tenant_id = (select current_setting('{setting}')))"
    return [
        f"alter table {table} enable row level security",
        f"alter table {table} force row level security",
        f"create policy {POLICY} on {table} using {own} with check {own}",
    ]
