"""Keeps archived streams in partitions of their own. All of it is as .NET Marten makes it.

PostgreSQL wants the column that decides about the partition in every key. So the id of an archived stream would be free
again, which is why a separate table can remember all ids.
"""

import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from functools import partial

from pymarten.events.tags import TagType
from pymarten.options import StoreOptions, StreamIdentity, TagStorage, TenancyStyle

IDENTITIES = "mt_streams_identity"
BY_ARCHIVED = "LIST (is_archived)"
"""How PostgreSQL describes the key of the partitions."""

_METADATA = {"correlation_id", "causation_id", "headers", "user_name"}
_TABLE = re.compile(
    r"CREATE TABLE IF NOT EXISTS public\.(mt_streams|mt_events) \(([^;]*?)\n"
    r"CONSTRAINT (\w+) PRIMARY KEY \(([^)]*)\)\n\);"
)
_COLUMN = re.compile(r"^ {4}(\w+) ", re.MULTILINE)


def listed_values(bound: str) -> list[str]:
    """The values in a partition of a list, as PostgreSQL describes it."""
    return [value.replace("''", "'") for value in re.findall(r"'((?:[^']|'')*)'", bound)]


def create_partitioned(schema: str, table: str, body: str, key: str, partitions: Mapping[str, str]) -> tuple[str, ...]:
    """The statements that create a table with partitions, which are given by the ends of their names."""
    parent = f'{schema}."{table}"'
    own = [
        f'CREATE TABLE {schema}."{table}_{name}" PARTITION OF {parent} {bound}' for name, bound in partitions.items()
    ]
    return (f"CREATE TABLE {parent} ({body}) PARTITION BY {key}", *own)


def by_archived(schema: str, table: str, body: str) -> tuple[str, ...]:
    """The statements that create a table whose archived rows have a partition of their own."""
    return create_partitioned(
        schema, table, body, BY_ARCHIVED, {"archived": "FOR VALUES IN (true)", "default": "DEFAULT"}
    )


def with_partitions(script: str, options: StoreOptions, tags: Iterable[TagType], key_tables: Iterable[str]) -> str:
    """The script that creates an event store, with partitions. It has its tags already.

    `key_tables` are those of natural keys. Archiving has to move their rows as well.
    """
    columns: dict[str, list[str]] = {}
    # The columns for metadata are always there, but .NET only moves what it uses.
    left_out = {"is_archived"} if options.event_metadata else {"is_archived", *_METADATA}

    def split(found: re.Match[str]) -> str:
        table, body, key, names = found.groups()
        columns[table] = [name for name in _COLUMN.findall(body) if name not in left_out]
        body = _replace(body, r"(is_archived +bool +)NULL", r"\1NOT NULL")
        body += f"\nCONSTRAINT {key}_is_archived PRIMARY KEY ({names}, is_archived)"
        return ";\n".join([*by_archived("public", table, body), ""])

    script = _TABLE.sub(split, script)
    script = _replace(
        script,
        r"(CONSTRAINT fkey_mt_events_\w+) FOREIGN KEY\(([^)]*)\)",
        r"\1_is_archived FOREIGN KEY(\2, is_archived)",
    )
    script = _replace(script, r"(REFERENCES public\.mt_streams\([^)]*)\)", r"\1, is_archived)")
    script = _replace(script, r"(pk_mt_events_stream_and_version ON [^(]*\([^)]*)\)", r"\1, is_archived)")
    tag_tables = [] if options.tag_storage is TagStorage.HSTORE else [tag.table for tag in tags]
    for name, archives in (("mt_archive_stream", True), ("mt_unarchive_stream", False)):
        body = _move(columns, tag_tables, list(key_tables), options, archives=archives)
        pattern = rf"(FUNCTION public\.{name}\([^$]*\$function\$)[^$]*(\$function\$)"
        script = _replace(script, pattern, partial(_with_body, body))
    return script


def _with_body(body: str, found: re.Match[str]) -> str:
    return f"{found[1]}\nBEGIN\n{body}\nEND;\n{found[2]}"


def with_strict_ids(script: str, options: StoreOptions) -> str:
    """The same for a store that remembers the ids of all streams."""
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    names, values = ("tenant_id, id", "tenantid, stream") if conjoined else ("id", "stream")
    script = _replace(
        script,
        r"(insert into public\.mt_streams \(id, type, version, timestamp, tenant_id\) [^;]*;)",
        rf"\1\n\t\tinsert into public.{IDENTITIES} ({names}) values ({values});",
    )
    tenant = "tenant_id varchar NOT NULL DEFAULT '*DEFAULT*', " if conjoined else ""
    key = f"CONSTRAINT pkey_{IDENTITIES}_{names.replace(', ', '_')} PRIMARY KEY ({names})"
    kind = "uuid" if options.stream_identity is StreamIdentity.GUID else "varchar"
    return f"{script}\nCREATE TABLE public.{IDENTITIES} ({tenant}id {kind} NOT NULL, {key});\n"


def fill_identities(options: StoreOptions) -> str:
    """What puts the ids of older streams into the table when it is new."""
    names = "tenant_id, id" if options.tenancy is TenancyStyle.CONJOINED else "id"
    return f"insert into public.{IDENTITIES} ({names}) select {names} from public.mt_streams on conflict do nothing"


def _replace(script: str, pattern: str, new: str | Callable[[re.Match[str]], str]) -> str:
    script, count = re.subn(pattern, new, script)
    if count != 1:
        raise AssertionError(f"the script of the event store has changed: {pattern}")
    return script


def _move(
    columns: Mapping[str, Sequence[str]],
    tag_tables: Sequence[str],
    key_tables: Sequence[str],
    options: StoreOptions,
    *,
    archives: bool,
) -> str:
    """What archives a stream, or undoes it. Foreign keys only allow this order."""
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    before, after = ("FALSE", "TRUE") if archives else ("TRUE", "FALSE")
    tenant = " and tenant_id = tenantid" if conjoined else ""
    tenant_of_tag = " and t.tenant_id = tenantid" if conjoined else ""
    stream = f"from public.mt_streams where id = streamid and is_archived = {before} {tenant}"
    events = f"from public.mt_events where stream_id = streamid and is_archived = {before} {tenant}"
    own = (
        "t.seq_id in (select e.seq_id from public.mt_events e where e.stream_id = streamid"
        f" and e.is_archived = {before}{' and e.tenant_id = tenantid' if conjoined else ''})"
        f" and t.is_archived = {before}{tenant_of_tag}"
    )
    statements = [f"perform 1 {stream} for update;"]
    if not archives:
        live = f"from public.mt_streams where id = streamid and is_archived = FALSE {tenant}"
        statements += [
            "if not found then return; end if;",
            f"if exists (select 1 {live}) then raise exception 'Cannot un-archive stream ''%'' because a live stream"
            " with the same identity was started after it was archived.', streamid using errcode = 'MT004'; end if;",
        ]
    for table, source in (("mt_streams", stream), ("mt_events", events)):
        names = ", ".join(columns[table])
        statements.append(f"insert into public.{table} ({names}, is_archived) select {names}, {after} {source};")
    column = "stream_id" if options.stream_identity is StreamIdentity.GUID else "stream_key"
    names = f"natural_key_value, {column}{', tenant_id' if conjoined else ''}"
    statements += [
        f"insert into public.{table} ({names}, is_archived) select {names}, {after} from public.{table}"
        f" where {column} = streamid and is_archived = {before}{tenant} on conflict do nothing;"
        for table in key_tables
    ]
    names = "value, tenant_id, seq_id" if conjoined else "value, seq_id"
    source = "t.value, t.tenant_id, t.seq_id" if conjoined else "t.value, t.seq_id"
    statements += [
        f"insert into public.{table} ({names}, is_archived) select {source}, {after} from public.{table} t where {own};"
        for table in tag_tables
    ]
    statements += [f"delete from public.{table} t where {own};" for table in tag_tables]
    return "\n  ".join([*statements, f"delete {events};", f"delete {stream};"])
