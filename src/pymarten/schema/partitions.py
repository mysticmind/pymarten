"""Keeps archived streams, or the events of each tenant, in partitions of their own, as .NET Marten does.

PostgreSQL wants the column that decides about the partition in every key. So the id of an archived stream would be free
again, which is why a separate table can remember all ids.
"""

import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from functools import partial

from pymarten.events.tags import TagType
from pymarten.metadata import EVENT_METADATA
from pymarten.options import StoreOptions, StreamIdentity, TagStorage, TenancyStyle
from pymarten.schema.snapshot import TEMPORARY

IDENTITIES = "mt_streams_identity"
BY_ARCHIVED = "LIST (is_archived)"
"""How PostgreSQL describes the key of the partitions."""
BY_TENANT = "LIST (tenant_id)"
EVENT_TABLES = frozenset({"mt_streams", "mt_events"})
REGISTRY = "@registry@"
"""Stands for the table with the tenants, which can be in another schema."""

_TABLE = re.compile(
    r"CREATE TABLE IF NOT EXISTS pg_temp\.(mt_streams|mt_events) \(([^;]*?)\n"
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
    unused = EVENT_METADATA.keys() - options.recorded_event_metadata
    left_out = {"is_archived", *(EVENT_METADATA[kind][1] for kind in unused)}

    def split(found: re.Match[str]) -> str:
        table, body, key, names = found.groups()
        columns[table] = [name for name in _COLUMN.findall(body) if name not in left_out]
        body = _replace(body, r"(is_archived +bool +)NULL", r"\1NOT NULL")
        body += f"\nCONSTRAINT {key}_is_archived PRIMARY KEY ({names}, is_archived)"
        return ";\n".join([*by_archived(TEMPORARY, table, body), ""])

    script = _TABLE.sub(split, script)
    script = _replace(
        script,
        r"(CONSTRAINT fkey_mt_events_\w+) FOREIGN KEY\(([^)]*)\)",
        r"\1_is_archived FOREIGN KEY(\2, is_archived)",
    )
    script = _replace(script, r"(REFERENCES pg_temp\.mt_streams\([^)]*)\)", r"\1, is_archived)")
    script = _replace(script, r"(pk_mt_events_stream_and_version ON [^(]*\([^)]*)\)", r"\1, is_archived)")
    tag_tables = [] if options.tag_storage is TagStorage.HSTORE else [tag.table for tag in tags]
    for name, archives in (("mt_archive_stream", True), ("mt_unarchive_stream", False)):
        body = _move(columns, tag_tables, list(key_tables), options, archives=archives)
        pattern = rf"(FUNCTION pg_temp\.{name}\([^$]*\$function\$)[^$]*(\$function\$)"
        script = _replace(script, pattern, partial(_with_body, body))
    return script


_LOOK_UP_SEQUENCE = f"""
    select partition_suffix into tenant_seq_suffix from {REGISTRY} where partition_value = tenantid;
    if tenant_seq_suffix IS NULL then
        RAISE EXCEPTION 'Tenant ''%'' has no registered partition. Call AddMartenManagedTenantsAsync before appending events.', tenantid USING ERRCODE = 'MT002';
    end if;
    tenant_seq_name := format('%I.%I', 'pg_temp', 'mt_events_sequence_' || tenant_seq_suffix);
"""  # noqa: E501
_DRAW = "        execute 'select nextval(''' || tenant_seq_name || ''')' into seq;"


def with_tenants(script: str) -> str:
    """The script that creates an event store, for one with partitions for tenants. It has its tags already."""

    def split(found: re.Match[str]) -> str:
        table, body, key, names = found.groups()
        if table == "mt_events":
            body = _replace(body, r"(tenant_id +varchar +)NULL", r"\1NOT NULL")
            key, names = f"{key}_tenant_id", f"{names}, tenant_id"
        create = f"CREATE TABLE IF NOT EXISTS pg_temp.{table} ({body}\nCONSTRAINT {key} PRIMARY KEY ({names})\n)"
        return f"{create} PARTITION BY {BY_TENANT};"

    script = _TABLE.sub(split, script)
    # PostgreSQL would repeat the foreign key for each partition of the streams, and could not drop these any more.
    script = _replace(script, r"DO \$do\$[^$]*fkey_mt_events_stream_id_tenant_id[^$]*\$do\$;", "")
    variables = "    tenant_seq_suffix varchar;\n    tenant_seq_name varchar;\n"
    script = _replace(
        script, r"(\treturn_value bigint\[\];\n)BEGIN\n", lambda found: f"{found[1]}{variables}BEGIN{_LOOK_UP_SEQUENCE}"
    )
    return _replace(script, r" *seq := nextval\('pg_temp\.mt_events_sequence'\);", _DRAW)


def tenant_sequence(suffix: str) -> str:
    """The name of the event sequence of the tenants in a partition."""
    return f"mt_events_sequence_{suffix}"


def tenant_partitions(schema: str, partitions: Mapping[str, str], suffixes: Iterable[str]) -> list[str]:
    """What an event store needs for its tenants, given the bounds of their partitions."""
    return [
        *(
            f'CREATE TABLE {schema}."{table}_{name}" PARTITION OF {schema}.{table} {bound}'
            for table in sorted(EVENT_TABLES)
            for name, bound in partitions.items()
        ),
        *(f'CREATE SEQUENCE {schema}."{tenant_sequence(suffix)}"' for suffix in sorted(set(suffixes))),
    ]


def _with_body(body: str, found: re.Match[str]) -> str:
    return f"{found[1]}\nBEGIN\n{body}\nEND;\n{found[2]}"


def with_strict_ids(script: str, options: StoreOptions) -> str:
    """The same for a store that remembers the ids of all streams."""
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    names, values = ("tenant_id, id", "tenantid, stream") if conjoined else ("id", "stream")
    script = _replace(
        script,
        r"(insert into pg_temp\.mt_streams \(id, type, version, timestamp, tenant_id\) [^;]*;)",
        rf"\1\n\t\tinsert into pg_temp.{IDENTITIES} ({names}) values ({values});",
    )
    tenant = "tenant_id varchar NOT NULL DEFAULT '*DEFAULT*', " if conjoined else ""
    key = f"CONSTRAINT pkey_{IDENTITIES}_{names.replace(', ', '_')} PRIMARY KEY ({names})"
    kind = "uuid" if options.stream_identity is StreamIdentity.GUID else "varchar"
    return f"{script}\nCREATE TABLE pg_temp.{IDENTITIES} ({tenant}id {kind} NOT NULL, {key});\n"


def fill_identities(options: StoreOptions) -> str:
    """What puts the ids of older streams into the table when it is new."""
    names = "tenant_id, id" if options.tenancy is TenancyStyle.CONJOINED else "id"
    return f"insert into pg_temp.{IDENTITIES} ({names}) select {names} from pg_temp.mt_streams on conflict do nothing"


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
    stream = f"from pg_temp.mt_streams where id = streamid and is_archived = {before} {tenant}"
    events = f"from pg_temp.mt_events where stream_id = streamid and is_archived = {before} {tenant}"
    own = (
        "t.seq_id in (select e.seq_id from pg_temp.mt_events e where e.stream_id = streamid"
        f" and e.is_archived = {before}{' and e.tenant_id = tenantid' if conjoined else ''})"
        f" and t.is_archived = {before}{tenant_of_tag}"
    )
    statements = [f"perform 1 {stream} for update;"]
    if not archives:
        live = f"from pg_temp.mt_streams where id = streamid and is_archived = FALSE {tenant}"
        statements += [
            "if not found then return; end if;",
            f"if exists (select 1 {live}) then raise exception 'Cannot un-archive stream ''%'' because a live stream"
            " with the same identity was started after it was archived.', streamid using errcode = 'MT004'; end if;",
        ]
    for table, source in (("mt_streams", stream), ("mt_events", events)):
        names = ", ".join(columns[table])
        statements.append(f"insert into pg_temp.{table} ({names}, is_archived) select {names}, {after} {source};")
    column = "stream_id" if options.stream_identity is StreamIdentity.GUID else "stream_key"
    names = f"natural_key_value, {column}{', tenant_id' if conjoined else ''}"
    statements += [
        f"insert into pg_temp.{table} ({names}, is_archived) select {names}, {after} from pg_temp.{table}"
        f" where {column} = streamid and is_archived = {before}{tenant} on conflict do nothing;"
        for table in key_tables
    ]
    names = "value, tenant_id, seq_id" if conjoined else "value, seq_id"
    source = "t.value, t.tenant_id, t.seq_id" if conjoined else "t.value, t.seq_id"
    statements += [
        f"insert into pg_temp.{table} ({names}, is_archived)"
        f" select {source}, {after} from pg_temp.{table} t where {own};"
        for table in tag_tables
    ]
    statements += [f"delete from pg_temp.{table} t where {own};" for table in tag_tables]
    return "\n  ".join([*statements, f"delete {events};", f"delete {stream};"])
