"""What tags add to the event store. All of it is as .NET Marten makes it."""

from collections.abc import Iterable

from pymarten.events.tags import TagType
from pymarten.naming import shorten
from pymarten.options import StoreOptions, TagStorage, TenancyStyle
from pymarten.schema.migration import extension_object
from pymarten.schema.partitions import by_archived
from pymarten.schema.snapshot import TAG_INDEX, TEMPORARY, WITHOUT_LIST

HSTORE_PARAMETER = "tag_hstores"
_LAST_PARAMETER = "expected_version bigint DEFAULT"
_END_OF_LOOP = "\n\t\tindex := index + 1;"

# Above anything that a version of Marten 9 could have counted up to.
_VERSIONS = """
CREATE TABLE pg_temp.mt_dcb_tag_version (
    tag_table varchar NOT NULL,
    tag_value text NOT NULL,
    tenant_id varchar NOT NULL DEFAULT '*DEFAULT*',
    version bigint NOT NULL DEFAULT 0,
    CONSTRAINT pk_mt_dcb_tag_version PRIMARY KEY (tag_table, tag_value, tenant_id)
);
CREATE SEQUENCE pg_temp.mt_dcb_tag_version_sequence START 1000000000000000;
"""


def _versions(options: StoreOptions) -> str:
    if options.tag_version_fill_factor is None:
        return _VERSIONS
    return _replace(_VERSIONS, "\n);", f"\n) WITH (fillfactor = {options.tag_version_fill_factor:d});")


def with_tags(script: str, options: StoreOptions, tags: Iterable[TagType]) -> str:
    """The script that creates an event store, for one that has these tag types."""
    types = list(tags)
    if not types:
        return script
    if options.tag_storage is TagStorage.HSTORE:
        return _with_hstore(script) + _versions(options)
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    parameters = "".join(f"{tag.parameter} varchar[], " for tag in types)
    script = _replace(script, _LAST_PARAMETER, parameters + _LAST_PARAMETER)
    inserts = "".join(_insert(tag, conjoined=conjoined) for tag in types)
    script = _replace(script, _END_OF_LOOP, inserts + _END_OF_LOOP)
    tables = [_table(tag, options) for tag in types]
    return script + "".join(tables) + _versions(options)


def _replace(script: str, old: str, new: str) -> str:
    if script.count(old) != 1:
        raise AssertionError(f"the script of the event store has changed: {old!r}")
    return script.replace(old, new)


def _insert(tag: TagType, *, conjoined: bool) -> str:
    tenant, value = ("tenant_id, ", "tenantid, ") if conjoined else ("", "")
    return (
        f"\n\t\tIF {tag.parameter}[index] IS NOT NULL THEN"
        f"\n\t\t\tINSERT INTO pg_temp.{tag.table} (value, {tenant}seq_id) VALUES"
        f" ({tag.parameter}[index]::{tag.column_type}, {value}seq) ON CONFLICT DO NOTHING;"
        "\n\t\tEND IF;"
    )


def _table(tag: TagType, options: StoreOptions) -> str:
    conjoined, partitioned = options.tenancy is TenancyStyle.CONJOINED, options.partition_archived_streams
    column, key = ("tenant_id varchar NOT NULL DEFAULT '*DEFAULT*',", "tenant_id, ") if conjoined else ("", "")
    archived, by_flag = ("seq_id, is_archived", "_is_archived") if partitioned else ("seq_id", "")
    event = "seq_id, tenant_id" if options.partition_events_by_tenant else archived
    foreign_key = shorten(f"fkey_{tag.table}_seq_id{by_flag}")
    body = f"""
    value {tag.column_type} NOT NULL,
    {column}
    seq_id bigint NOT NULL,
    {"is_archived bool NOT NULL DEFAULT FALSE," if partitioned else ""}
    CONSTRAINT {shorten(f"pk_{tag.table}")} PRIMARY KEY (value, {key}{archived})"""
    create = by_archived(TEMPORARY, tag.table, body) if partitioned else (f"CREATE TABLE pg_temp.{tag.table} ({body})",)
    return f"""
{";\n".join(create)};
ALTER TABLE pg_temp.{tag.table} ADD CONSTRAINT {foreign_key}
    FOREIGN KEY ({event}) REFERENCES pg_temp.mt_events({event});
CREATE INDEX {shorten(f"idx_{tag.table}_seq_id")} ON pg_temp.{tag.table} USING btree (seq_id);
"""


def _with_hstore(script: str) -> str:
    hstore = extension_object("hstore", "hstore")
    script = _replace(script, _LAST_PARAMETER, f"{HSTORE_PARAMETER} {hstore}[], {_LAST_PARAMETER}")
    head, insert, tail = script.partition("(seq_id, id, stream_id, version, data, bdata,")
    columns, _, tail = tail.partition(")")
    values, _, tail = tail.partition(");")
    script = f"{head}{insert}{columns}, tags){values}, {HSTORE_PARAMETER}[index]);{tail}"
    head, table, tail = script.partition("CREATE TABLE IF NOT EXISTS pg_temp.mt_events (")
    columns, constraint, tail = tail.partition("\nCONSTRAINT pkey_mt_events_seq_id")
    return (
        f"{head}{table}{columns}\n    tags {hstore} NULL,{constraint}{tail}"
        f"\nCREATE INDEX {TAG_INDEX} ON pg_temp.mt_events USING gin (tags){WITHOUT_LIST};\n"
    )
