"""What tags add to the event store. All of it is as .NET Marten makes it."""

from collections.abc import Iterable

from pymarten.events.tags import TagType
from pymarten.naming import shorten
from pymarten.options import StoreOptions, TagStorage, TenancyStyle
from pymarten.schema.migration import extension_object

HSTORE_PARAMETER = "tag_hstores"
_LAST_PARAMETER = "expected_version bigint DEFAULT"
_END_OF_LOOP = "\n\t\tindex := index + 1;"

# Above anything that a version of Marten 9 could have counted up to.
_VERSIONS = """
CREATE TABLE public.mt_dcb_tag_version (
    tag_table varchar NOT NULL,
    tag_value text NOT NULL,
    tenant_id varchar NOT NULL DEFAULT '*DEFAULT*',
    version bigint NOT NULL DEFAULT 0,
    CONSTRAINT pk_mt_dcb_tag_version PRIMARY KEY (tag_table, tag_value, tenant_id)
);
CREATE SEQUENCE public.mt_dcb_tag_version_sequence START 1000000000000000;
"""


def with_tags(script: str, options: StoreOptions, tags: Iterable[TagType]) -> str:
    """The script that creates an event store, for one that has these tag types."""
    types = list(tags)
    if not types:
        return script
    if options.tag_storage is TagStorage.HSTORE:
        return _with_hstore(script) + _VERSIONS
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    parameters = "".join(f"{tag.parameter} varchar[], " for tag in types)
    script = _replace(script, _LAST_PARAMETER, parameters + _LAST_PARAMETER)
    inserts = "".join(_insert(tag, conjoined=conjoined) for tag in types)
    script = _replace(script, _END_OF_LOOP, inserts + _END_OF_LOOP)
    return script + "".join(_table(tag, conjoined=conjoined) for tag in types) + _VERSIONS


def _replace(script: str, old: str, new: str) -> str:
    if script.count(old) != 1:
        raise AssertionError(f"the script of the event store has changed: {old!r}")
    return script.replace(old, new)


def _insert(tag: TagType, *, conjoined: bool) -> str:
    tenant, value = ("tenant_id, ", "tenantid, ") if conjoined else ("", "")
    return (
        f"\n\t\tIF {tag.parameter}[index] IS NOT NULL THEN"
        f"\n\t\t\tINSERT INTO public.{tag.table} (value, {tenant}seq_id) VALUES"
        f" ({tag.parameter}[index]::{tag.column_type}, {value}seq) ON CONFLICT DO NOTHING;"
        "\n\t\tEND IF;"
    )


def _table(tag: TagType, *, conjoined: bool) -> str:
    column, key = ("tenant_id varchar NOT NULL DEFAULT '*DEFAULT*',", "tenant_id, ") if conjoined else ("", "")
    foreign_key = shorten(f"fkey_{tag.table}_seq_id")
    return f"""
CREATE TABLE public.{tag.table} (
    value {tag.column_type} NOT NULL,
    {column}
    seq_id bigint NOT NULL,
    CONSTRAINT {shorten(f"pk_{tag.table}")} PRIMARY KEY (value, {key}seq_id)
);
ALTER TABLE public.{tag.table} ADD CONSTRAINT {foreign_key} FOREIGN KEY (seq_id) REFERENCES public.mt_events(seq_id);
CREATE INDEX {shorten(f"idx_{tag.table}_seq_id")} ON public.{tag.table} USING btree (seq_id);
"""


def _with_hstore(script: str) -> str:
    hstore = extension_object("hstore", "hstore")
    script = _replace(script, _LAST_PARAMETER, f"{HSTORE_PARAMETER} {hstore}[], {_LAST_PARAMETER}")
    head, insert, tail = script.partition("(seq_id, id, stream_id, version, data, bdata,")
    columns, _, tail = tail.partition(")")
    values, _, tail = tail.partition(");")
    script = f"{head}{insert}{columns}, tags){values}, {HSTORE_PARAMETER}[index]);{tail}"
    head, table, tail = script.partition("CREATE TABLE IF NOT EXISTS public.mt_events (")
    columns, constraint, tail = tail.partition("\nCONSTRAINT pkey_mt_events_seq_id")
    return (
        f"{head}{table}{columns}\n    tags {hstore} NULL,{constraint}{tail}"
        "\nCREATE INDEX idx_mt_events_tags ON public.mt_events USING gin (tags);\n"
    )
