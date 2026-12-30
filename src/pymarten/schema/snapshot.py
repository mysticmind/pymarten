"""What a schema contains, as PostgreSQL itself describes it."""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import tuple_row

from pymarten.partitioning import PartitionOwner

TEMPORARY = "pg_temp"
"""The schema of a connection's temporary objects. In names that PostgreSQL returns, a number follows."""

TAG_INDEX = "idx_mt_events_tags"
WITHOUT_LIST = " WITH (fastupdate=off)"
"""Otherwise, new entries of the index wait in a list, which every search for a tag has to read. As in Marten 10.8."""

_TEMPORARY = re.compile(r"\bpg_temp(_\d+)?\.")
SHARED_FUNCTION = r"mt_(?:immutable|grams|jsonb|safe_unaccent)"
"""The start of the names of functions that all documents share. They are in the schema of the store."""
_SHARED = re.compile(rf"{_TEMPORARY.pattern}(?={SHARED_FUNCTION})")
_SERIAL = {"smallint": "smallserial", "integer": "serial", "bigint": "bigserial"}


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    """Quoted where SQL needs it. So are all names in definitions."""
    type: str
    base_type: str
    """The type without its length or precision."""
    is_text: bool
    required: bool
    default: str | None
    generated: str | None
    """The expression of a generated column."""
    identity: str
    refill: str | None = field(default=None, compare=False)
    """What the value would be for rows that exist, if it can be found."""

    @property
    def definition(self) -> str:
        if self.default and self.default.startswith("nextval(") and self.type in _SERIAL:
            return f"{self.name} {_SERIAL[self.type]}"
        parts = [self.name, self.type]
        if self.required:
            parts.append("not null")
        if self.generated:
            parts.append(f"generated always as ({self.generated}) stored")
        elif self.identity:
            parts.append(f"generated {'always' if self.identity == 'a' else 'by default'} as identity")
        elif self.default:
            parts.append(f"default {self.default}")
        return " ".join(parts)


@dataclass(frozen=True, slots=True)
class Constraint:
    name: str
    kind: str
    """As in `pg_constraint`: ``p`` for a primary key, ``f`` for a foreign key, ``u`` for unique, ``c`` for a check."""
    definition: str
    columns: frozenset[str]


@dataclass(frozen=True, slots=True)
class TableIndex:
    name: str
    definition: str
    columns: frozenset[str]
    valid: bool
    """PostgreSQL ignores an index that it failed to build."""


@dataclass(frozen=True, slots=True)
class Table:
    name: str
    partition_key: str | None
    """What decides about the partition of a row, if it has any."""
    partitions: Mapping[str, str]
    """The quoted names of the partitions, and what belongs there."""
    columns: Mapping[str, Column]
    constraints: Mapping[str, Constraint]
    indexes: Mapping[str, TableIndex]
    policy: str | None = None
    """What rows a tenant can see and write, if there is row level security that Marten has set up."""
    is_forced: bool = False
    """Whether the policy is in effect, also for the owner of the table."""
    parameters: Mapping[str, str] = field(default_factory=dict)
    """Its storage parameters."""
    source: tuple[str, ...] | None = field(default=None, compare=False)
    """The statements to create it with, if not derived from the rest."""
    references: frozenset[str] = field(default=frozenset(), compare=False)
    """The foreign keys that these statements leave out."""
    partition_owner: PartitionOwner = field(default=PartitionOwner.STORE, compare=False)
    archived: str | None = field(default=None, compare=False)
    """What `is_archived` has to be when rows move here from the table `old`, which had no partitions."""

    @property
    def primary_key(self) -> Constraint | None:
        return next((constraint for constraint in self.constraints.values() if constraint.kind == "p"), None)


@dataclass(frozen=True, slots=True)
class Function:
    name: str
    signature: str
    """The qualified name, with the types that tell it from others of the same name."""
    interface: str
    """What cannot change without dropping the function first."""
    definition: str

    def same_as(self, other: Function) -> bool:
        return _squeeze(self.definition) == _squeeze(other.definition)


@dataclass(frozen=True, slots=True)
class Snapshot:
    tables: Mapping[str, Table] = field(default_factory=dict)
    functions: Mapping[str, Function] = field(default_factory=dict)
    """By signature."""
    sequences: Mapping[str, tuple[str, int]] = field(default_factory=dict)
    """The quoted name, and the first number."""


def _squeeze(text: str) -> str:
    return "".join(text.split()).lower()


def rename_schema(text: str, schema: str, functions: str | None = None) -> str:
    """Move SQL that was written for the temporary schema to another one, whose name is quoted if it needs to be.

    `functions` is the schema of the functions that all documents share, if that is another one.
    """
    if functions is not None:
        text = _SHARED.sub(lambda _: f"{functions}.", text)
    plain = schema[1:-1].replace('""', '"') if schema.startswith('"') else schema
    literal = "'" + plain.replace("'", "''") + "'"
    return _TEMPORARY.sub(lambda _: f"{schema}.", text).replace(f"'{TEMPORARY}'", literal)


_TABLES = """
select c.relname, quote_ident(c.relname), pg_get_partkeydef(c.oid),
    array(select array[quote_ident(p.relname), pg_get_expr(p.relpartbound, p.oid)] from pg_inherits i
          join pg_class p on p.oid = i.inhrelid where i.inhparent = c.oid and p.relpartbound is not null
          order by p.oid),
    (select format('using (%%s) with check (%%s)', pg_get_expr(polqual, polrelid), pg_get_expr(polwithcheck, polrelid))
     from pg_policy where polrelid = c.oid and polname = 'marten_tenant_isolation'),
    c.relrowsecurity and c.relforcerowsecurity,
    array(select array[option_name, option_value] from pg_options_to_table(c.reloptions))
from pg_class c
where c.relnamespace = %(schema)s and c.relkind in ('r', 'p') and not c.relispartition
    and (%(tables)s::text[] is null or c.relname = any(%(tables)s))
order by c.oid
"""
_COLUMNS = """
select c.relname, a.attname, quote_ident(a.attname), format_type(a.atttypid, a.atttypmod),
    format_type(a.atttypid, null), t.typcategory = 'S', a.attnotnull, pg_get_expr(d.adbin, d.adrelid),
    a.attgenerated::text, a.attidentity::text
from pg_class c join pg_attribute a on a.attrelid = c.oid join pg_type t on t.oid = a.atttypid
    left join pg_attrdef d on d.adrelid = c.oid and d.adnum = a.attnum
where c.relnamespace = %(schema)s and c.relname = any(%(tables)s) and c.relkind in ('r', 'p')
    and a.attnum > 0 and not a.attisdropped
order by c.oid, a.attnum
"""
# PostgreSQL leaves out the schema of a temporary table. It repeats a foreign key for each partition it refers to.
_CONSTRAINTS = """
select c.relname, k.conname, quote_ident(k.conname), k.contype::text,
    case when k.contype = 'f' then replace(pg_get_constraintdef(k.oid), 'REFERENCES ' || k.confrelid::regclass || '(',
        format('REFERENCES %%I.%%I(', (select nspname from pg_namespace where oid = r.relnamespace), r.relname))
    else pg_get_constraintdef(k.oid) end,
    array(select a.attname::text from pg_attribute a where a.attrelid = c.oid and a.attnum = any(k.conkey))
from pg_class c join pg_constraint k on k.conrelid = c.oid left join pg_class r on r.oid = k.confrelid
where c.relnamespace = %(schema)s and c.relname = any(%(tables)s) and k.contype in ('p', 'f', 'u', 'c', 'x')
    and k.conparentid = 0
order by k.oid
"""
# Expressions count as well, so the columns of an index are those it depends on.
_INDEXES = """
select c.relname, x.relname, quote_ident(x.relname),
    replace(pg_get_indexdef(i.indexrelid), ' ON ONLY ', ' ON '), i.indisvalid,
    array(select a.attname::text from pg_depend d
          join pg_attribute a on a.attrelid = c.oid and a.attnum = d.refobjsubid
          where d.objid = i.indexrelid and d.classid = 'pg_class'::regclass and d.refobjid = c.oid
              and d.refobjsubid > 0)
from pg_class c join pg_index i on i.indrelid = c.oid join pg_class x on x.oid = i.indexrelid
where c.relnamespace = %(schema)s and c.relname = any(%(tables)s)
    and not exists (select from pg_constraint k where k.conindid = i.indexrelid and k.contype in ('p', 'u', 'x'))
order by x.oid
"""
_WITH_LISTS = """
with recursive parts (oid) as (
    select oid from pg_class where relnamespace = %(schema)s and relname = %(index)s and relkind in ('i', 'I')
    union all select i.inhrelid from pg_inherits i join parts on i.inhparent = parts.oid
)
select format('%%I.%%I', relnamespace::regnamespace::name, relname) from parts join pg_class using (oid)
where relkind = 'i' and not coalesce(reloptions @> array['fastupdate=off'], false) order by 1
"""
_FUNCTIONS = """
select p.proname, p.oid::regprocedure::text,
    concat_ws(' ', pg_get_function_arguments(p.oid), pg_get_function_result(p.oid)), pg_get_functiondef(p.oid)
from pg_proc p
where p.pronamespace = %(schema)s and p.prokind = 'f'
    and (%(functions)s::text[] is null or p.proname = any(%(functions)s))
order by p.oid
"""
# Without those that belong to a column.
_SEQUENCES = """
select c.relname, quote_ident(c.relname), s.seqstart from pg_class c join pg_sequence s on s.seqrelid = c.oid
where c.relnamespace = %(schema)s and c.relkind = 'S'
    and (%(sequences)s::text[] is null or c.relname = any(%(sequences)s))
    and not exists (select from pg_depend d where d.objid = c.oid and d.classid = 'pg_class'::regclass
                    and d.deptype in ('a', 'i') and d.refobjsubid > 0)
"""


async def indexes_with_lists(connection: AsyncConnection[Any], schema: int, index: str) -> list[str]:
    """The index, or its parts for partitions, as far as new entries of it wait in a list."""
    rows = await (await connection.execute(_WITH_LISTS, {"schema": schema, "index": index})).fetchall()
    return [name for (name,) in rows]


async def take_snapshot(
    connection: AsyncConnection[Any],
    schema: int,
    *,
    move_to: str,
    functions_in: str | None = None,
    like: Snapshot | None = None,
) -> Snapshot:
    """Describe a schema, given by its oid, or only those of its objects that another snapshot names.

    `search_path` must be empty, so that names include their schema. That of temporary objects becomes `move_to`, except
    that shared functions are left out if they are in another schema, `functions_in`.
    """

    def moved(text: str) -> str:
        return rename_schema(text, move_to, functions_in)

    async with connection.cursor(row_factory=tuple_row) as cursor:
        values: dict[str, Any] = {
            "schema": schema,
            "tables": like and list(like.tables),
            "functions": like and [function.name for function in like.functions.values()],
            "sequences": like and list(like.sequences),
        }
        found = await (await cursor.execute(_TABLES, values)).fetchall()
        values["tables"] = [name for name, *_ in found]
        columns: dict[str, dict[str, Column]] = {name: {} for name, *_ in found}
        constraints: dict[str, dict[str, Constraint]] = {name: {} for name, *_ in found}
        indexes: dict[str, dict[str, TableIndex]] = {name: {} for name, *_ in found}
        async for (
            table,
            name,
            quoted,
            kind,
            base,
            is_text,
            required,
            expression,
            generated,
            identity,
        ) in await cursor.execute(_COLUMNS, values):
            value = moved(expression) if expression else None
            columns[table][name] = Column(
                name=quoted,
                type=kind,
                base_type=base,
                is_text=is_text,
                required=required,
                default=None if generated else value,
                generated=value if generated else None,
                identity=identity,
            )
        async for table, name, quoted, kind, definition, used in await cursor.execute(_CONSTRAINTS, values):
            constraints[table][name] = Constraint(quoted, kind, moved(definition), frozenset(used))
        async for table, name, quoted, definition, valid, used in await cursor.execute(_INDEXES, values):
            indexes[table][name] = TableIndex(quoted, moved(definition), frozenset(used), valid)
        functions = [
            Function(name, moved(signature), interface, moved(definition))
            async for name, signature, interface, definition in await cursor.execute(_FUNCTIONS, values)
            if functions_in is None or not re.match(SHARED_FUNCTION, name)
        ]
        sequences = {name: (quoted, start) async for name, quoted, start in await cursor.execute(_SEQUENCES, values)}
    return Snapshot(
        tables={
            name: Table(
                quoted,
                key,
                dict(partitions),
                columns[name],
                constraints[name],
                indexes[name],
                policy,
                is_forced=policy is not None and forced,
                parameters=dict(parameters),
            )
            for name, quoted, key, partitions, policy, forced, parameters in found
        },
        functions={function.signature: function for function in functions},
        sequences=sequences,
    )
