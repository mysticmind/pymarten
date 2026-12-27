"""How much the indexes of a document table are used, to find those that only cost time and space."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from psycopg import AsyncConnection
from psycopg.rows import dict_row

# Partitions have the counts, and an index that is not partitioned stands for itself.
_USAGE = """
with ix as (
    select x.indexrelid, c.relname as name, pg_get_indexdef(x.indexrelid) as definition, x.indisunique, x.indisprimary,
           x.indrelid
    from pg_index x join pg_class c on c.oid = x.indexrelid
    where x.indrelid = to_regclass(quote_ident(%(schema)s) || '.' || quote_ident(%(table)s))
),
leaves as (
    select ix.indexrelid as root, coalesce(part.relid, ix.indexrelid) as leaf
    from ix left join lateral (select relid from pg_partition_tree(ix.indexrelid) where isleaf) as part on true
)
select ix.name, ix.definition, ix.indisunique as is_unique, ix.indisprimary as is_primary_key,
       sum(pg_relation_size(leaves.leaf))::bigint as size_bytes,
       coalesce(sum(s.idx_scan), 0)::bigint as scans,
       max((to_jsonb(s) ->> 'last_idx_scan')::timestamptz) as last_used,
       (select coalesce(sum(t.n_tup_ins + t.n_tup_upd - t.n_tup_hot_upd), 0)::bigint
        from pg_stat_all_tables t
        where t.relid = ix.indrelid or t.relid in (select relid from pg_partition_tree(ix.indrelid) where isleaf)
       ) as writes
from ix join leaves on leaves.root = ix.indexrelid left join pg_stat_all_indexes s on s.indexrelid = leaves.leaf
group by ix.indexrelid, ix.name, ix.definition, ix.indisunique, ix.indisprimary, ix.indrelid
order by ix.name collate "C"
"""


@dataclass(frozen=True, slots=True, kw_only=True)
class IndexUsage:
    name: str
    definition: str
    is_unique: bool
    is_primary_key: bool
    size_bytes: int
    scans: int
    """How many times it was used."""
    last_used: datetime | None
    """`None` if it never was, or if the server is older than PostgreSQL 16 and does not know."""
    writes: int
    """How many rows were written that may have needed a new entry. A partial index gets only some of them."""


@dataclass(frozen=True, slots=True, kw_only=True)
class DocumentIndexUsage:
    """What the server has counted, on itself alone. The last second may be missing."""

    since: datetime | None
    """When it began to count, or `None` if that was with the database."""
    indexes: Sequence[IndexUsage]
    """By name. There are none if the table does not exist yet."""


async def fetch_index_usage(connection: AsyncConnection, schema: str, table: str) -> DocumentIndexUsage:
    async with connection.cursor(row_factory=dict_row) as cursor:
        await cursor.execute("select stats_reset from pg_stat_database where datname = current_database()")
        [database] = await cursor.fetchall()
        await cursor.execute(_USAGE, {"schema": schema, "table": table})
        indexes = [IndexUsage(**row) for row in await cursor.fetchall()]
    return DocumentIndexUsage(since=database["stats_reset"], indexes=indexes)
