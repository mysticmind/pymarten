# Indexing Documents

An index on fields makes conditions on them fast. PyMarten indexes the values inside the [`jsonb`](../jsonb):

snippet: sample_indexes

| Option of `Index` | Meaning |
|---|---|
| `unique` | Refuse a second document with the same values, with `DocumentAlreadyExistsError` |
| `nulls_distinct=False` | Allow only one document without a value in a unique index |
| `per_tenant` | Let documents of different tenants have the same unique values |
| `casing` | Index the text in lower or upper case, with `IndexCasing`, to ignore the case |
| `method` | An `IndexMethod` other than `BTREE` |
| `where` | SQL that limits the index to some rows |
| `include` | [Duplicated fields](./duplicated-fields) to copy to the index |
| `descending`, `nulls_first`, `collation`, `fill_factor` | As in PostgreSQL |
| `concurrent` | Build it without blocking those who write. Only `apply_all_configured_changes_to_database()` does that |

`Metadata` can be indexed like fields.

## Lists and anything else

`GinIndex("tags")` makes `contains` on a list fast. `gin_index=True` in `register` indexes the whole JSON, which helps comparisons with `==` on any field, but takes
much space and makes writing slower.

There are indexes for [full text](../full-text), [vectors](../pgvector) and [places](../postgis) as well.

## Indexes of your own

Updating the schema drops indexes that PyMarten does not know. Name those that you have made yourself in `ignored_indexes`:

snippet: sample_duplicated

## Are they used?

`describe_index_usage` returns what PostgreSQL has counted, as a `DocumentIndexUsage` with an `IndexUsage` for each index. Indexes that are never scanned only cost time:

snippet: sample_index_usage
