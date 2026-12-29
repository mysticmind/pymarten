# Flat Tables

For reports in SQL, a `FlatTableProjection` keeps rows of an ordinary table. It is described with SQLAlchemy, and created with the rest of the schema:

snippet: sample_flat_table

`project` returns the `RowChanges` for one type of event:

| Method | What it does |
|---|---|
| `map(column, source)` | Set a column from the field of the same name, another field, or a function |
| `set(column, value)` | Set it to a fixed value |
| `increment(column, by)`, `decrement(column, by)` | Add or subtract one, or a value from the event |

An event adds the row if it sets all columns. Otherwise it only updates one that exists.

There is one row for each stream, unless you name another `key`:

snippet: sample_flat_table_key

Read the table with any tool, or with [`query_rows`](/documents/querying/sql#any-rows). With [TimescaleDB](/documents/timescaledb), it can be a hypertable.
