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

## How rows are written

All changes to a row are combined, so a page of the [daemon](./async-daemon) or a save writes each row once. A [rebuild](./rebuilding) happens within the database, without reading the events into Python. In our benchmark with 100,000 events, that was about 30 times as fast as in `0.1.0a6`.

The table always holds what writing one event after the other would give. PyMarten does that itself where it could make a difference, so these are slower:

- **Tables with a unique column, a foreign key or a check**, because every event has to keep them.
- **Adding to a column that rounds**, such as `Float` or `Numeric(12, 2)`. `Integer` and `Numeric` without a scale do not.
- **Rebuilds with values from functions or from fields with validators.** The names of fields are faster than functions: `increment("records", by="count")`.
- **Rebuilds with events in another form** than PyMarten and .NET write them, that are [upcast](/events/versioning), or that are binary.

A rebuild tells the reason in the log `pymarten.events.flat_rebuild`, on the level `INFO`.

If a trigger has to see every event, set `event_by_event = True` in the projection.

## Reading the table

Read the table with any tool, or with [`query_rows`](/documents/querying/sql#any-rows). With [TimescaleDB](/documents/timescaledb), it can be a hypertable.
