# TimescaleDB

With [TimescaleDB](https://github.com/timescale/timescaledb) on the server, a `Hypertable` splits a table by time, and can compress or drop old parts by itself. This is for many records that are added and hardly ever
changed:

snippet: sample_hypertable

A `ContinuousAggregate` is a view with totals for each stretch of time. It is empty at first. Decide when it is refreshed with `add_continuous_aggregate_policy` of TimescaleDB.

- The time must not change, and no document can be without it.
- `segment_by` and `compress_order_by` say how compressed rows are laid out.
- `compress_after` and `retain_for` only have an effect when the table is converted.

A [flat table](/events/projections/flat) can be a hypertable too:

snippet: sample_hypertable_projection
