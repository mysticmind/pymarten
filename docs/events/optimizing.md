# Optimizing Performance

Measure first. PostgreSQL handles many events with the defaults. [Performance](/performance) has some numbers.

## Read less

- Keep an [inline snapshot](./projections/aggregate-projections#keeping-it-as-a-document) of aggregates with long streams. `fetch_for_writing` and `decide` then load it instead of all events.
- Prefer short streams: one for each order rather than one for each customer.
- [Archive](./archiving) or [compact](./compacting) what is done.

## Remember aggregates

If many commands follow each other on the same streams, let the process remember the aggregates:

snippet: sample_cache_for_writing

The version of the stream and newer events still come from the database, so conflicts are found as before. By default, the 1000 last used ones are kept, by `RecentlyUsedAggregates`. An `AggregateWriteCache` of your own can do it differently:

snippet: sample_aggregate_write_cache

It has three methods: `take(key)` hands out an aggregate and forgets it, `store(key, cached)` keeps one, and `clear()` forgets all of them.

## Help projections

- Run them [in the background](./projections/async-daemon). Every save waits for inline ones.
- Set `index_event_types=True` if some look for few events among many others.
- Set `notify_daemons=True` if they should follow at once, rather than after the next look.
- Lower `batch_size` of the daemon if your events are large. A rebuild loads four times as many at once.

## Divide the data

- [Partitions for archived streams](./archiving#partitions)
- [Partitions for tenants](./multitenancy#partitions), each with a sequence and with projections of its own
- [Several databases](/configuration/multitenancy)

## Write in bulk

For imports, see [Bulk appending](./bulk-appending). For large events, see [Binary serialization](./binary-serialization).
