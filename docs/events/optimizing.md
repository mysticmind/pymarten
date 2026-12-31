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

## Remember the state of decisions by tags {#remember-decisions}

A [decision by tags](./dcb) reads all events that its query finds. If the same query comes again and again, let the process remember what they result in:

snippet: sample_cache_by_tags

The versions of the tags still come from the database, so conflicts are found as before. If they have not changed, no old events are read. After a save, only the events that it has added are read. If somebody else has added events with one of the tags, all of them are read again.

- This pays off with many events. With 20, reading them hardly takes longer.
- It has to be the same query. If each student has their own query for a course, each is remembered separately.
- A query is not remembered while one of its tags has never been used.
- `EventBoundary.events` is not available for these types. Use `query_by_tags` if you need the events.
- PyMarten forgets everything when the same store [compacts](./compacting), [rewrites](./rewriting), [masks](./protection) or [skips](./skipping) events. It does not notice when another process does. Restart the others then.

`StoreOptions.remembered_boundaries` says how many states are kept. By default, these are the 1000 last used ones.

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
