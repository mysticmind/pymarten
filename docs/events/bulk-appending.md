# Bulk Appending and Importing

## Starting many streams

`bulk_insert_streams` writes many new streams at once, much faster than a session:

snippet: sample_bulk_insert_streams

They can come from a generator, also an asynchronous one. Either all are stored or none.

::: warning
Inline projections do not see these events, so [rebuild](./projections/rebuilding) them afterwards. Async ones do see them. [Listeners](/listeners) are not told.
:::

## Copying from another event store

`import_events` takes streams and events as another store has returned them, with their ids, versions, times, metadata and tags:

snippet: sample_import_events

- Without `keep_sequences`, events get new sequence numbers.
- With it, the numbers must grow and be free. Append nothing else meanwhile.
- `tenant` says whose all of it will be.

To move all tenants to [partitions of their own](./multitenancy#partitions), there is a ready-made migration.
