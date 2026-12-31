# Configuring the Event Store

These are the fields of [`StoreOptions`](/reference/store#storeoptions) for events:

snippet: sample_event_store_options

| Option | What it does |
|---|---|
| `event_schema` | A schema for events, apart from the documents |
| `stream_identity` | `GUID` or `STRING`; see [Ids of streams](./#ids-of-streams) |
| `event_metadata` | See [Metadata](./metadata) |
| `event_names` | See [Names](./versioning#names) |
| `mandatory_stream_types` | Refuse to start a stream without an `aggregate`, with `StreamTypeMissingError` |
| `unique_event_ids` | Refuse an event with an id that is taken |
| `index_event_types` | An index for finding events by type |
| `partition_archived_streams`, `strict_stream_ids` | See [Archiving](./archiving#partitions) |
| `partition_events_by_tenant` | See [Events of tenants](./multitenancy) |
| `aggregate_write_cache` | See [Optimizing performance](./optimizing#remember-aggregates) |
| `remembered_boundaries` | How many states [decisions by tags](./optimizing#remember-decisions) remember |
| `tag_storage`, `tag_version_fill_factor`, `build_tag_index_concurrently`, `auto_discover_tag_types` | See [Storage of tags](./dcb#storage) |
| `inline_side_effects`, `message_outbox` | See [Side effects](./projections/side-effects) |
| `notify_daemons`, `late_events` | See [The async daemon](./projections/async-daemon) |
| `ignored_event_indexes` | Indexes of your own on the tables of events |
| `clock` | The time for new events. Replace it in tests |
