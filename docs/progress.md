# Where the work stands

Work goes on in the local branch `parity`, which starts from `main`.

## What works

The document store and the event store can both be used: documents, queries, events, projections, the async daemon,
tags and boundaries (DCB), natural keys, multi-tenancy, schema migrations and the command line. The tests compare with
Marten 10.7.0. What differs from .NET on purpose is listed in [design.md](design.md).

## Parity with the tests of .NET Marten

Counted without the tests that only concern .NET. Those are in `tests/parity/plan.toml`, each with a reason.

| Tests | Covered | Of | Open |
|---|---|---|---|
| Daemon | 316 | 344 | 28 |
| Event sourcing | 1589 | 1642 | 53 |
| Events partitioned by tenant | 235 | 256 | 21 |
| LINQ | 1027 | 1068 | 41 |
| Documents | 1082 | 1105 | 23 |
| Core | 417 | 441 | 24 |
| Multi-tenancy | 200 | 223 | 23 |
| Stress | 5 | 10 | 5 |
| Value types | 183 | 184 | 1 |
| Patching | 102 | 104 | 2 |
| Several hosts | 0 | 4 | 4 |
| Extensions: vectors, PostGIS, TimescaleDB | 85 | 88 | 3 |

That is 228 open. Some of them only concern .NET, but are not recorded as such yet.

## The last batch

- Adding a tenant gives it partitions in every table that has them for each tenant, also in those of document types that
  the program does not know. What somebody has dropped or detached is repaired, and a lost event sequence goes on after
  the events that are there.
- `session.stream_rows` reads the rows of an SQL query one after another, like `AdvancedSql.StreamAsync`.
- A session whose connection is lost can be closed without another error.
- Tests of everyday queries, metadata, indexes, health checks, several daemons, and tenants in a pool of databases.
- `RebuildWithBulkCopy` has no counterpart. It would only make rebuilds faster.

## Where to go on

1. The rest of the event sourcing tests.
2. The daemon tests, which are the largest group.
3. Events partitioned by tenant, documents, core, LINQ and multi-tenancy.
4. The user guide, which was put off.

Open on purpose, because Python behaves differently:

- `fetch_latest` always reads from the database, also after `fetch_for_writing` in the same session.
- Fetching a stream again with unsaved events keeps the older expected version.
- `query_for_non_stale_data` does not wait for a gap after the last event. .NET runs into its timeout.
- A tag that is given with an event replaces the one of a `tag_with` rule. .NET adds it if the event was built first.
- Stores with different `event_metadata` on one schema replace each other's append function.
- Patches of dictionary keys that contain a dot are refused.
- A natural key needs a registered projection. .NET registers one when the key is first used.
- Registering a tag type twice is refused. .NET keeps the first registration.
- Streams can be ordered by the type of their aggregate, which .NET refuses.
- `fetch_for_writing` with a cached aggregate reads only the version of the stream. If an event arrives just after
  that, the save reports a conflict, while .NET already answers with that event.
- Marking events of a tenant as skipped is refused in a store without tenants. .NET ignores the tenant.
- `order_by` twice adds a second order, like SQLAlchemy. In .NET the later one leads.
- A `VectorProjection` with `map_from_aggregate` can be inline. .NET refuses that.
- Configuring the same full-text index twice is an error, because two indexes would have one name. .NET keeps one.
- `HighWaterCheck` looks for events after the mark of each tenant. .NET only looks at when that was last written.
- The revision of a snapshot is always a `bigint`. .NET makes an `integer` for aggregates that implement `IRevisioned`,
  which a model cannot say, and accepts a `bigint` for them as well.
- Members of an enum are stored under the names that they have in .NET by default. Other naming policies for them, such as
  snake case, are not supported.
- Saving always reads an inline snapshot in its transaction, so that nothing wrong in a cache gets into it, and changes
  that others made to the document are kept. .NET uses what `FetchForWriting` has returned.
- `StoreOptions.auto_create` is `NONE` by default. .NET creates and updates.
- Some queries that .NET refuses work: `last`, conditions after selecting from the elements of a list, and conditions on
  what was selected with `from_self`.
- The daemon never skips an event because a projection failed. It parks the document, or stops. So there are only dead
  letters of subscriptions and of parked documents that were discarded.
- A session that has fetched a stream again after `project_latest_for_commit` still expects the first version.
- `add_tenants` refuses names that are no partition names, such as `tenant-a`, unless you give a suffix.
- `MultiDatabaseStore.add_tenant` always repairs lost partitions. .NET does that once in each process.
