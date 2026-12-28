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
| Daemon | 317 | 339 | 22 |
| Event sourcing | 1595 | 1629 | 34 |
| Events partitioned by tenant | 241 | 251 | 10 |
| LINQ | 1035 | 1059 | 24 |
| Documents | 1090 | 1100 | 10 |
| Core | 420 | 429 | 9 |
| Multi-tenancy | 216 | 219 | 3 |
| Stress | 8 | 8 | 0 |
| Value types | 183 | 184 | 1 |
| Patching | 102 | 104 | 2 |
| Several hosts | 4 | 4 | 0 |
| Extensions: vectors, PostGIS, TimescaleDB | 85 | 88 | 3 |

That is 118 open. Many of them are the differences listed below.

## The last batch

- `FullTextIndex(sql="...")` is over an expression of your own, like `DocumentConfig` in .NET. Searches use it, too.
- `query.to_command("count")`, `"exists"` and `"first"` show what these methods run. The methods run the same statement.
- `SingleServer(dsn, new_databases=NewDatabase(...))` sets the owner, encoding, locale, template, tablespace, connection
  limit and timeout of the databases that it creates. There is no callback like `OnDatabaseCreated`, and nothing like
  `DropExisting`, because losing data by starting an application is not worth it.
- Projections can have a `batch_size` of their own, like subscriptions.
- Changes of the schema are logged by `pymarten.schema`, with their SQL on the level DEBUG.
- With several databases, a daemon in mode `HOT_COLD` takes one lock for each of them, as .NET does. Before, it took one
  for each projection, so daemons of .NET and Python did not notice each other there.
- `add_tenants` takes the lock under which .NET 10.7 makes partitions for tenants, so both can add the same one at once.
- `StoreOptions.read_from` is tested with a primary server and a standby that lags behind it.

## Where to go on

The remaining tests are mostly the differences below. The others are rather about how .NET does something, such as how
many round trips a batched fetch takes.

What was put off: the user guide, a license, and checks on GitHub.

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
- With `partition_events_by_tenant`, a daemon runs nothing before there is a tenant. .NET runs one shard for the store
  until then, which has no events.
- `MultiDatabaseStore.add_tenant` always repairs lost partitions. .NET does that once in each process.
