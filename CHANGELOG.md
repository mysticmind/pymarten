# Changelog

What has changed for users of PyMarten. [Versions and Changes](https://mysticmind.github.io/pymarten/versions) says what
can change from one version to the next.

## Unreleased

### Fixed

- `order_by` with a field that has one of several types, such as `Card | Cash`, says what to do instead. It failed with
  an error of SQLAlchemy.
- `ParkedIdentitiesCheck` says "1 document is parked", not "1 documents are parked".

### Faster

- Decisions by tags need less work in Python. The text of a query for tags is made once for each kind of query, and a
  connection watches for lost answers with one timer instead of one for each answer. In our benchmark, one process makes
  about 7% more decisions with 10 at once. One at a time, there is no difference.

## 0.1.0a7 (2026-12-31)

### Added

- PyMarten notices when a projection has changed, but its `version` has not. `projections fingerprint` compares the
  projections with a file in your repository, without a database. With `StoreOptions.track_definitions`, the database
  remembers them, and a daemon or a save warns, or refuses to run the projection until it is rebuilt or the change is
  accepted. See [Noticing changes](https://mysticmind.github.io/pymarten/events/projections/definitions).
- `store.events.cache_by_tags(Enrollment)` remembers the state of decisions by tags in the process. If the same `TagQuery`
  comes again and nobody else has added events, no old ones are read. In our benchmark, a decision based on 2,000 events
  then takes 2 ms instead of 23, including the save. With 20 events, it makes little difference. Conflicts are found as
  before. `EventBoundary.events` is not available for such types. See
  [Remember the state of decisions by tags](https://mysticmind.github.io/pymarten/events/optimizing#remember-decisions).

### Faster

- A `FlatTableProjection` is rebuilt within the database, without reading the events into Python. In our benchmark, that
  is about 30 times as fast. If a projection does something that only Python can, such as calling a function, its
  events are read as before, and the log says why.
- Several events for the same row of a flat table are written at once. Saving 200 events for 20 rows takes less than half
  as long, and so does the daemon's work. Set `event_by_event = True` if a trigger has to see every event.
- Finding events by tag no longer reads the whole event table while PostgreSQL has no statistics about it, such as just
  after an import. With 42,000 events, that took 24 ms, and now takes less than one. With statistics, it is about as fast
  as before. This is for `TagStorage.TABLES`, the default; `HSTORE` did not have this problem.

### Fixed

- A decision by tags that also archives a stream it is based on no longer fails with `TagConcurrencyError` for that
  reason. This happened if one of its tags had never been used.
- With `cache_for_writing`, an event that was marked as skipped could still count in an aggregate that the process
  remembered.

## 0.1.0a6 (2026-12-30)

### Added

- A projection can be rebuilt one document after the other with `RebuildStrategy.BY_IDENTITY`. In our
  benchmark, that takes half as long for streams of 200 events, and as long as before for streams of 10. A rebuild that was interrupted can go on with `resume_rebuild`, here or in .NET.
  `rebuild_plans` tells how far it is, and `abandon_rebuild` gives it up. The command line has `--resume` and
  `--abandon` for `projections rebuild`.
- `shard_count` lets several processes share the work of one async projection. Each shard has its share of the streams,
  and the processes divide the shards evenly. Daemons of .NET Marten 10.8 can take part. See [Several shards](https://mysticmind.github.io/pymarten/events/projections/async-daemon#several-shards).
- A daemon refuses to run a projection while a rebuild by identity of .NET Marten 10.8 is unfinished, with
  `RebuildIncompleteError`. Otherwise it would apply events twice.
- Patches can change what is under a dictionary key that contains a dot, such as `"north.east"`.

### Changed

- A field that is marked with a class, such as `Annotated[StudentId, EventTag]`, is refused. Before, a marker without
  brackets had no effect, and the event did not get its tag. Write `EventTag()`.

- PyMarten follows .NET Marten 10.8, which is not final yet; this version is tested with `10.8.0-alpha.3`. If you share
  a database with .NET Marten 10.7, stay with `0.1.0a5`.
- **Update the schema** of a database that PyMarten or Marten 10.7 has made, with `pymarten db-apply`, or let the store do it with `AutoCreate.CREATE_OR_UPDATE`. Three of the functions for patches are
  newer. With `TagStorage.HSTORE`, the index of the tags gets another setting, which makes finding new events faster.
  Nothing is built again. .NET Marten 10.7 would put both back if it updates the schema.

### Faster

- Most saves take one trip to the database instead of two: the end of the transaction is sent together with the last
  statements. PostgreSQL skips it if one of them fails. That is the case for appending events, for decisions by stream
  or by tags, for storing and deleting documents without optimistic concurrency, and for inline snapshots. A save that
  can still be refused by PyMarten, or that somebody else takes part in, ends its transaction separately as before.

### Fixed

- Appending to one stream from several places at once failed with `ConcurrencyError` if the database has
  `default_transaction_isolation` set to more than `read committed`. Transactions of sessions and projections no longer
  depend on that setting.

- When a daemon in mode `HOT_COLD` has stopped, others can take over at once. Before, that could take a moment longer,
  until PostgreSQL noticed that its connection was closed.

## 0.1.0a5 (2026-12-30)

### Faster

- Decisions by tags take three trips to the database instead of seven. In our benchmark, with the database on the same
  machine, that makes them about 1.25 times as fast. Other saves of events with tags for one stream take two trips
  instead of three.
- Finding events by tag is about 1.3 times as fast. It takes one trip instead of two.
- Reading events no longer parses their JSON twice.
- Rebuilds are about 1.6 times as fast. The daemon no longer copies events that only one projection gets, and a rebuild
  loads 2000 at once instead of 500, or four times the `batch_size` that you have set for the daemon.

### New

- PyPI shows the provenance of the files: a signed statement that they were built from this repository.
- A page about [performance](https://mysticmind.github.io/pymarten/performance), next to .NET Marten and `eventsourcing`.
- A page for those who [come from MongoDB](https://mysticmind.github.io/pymarten/coming-from-mongodb), and one about
  [JSONB](https://mysticmind.github.io/pymarten/documents/jsonb), on which everything is built.

## 0.1.0a4 (2026-12-30)

### Faster

- Loading and storing documents takes fewer trips to the database. In our benchmark, with the database on the same
  machine, about 1.6 times as many documents are loaded per second, and 1.2 times as many stored.
- Events for several streams in one `save_changes` are sent together. The further away the database is, the more this
  helps.
- The daemon loads the next events while it applies those before, if a connection is free.
- Commands read the version and the events of a stream in one trip, if the aggregate is built from its events each time.

### Fixed

- A decision by tags now notices the events of sessions that were opened for other tenants, if only the documents have
  tenants and the events are shared. Before, both saves went through. Marten 10.8 has the same fix. Next to .NET Marten
  10.7, a conflict between both languages can still be missed in this setup, unless the session has no tenant.

### Changed

- If the server ends the connection while a single document is saved, the error is `psycopg.OperationalError`. It was
  `AdminShutdown`, which is a subclass, so code that catches `OperationalError` handles both.

### Documentation

- This changelog, a guide to contributing, and what can change between versions.

## 0.1.0a3 (2026-12-29)

- The daemon handles about twice as many events per second in our benchmark, and large queries read about three times as
  many documents.
- If an enum with text values cannot be stored, the error names the setting that allows it.
- A sample of a [web service with FastAPI](https://mysticmind.github.io/pymarten/tutorials/fastapi).

## 0.1.0a2 (2026-12-29)

- The page on PyPI has the logo and a link to the documentation. The library is the same as in 0.1.0a1.

## 0.1.0a1 (2026-12-29)

- The first release: documents, events, projections, the async daemon, multi-tenancy, migrations and a command line, on
  the same tables as .NET Marten 10.7.
