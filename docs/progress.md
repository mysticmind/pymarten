# Where the work stands

Paused on 2026-12-28, on the local branch `event-append`. Nothing has been pushed.

## What works

The document store and the event store can both be used: documents, queries, events, projections, the async daemon,
tags and boundaries (DCB), natural keys, multi-tenancy, schema migrations and the command line. The tests compare with
Marten 10.7.0. What differs from .NET on purpose is listed in [design.md](design.md).

## Parity with the tests of .NET Marten

Counted without the tests that only concern .NET. Those are in `tests/parity/plan.toml`, each with a reason.

| Tests | Covered | Of | Open |
|---|---|---|---|
| Daemon | 245 | 410 | 165 |
| Event sourcing | 1515 | 1645 | 130 |
| Events partitioned by tenant | 189 | 285 | 96 |
| LINQ | 1002 | 1074 | 72 |
| Documents | 1052 | 1121 | 69 |
| Core | 383 | 446 | 63 |
| Multi-tenancy | 191 | 223 | 32 |
| Stress | 0 | 30 | 30 |
| Value types | 183 | 194 | 11 |
| Patching | 102 | 109 | 7 |
| Several hosts | 0 | 4 | 4 |

That is 679 open. Some of them only concern .NET, but are not recorded as such yet.

## The last batch

- Projections can bring their own tables, functions and sequences, with `schema_objects`.
- An aggregate without an `id` can be announced with `live_stream_aggregation`.
- A version that only the index on the events finds taken is a `StreamVersionError`, not an error of PostgreSQL.
- Parked documents show their natural key.

## Where to go on

1. The rest of the event sourcing tests. Real gaps among them: rewinding a projection (only subscriptions can be
   rewound), and holding or waiting for the replay or discard of parked documents on the command line.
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
