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
| Daemon | 265 | 390 | 125 |
| Event sourcing | 1562 | 1645 | 83 |
| Events partitioned by tenant | 194 | 285 | 91 |
| LINQ | 1002 | 1074 | 72 |
| Documents | 1052 | 1121 | 69 |
| Core | 383 | 446 | 63 |
| Multi-tenancy | 191 | 223 | 32 |
| Stress | 0 | 30 | 30 |
| Value types | 183 | 194 | 11 |
| Patching | 102 | 109 | 7 |
| Several hosts | 0 | 4 | 4 |

That is 587 open. Some of them only concern .NET, but are not recorded as such yet.

## The last batch

- Async projections can be rewound like subscriptions, and `projections parked --wait` waits for another process.
- `fetch_for_writing` answers at the version of what it has read, also if an event arrives between its reads.
- Tests of the event store, the daemon and events partitioned by tenant. A marker is only given if the test shows the
  same as that of .NET; `audit.py` prints the .NET code behind each marker of a file, to check that.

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
