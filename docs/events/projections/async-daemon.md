# The Async Daemon

The daemon runs async projections and [subscriptions](../subscriptions) in the background. Use it as a context manager:

snippet: sample_daemon

Events are applied in order, each exactly once. The progress is saved in the same transaction as the documents.

## Where to run it

| `DaemonMode` | Meaning |
|---|---|
| `SOLO` | This is the only process with a daemon. This is the default, for development |
| `HOT_COLD` | Several processes have one. Each projection runs in one of them, and moves to another if that stops |

It can run inside your web application, or in a process of its own with [`pymarten projections run`](/configuration/cli).

## Several shards

In mode `HOT_COLD`, a projection usually runs in one process at a time. If that cannot keep up, give the projection a `shard_count`. Each shard has a share of the streams, and the processes divide the shards evenly among themselves:

snippet: sample_shard_count

The number must be a power of two, up to 1024. Every shard reads all events and picks its own, so it helps where applying events is the slow part. In one process alone, it gains little.

In our measurement, with some work for each event and the database on the same machine with four cores, two processes were about 1.5 times as fast as one. Four were hardly faster than two. Start with a small number, and measure.

A daemon in Python gives shards away when another one has at least two fewer. Daemons of .NET can run shards too, but do not take part in this: in mode `HotCold`, the first one usually takes all that are free.

This is for async projections whose documents have the ids of their streams: snapshots, `SingleStreamProjection`, and a `MultiStreamProjection` with nothing but `identity_from_stream`. It does not go together with `partition_events_by_tenant`.

::: warning The number cannot change in place
Events would be applied twice. Shards of another number refuse to start with `ShardCountError`, also between .NET and Python. Deploy the new number everywhere and [rebuild](./rebuilding) the projection, or raise its [version](./versioning).
:::

## Options

snippet: sample_daemon_options

[`DaemonOptions`](/reference/daemon#daemonoptions) also has:

- `fast_polling` and `slow_polling`: how soon it looks for events after finding some, or none
- `only`: the names of what to run here, if something else runs the rest
- `side_effects=False`: lets a new version catch up quietly
- `park_failures`, `max_parked`, `parked_trip_minimum`, `parked_trip_fraction` and `heartbeat`: see [Failures](./failures)
- `drain_timeout`: how long stopping waits for work that is under way
- `lock_id`: the same in all processes that share the work

## Doing things once

snippet: sample_daemon_tasks

`catch_up` suits scripts and tests. For the rest, see [Rebuilding](./rebuilding).

## Starting and stopping

snippet: sample_start_and_stop_projection

Instead of `async with`, you can also call `daemon.start()` and `daemon.stop()`. The latter finishes the work that is under way, and lets other processes take over.

## Where to begin

`start_from` of a projection or subscription is a `StartFrom`:

| Value | Begins with |
|---|---|
| `StartFrom.beginning()` | The first event of all. This is the default |
| `StartFrom.first_run()` | What is appended after it first runs. The database remembers where that was |
| `StartFrom.present()` | What is appended while a daemon runs it |
| `StartFrom.sequence(4711)`, `StartFrom.time(...)` | The events after this number, or since this time |
| `StartFrom.after_inline()` | Where the projection stopped being inline, so that it need not be rebuilt |
| `StartFrom.prior_version("...")` | Where the version before this one is |

It only matters until there is some progress. A floor in the database wins over it, and holds for rebuilds too:

snippet: sample_projection_floor

## How far is it?

`projection_statuses` returns a `ProjectionStatus` with the `ShardState` of each projection in this process:

snippet: sample_projection_statuses

`projection_progress` reads what all daemons have noted in the database, also those of .NET. A `ProjectionProgress` with a `ProjectionFailure` tells why it does not go on:

snippet: sample_projection_progress

And this is how much is left:

snippet: sample_projection_backlog

See also [Health checks](/health) and [OpenTelemetry](/otel).

## Gaps and late events

Sequence numbers are given out before events are committed, so there can be gaps. The daemon waits until nothing can arrive in a gap any more, which it finds out from PostgreSQL. A transaction that stays open for long holds it up. You can:

- let PostgreSQL end such transactions, with `idle_in_transaction_session_timeout`. This is best.
- name advisory locks that something else holds for long in `unrelated_locks`, such as those of an outbox.
- set `skip_live_gap_after`, and accept that projections can miss events. Then also set `StoreOptions.late_events`. With `LateEventDetection`, the daemon looks for such events, logs them, and builds the documents of their streams again.

`stale_gap_after` says how long to wait before asking, and `skip_retention` how long to keep notes about gaps.

For the first daemon of a large event store, you can skip the search for gaps. Do this while nothing is appended. The methods return a `HighWaterPreview`, and a `HighWaterAdvance` with its `AdvanceOutcome`:

snippet: sample_high_water

## Repairing progress

After restoring only a part of a backup, progress can be ahead of the events. And once a projection is gone, its progress can go too:

snippet: sample_correct_progress
