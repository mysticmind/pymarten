# Projections

A projection builds something to read from events. Choose the kind by what it builds:

| Kind | Builds |
|---|---|
| [Aggregate](./aggregate-projections) | The state of one stream, by methods of the model itself |
| [`SingleStreamProjection`](./single-stream-projections) | One document for each stream, by a class of its own |
| [`MultiStreamProjection`](./multi-stream-projections) | Documents from the events of many streams |
| [`EventProjection`](./event-projections) | Whatever a method does for each event |
| [`FlatTableProjection`](./flat) | Rows of an ordinary table, for reports |
| [`VectorProjection`](./vectors) | Vectors of texts, for searches by meaning |
| [Composite](./composite) | Several of these in stages |

Register them before the store is used:

snippet: sample_register_projections

## When it runs

| Lifecycle | Runs | Good for |
|---|---|---|
| `INLINE` | In the transaction that saves the events | Data that must never be behind. Every save waits for it |
| `ASYNC` | Later, in the [daemon](./async-daemon) | Everything else, and documents that many streams change |
| `LIVE` | When asked for, storing nothing | Short streams |

`snapshot` takes a `SnapshotLifecycle`, `add` a `ProjectionLifecycle`.

::: warning
Inline projections of documents that many streams change can make saves wait for each other. Run those in the daemon.
:::

## Settings of all projections

Set these on the class:

| Attribute | Meaning |
|---|---|
| `name` | Under which progress is recorded. It must be unique, and the same in .NET if both run it |
| `version` | See [New versions](./versioning) |
| `start_from` | [Where the daemon begins](./async-daemon#where-to-begin) |
| `stream_type` | Only events of streams that were started for this aggregate. For the daemon only |
| `include_archived_events` | Also events of streams that were archived in the meantime |
| `batch_size` | The most events that the daemon handles at once |
| `schema_objects` | [Tables and the like](/schema/extensions) that this projection needs |

## How .NET names it

Projections of .NET and Python that have the same `name` and version share their progress. See [Sharing a database with .NET](/sharing-with-dotnet#projections).
