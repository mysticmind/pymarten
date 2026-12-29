# Aggregates

An aggregate is a Pydantic model that knows how to apply events to itself. There are two ways to write it.

## One method for all events

snippet: sample_decider_state

This is `evolve` as in [deciders](../deciders), and suits `match`. It can also be an ordinary method that changes the model, `def evolve(self, event)`. If it must look something up, write `async def evolve_async(self, event, session)`.

## One method for each event

With these events:

snippet: sample_trip_events

snippet: sample_self_aggregate

- `create` makes the aggregate from its first event. Without it, the model needs defaults for all fields but the id.
- Methods with `@applies` change it, or return the next one.
- `should_delete` says whether an event deletes it.

The names of the `@applies` methods do not matter. The annotation decides which events they get: `Travelled`, or `Event[Travelled]` with metadata. A method for a base class gets all events derived from it.

## Without storing it

`aggregate_stream` and `fetch_latest` build it whenever you [ask](../read-aggregates). Announcing it is optional, but finds mistakes when the application starts:

snippet: sample_live_aggregation

## Keeping it as a document

A snapshot is a document that you can load and query like any other:

```python
store.projections.snapshot(Trip, SnapshotLifecycle.INLINE)
```

snippet: sample_read_snapshot

If it needs indexes, [register the document type](/documents/) after the snapshot. A field `version` gets the version of the stream. Do not store snapshots yourself: the next event would overwrite them.

Streams that exist already get their document when the next event is appended, or when you [rebuild](./rebuilding) the projection.
