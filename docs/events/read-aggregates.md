# Reading Aggregates

| To | Use |
|---|---|
| Get the current state, whatever builds it | `fetch_latest` |
| See an earlier state | `aggregate_stream` |
| Load or query a [snapshot](./projections/aggregate-projections#keeping-it-as-a-document) | `session.load` and `session.query` |

## The current state

snippet: sample_fetch_latest

If the aggregate has an inline snapshot, this loads it. An async one is completed with the events that it does not reflect yet. Without either, it is built from the events. `fetch_latest_json` returns text, for a web API that passes it on.

## Earlier states

`aggregate_stream` applies the events of the stream, up to a version or time if you like:

snippet: sample_aggregate_stream

You can go on from a state that you have:

snippet: sample_aggregate_stream_from

If an event has deleted the aggregate, `aggregate_stream_to_last_known` returns it as it was just before:

snippet: sample_last_known

## With pending events

`project_latest` returns the aggregate as it will be once the session is saved. This is useful for the response to a command:

snippet: sample_project_latest

## Why is it wrong?

`step_through` applies events one by one, and returns an `AggregateStep` for each, with the state before and after:

snippet: sample_step_through

For documents that are built from many streams, use [`step_through_all`](./projections/multi-stream-projections#looking-at-one-document).
