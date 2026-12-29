# Reading Your Own Writes

Async projections are a moment behind. To show users what they have just changed, wait until the daemon has got to it, in whatever process that runs:

snippet: sample_wait_for_projections

The `ProjectionWait` tells how it ended, with a `WaitOutcome`:

- `REACHED`: the documents are up to date.
- `TIMED_OUT`: it took too long.
- `PAUSED`: the projection has failed, so waiting longer would not help.
- `REBUILDING`: this process rebuilds it.

The events are saved in any case, so do not report an error to the user.

## Across requests

An `EventPosition` can travel as text, for example in a header. The next request can then wait for it, also in another service or in .NET:

snippet: sample_pending_streams

## Waiting for everything

These wait for all events that are stored when they are called, and raise `ProjectionsBehindError` if that takes too long:

snippet: sample_query_non_stale

With `or_stale=True`, the query takes what there is instead.

## Without waiting

`fetch_latest` completes an async snapshot of a single stream with the events that it lacks. See [Reading aggregates](../read-aggregates).
