# Skipping Events

An event that should never have been appended can be left out without deleting it:

snippet: sample_skip_events

Aggregates, projections, subscriptions and `fetch_stream` then ignore it. Documents that were built from it stay as they are, so repair them, here with `rebuild_single_stream`.

For events that a projection cannot handle, see [Failures and parking](./projections/failures).
