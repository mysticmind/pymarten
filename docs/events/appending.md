# Appending Events

If a rule decides about the events, let [`store.decide`](./deciders) append them. This page has the methods beneath it.

## Starting streams

snippet: sample_start_stream

`start_stream` fails with `StreamAlreadyExistsError` if the id is in use. Pass `None` to get a new one. The `aggregate` is recorded with the stream, for statistics and for projections with a `stream_type`.

## Appending without looking

snippet: sample_append

`append` starts the stream if there is none. It checks nothing else, so this suits events that are true whatever the state is, such as measurements.

## Appending to what you have seen

`fetch_for_writing` returns the aggregate, and makes sure that the stream is still the same when you save:

snippet: sample_fetch_for_writing

`write_to_aggregate` also saves the session at the end of the block:

snippet: sample_write_to_aggregate

After a save, `fast_forward` lets you go on with the stream without reading it again:

snippet: sample_fast_forward

Without new events, the version is not checked. Ask for it if the rest of your changes depends on the stream:

snippet: sample_always_enforce_consistency

## Locking a stream

If many processes change the same stream, conflicts are frequent. Lock it instead, so that the others wait:

snippet: sample_exclusive_writing

If that takes too long, they get `StreamLockedError`.

## Several streams

snippet: sample_fetch_many_for_writing

Each stream keeps its own version check, and all are saved in one transaction.

## Metadata of a single event

`NewEvent` has an event together with metadata of its own, such as the time at which it really happened:

snippet: sample_new_event

## Before and after saving

`pending_streams` has a `PendingAppend` for each stream that is about to change, and `last_appended_position` tells where the last event went. Use that to [wait for projections](./projections/waiting):

snippet: sample_pending_streams
