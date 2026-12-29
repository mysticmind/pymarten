# Archiving Streams

Once an order is done, its events are only of interest to history. Archiving a stream keeps them, but out of the way:

snippet: sample_archive_stream

They are no longer read or projected, unless a [query](./querying#archived-events) asks for them, and nothing can be appended any more: that fails with `ArchivedStreamError`. Documents that were built from them stay.

To undo it:

snippet: sample_unarchive_stream

## As the last event

`archive_stream` happens before new events are written, so it cannot be combined with an append. If there is a projection for the stream, append `Archived` as the last event instead. The projection archives the stream once it has handled the event:

snippet: sample_archived_event

## Partitions

In a large store that archives most of its streams, `StoreOptions(partition_archived_streams=True)` keeps them in partitions of their own, so that they slow nothing down. Each append gets a little slower. The first store with this setting copies the existing events, so do that while nothing else runs.

`strict_stream_ids`, which is on with these partitions, keeps anybody from starting a stream with the id of an archived one.

## Async projections

They do not see events of streams that were archived before the daemon got to them. Set `include_archived_events = True` on those that should.

## Deleting a stream for good

snippet: sample_tombstone_stream

This cannot be undone. Documents that were built from the stream stay, so delete them too if they should go.
