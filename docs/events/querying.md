# Querying Events

## One stream

snippet: sample_fetch_stream

snippet: sample_fetch_stream_state

An `Event` has the `data` and what is known about it: the `sequence` in the whole store, the `version` in its stream, the `timestamp`, and [metadata](./metadata).

## One event

snippet: sample_load_event

## All streams

`query_all_raw_events` has the methods of [queries for documents](/documents/querying/), with the fields of `Event` for conditions:

snippet: sample_query_events

Without a condition on the sequence, the stream or an indexed type, this can be slow in a large store.

`query_raw_event_data_only` looks into the events of one type, and returns only their data:

snippet: sample_query_event_data

It does not find events that are only read as this type because of an [upcast](./versioning), since the database does not have these fields for them.

## Streams

snippet: sample_query_stream_states

## Aggregates of what you have found

`aggregate_to` builds one aggregate from all events of a query, even if they are of several streams:

snippet: sample_aggregate_query

`aggregate_to_many` builds what a [multi stream projection](./projections/multi-stream-projections#looking-at-one-document) would.

## Archived events

They are left out unless you ask for them:

snippet: sample_query_archived

## Totals

snippet: sample_event_statistics

`EventStoreStatistics` is about the whole store. There is an `AggregateStreamStats` for each type of aggregate, whose `longest` streams are `StreamLength` objects. All of these count everything, which can take a while in a large store.
