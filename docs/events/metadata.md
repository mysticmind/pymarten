# Metadata

Each event has a sequence number, a version, an id and a timestamp. More can be recorded:

snippet: sample_event_metadata

The values come from the session, and are the same that [documents](/documents/metadata) use. In a trace of [OpenTelemetry](/otel), the session begins with the id of the trace as the correlation id. For a single event, use [`NewEvent`](./appending#metadata-of-a-single-event).

`event_metadata` can name some of `Metadata.CORRELATION_ID`, `CAUSATION_ID`, `HEADERS` and `LAST_MODIFIED_BY`, which is the user name. All stores that share a schema must agree on them.

The timestamp is the time at which the event was given to the session, from `StoreOptions.clock`. Tests can replace that.
