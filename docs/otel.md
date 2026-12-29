# OpenTelemetry

PyMarten reports to [OpenTelemetry](https://opentelemetry.io) under the name `Marten`, with the metrics and spans of .NET. It only depends on the API, so nothing happens until your application sets up the SDK.

snippet: sample_telemetry

| Option of `TelemetryOptions` | What it does |
|---|---|
| `track_connections` | A span for each session: `TrackLevel.NONE` (default), `NORMAL`, or `VERBOSE` with an entry for each document and event |
| `event_counters` | Count appended events as `marten.event.append` |
| `fetch_for_writing_metrics` | Measure how many events `fetch_for_writing` had to apply, as `marten.fetch_for_writing.events_replayed` |

The daemon always reports: what projections have done, how far they are behind, and how many documents are parked.

Within a trace, a session begins with the id of the trace as its correlation id, and that of the span as its causation id. If [metadata](/events/metadata) is recorded, you can go from an event to the trace that caused it.
