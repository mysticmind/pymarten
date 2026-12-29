# Event Projections

An `EventProjection` does something for each event:

snippet: sample_event_projection

A method with `@projects` can return a document, which is stored, or work with the session, or both. It can be asynchronous. The session belongs to the save that is under way, so do not save it, and do not append events with it.

- `tracks_documents = True` lets `session.load` see what methods have stored for earlier events of the same batch.
- `teardown_documents()` returns the types that a rebuild empties first. Override it if methods store other types than they return.
- `enrich_events` can add to the events before they are handled.

If a document depends on several events, a [single](./single-stream-projections) or [multi stream projection](./multi-stream-projections) is usually simpler.
