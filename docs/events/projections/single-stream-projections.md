# Single Stream Projections

A `SingleStreamProjection` builds one document for each stream, like an [aggregate](./aggregate-projections), but the document need not know its events:

snippet: sample_single_stream_projection

The methods are those of aggregates, with the document as another parameter. `apply_metadata` is called after each event, whatever its type.

## One method for all events

Override `evolve` instead. It gets the document so far, the id and the event, and returns the next document, or `None` to delete it:

snippet: sample_explicit_projection

`evolve_async` also gets a session to look something up. For many events, [enriching](./enrichment) is faster.

## Deciding what happens to the document

`determine_action` takes all new events of a document at once, and returns an `ActionType` with it. This suits documents that are [soft-deleted](/documents/deletes#soft-deletes) and can come back:

snippet: sample_determine_action

snippet: sample_register_determine_action

`determine_action_async` also gets a session.
