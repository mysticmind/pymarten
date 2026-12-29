# Enriching Events

Events refer to other things by id, and projections often need more than the id. `enrich_with` looks up a document for each event, and hands it to the projection as an event of its own, `References`:

snippet: sample_enrichment

The documents for many events are loaded with one query. If there is none for an id, nothing arrives. `enrich_with_many` is for events that refer to several documents.

For anything else, override `enrich_events`. It gets all events of a batch, and can change their data before they are applied:

```python
@override
async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]]) -> None:
    rates = await fetch_exchange_rates()
    for event in events:
        if isinstance(event.data, OrderPlaced):
            event.data.total_in_euros = event.data.total * rates[event.data.currency]
```

The changes are only seen by this projection, and are not stored.

::: tip
A projection uses the documents as they are now. When they change later, the documents of the projection do not. If they should, build them from the events of both, or use a [composite projection](./composite).
:::
