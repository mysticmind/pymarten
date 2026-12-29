# Type Hierarchies

Classes that share a base class can be stored in one table:

snippet: sample_hierarchy

snippet: sample_register_hierarchy

A query for the base class returns everything, each document as its own class. A query for a subclass returns only that:

snippet: sample_query_hierarchy

Give a mapping instead of a list to choose the names that are stored: `subclasses={Car: "car", Truck: "lorry"}`.

An aggregate can have a class for each of its states, so that a decider sees from the class what is possible. Register the
snapshot first, and then its classes:

```python
store.projections.snapshot(Article, SnapshotLifecycle.INLINE)
store.documents.register(Article, subclasses=[Draft, Published])
```

If a field, rather than the document, has one of several types, see [Union types](./querying/unions).
