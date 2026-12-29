# Vector Projections

A `VectorProjection` keeps texts from events, with the vectors that a model makes from them. It needs [pgvector](/documents/pgvector).

snippet: sample_vector_projection

An `Embedder` is an asynchronous function that gets a list of texts and returns a vector for each. It is only called for texts that have changed. Run the projection in the daemon, because every save would wait for an inline one:

```python
store.projections.add(ProductVectors(), ProjectionLifecycle.ASYNC)
```

snippet: sample_vector_projection_search

Each result is a `VectorTextMatch`. If one event does not have all of the text, `map_from_aggregate` makes it from the current state of an aggregate:

```python
self.map_from_aggregate(Note, lambda note: f"{note.title} {note.body}", [NoteWritten, NoteRenamed])
```
