# Vectors

To search by meaning, store vectors that a model made from the text. This needs the extension [pgvector](https://github.com/pgvector/pgvector) on the server,
which the index switches on.

snippet: sample_vector_document

snippet: sample_vector_index

`vector_search` returns a `VectorMatch` for each document, the closest first:

snippet: sample_vector_search

The `VectorDistance` must be that of the index for PostgreSQL to use it: `COSINE` by default. `m` and `ef_construction` of `VectorIndex` are the settings of its
HNSW index.

## Together with words

`hybrid_search` combines a [text search](./full-text) with a vector search, and ranks documents by their places in both:

snippet: sample_hybrid_search

The `score` of a `HybridMatch` only means something in comparison to others of the same search. `candidates` says how many documents of each search are considered, and a larger `k`
makes the first places count less.

## From events

A [`VectorProjection`](/events/projections/vectors) keeps vectors for texts in events, and only calls the model for those that have changed.
