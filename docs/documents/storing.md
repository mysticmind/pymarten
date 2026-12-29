# Storing Documents

`store` saves a document whether it is new or not. To be strict, use `insert` or `update`:

snippet: sample_insert_and_update

`insert` fails with `DocumentAlreadyExistsError` if the id is taken, and `update` with `DocumentNotFoundError` if there is no such
document. The error is raised by `save_changes()`, and nothing is saved then.

All three take several documents, also of different types. `save_changes()` puts them in an order that
[foreign keys](./indexing/foreign-keys) allow.

- To change only some fields, without loading the document, see [Partial updates](./partial-updates-patching).
- To store thousands of documents, see [Bulk insert](./bulk-insert).
- To notice that someone else has changed the document, see [Optimistic concurrency](./concurrency).
