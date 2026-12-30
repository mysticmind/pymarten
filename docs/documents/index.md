# PyMarten as Document DB

A document is a Pydantic model with an `id`. PyMarten stores it as [`jsonb`](./jsonb) in a table for its type, and creates that when it is first
needed.

snippet: sample_document

Anything that Pydantic can turn into JSON works: nested models, lists, dictionaries, enums, dates, decimals, unions. Fields with
`@computed_field` are stored too, so that queries can use them, and calculated again when the document is read.

snippet: sample_store

What a document type needs beyond that is registered before it is used, with `store.documents.register`:

| Setting | See |
|---|---|
| `alias`, `schema`, `dotnet_type`, `storage_parameters` | [Database storage](./storage) |
| `id_field`, `identity_key`, `hilo` | [Document identity](./identity) |
| `soft_deleted` | [Deleting documents](./deletes) |
| `concurrency`, `version_field` | [Optimistic concurrency](./concurrency) |
| `metadata`, `informational` | [Metadata](./metadata) |
| `subclasses` | [Type hierarchies](./hierarchies) |
| `indexes`, `gin_index`, `ignored_indexes` | [Indexes](./indexing/) |
| `duplicated` | [Duplicated fields](./indexing/duplicated-fields) |
| `foreign_keys` | [Foreign keys](./indexing/foreign-keys) |
| `partition_by` | [Partitions](./partitions) |
| `tenancy`, `row_level_security`, `start_indexes_by_tenant` | [Tenants in shared tables](./multi-tenancy) |

`document_defaults` has settings for all types that do not say otherwise:

snippet: sample_document_defaults
