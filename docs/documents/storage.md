# Database Storage

Each document type has a table such as `mt_doc_customer`, with the id, the document in the [`jsonb`](./jsonb) column `data`, and columns for
[metadata](./metadata), [duplicated fields](./indexing/duplicated-fields) and the like. All of it
is the same as in .NET.

snippet: sample_storage_settings

`storage_parameters` are those of PostgreSQL. A `fillfactor` below 100 helps tables whose documents change often. If .NET uses another class name,
`dotnet_type` gives it in full: `"Shop.Customer, Shop"`.

`describe_documents` returns a `DocumentUsage` for each type, with a `StoredIndex` for each index. This does not need the database:

snippet: sample_describe_documents

See [Schema](/schema/) for how tables are created and changed.
