# Bulk Insert

`bulk_insert` stores many documents much faster than a session, with the `copy` command of PostgreSQL. They can come from a generator,
also an asynchronous one, and need not fit into memory:

snippet: sample_bulk_insert

Either all are stored or none. `BulkInsertMode` decides what happens to those that are there already:

| Mode | Existing documents |
|---|---|
| `INSERTS_ONLY` | The whole insert fails. This is the default, and the fastest |
| `IGNORE_DUPLICATES` | Are kept as they are |
| `OVERWRITE_EXISTING` | Are replaced |
| `OVERWRITE_IF_VERSION_MATCHES` | Are replaced if the new ones have the version that is stored, and kept otherwise |

snippet: sample_bulk_insert_mode

Pass your own `connection` to make it part of your transaction. [Listeners](/listeners) are not told about these documents. For events,
see [Bulk appending](/events/bulk-appending).
