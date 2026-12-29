# Deleting Documents

snippet: sample_delete

`delete_where` needs at least one condition. For every document, pass `sqlalchemy.true()`.

## Soft deletes

If a type is registered as `soft_deleted`, its documents are only marked as deleted, and queries leave them out:

snippet: sample_soft_deletes

Fields with the names `deleted` and `deleted_at` show the mark on the document. Neither is needed:

snippet: sample_soft_deleted_model

snippet: sample_soft_delete

`session.load` still returns a deleted document, as in .NET. Storing it again brings it back.

Search by the time of deletion with `deleted_since` and `deleted_before`:

snippet: sample_deleted_since

To delete them for good:

snippet: sample_hard_delete

If many documents are deleted but kept, `partition_by=Metadata.DELETED` moves them to a [partition](./partitions) of their own.
