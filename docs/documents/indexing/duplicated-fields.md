# Duplicated Fields

A duplicated field is also stored in a column of its own. That helps with fields that nearly every query uses, with reports in SQL, and is needed for
`include` in an index:

snippet: sample_duplicated

By default, the column gets an index. `Duplicate` has the details: `indexed=False`, `not_null=True`, or a `type` of PostgreSQL. Queries use the column
without being told.

PyMarten keeps the column up to date. When you add one to a table that has documents, the migration fills it.
