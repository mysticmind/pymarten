# Foreign Keys

A foreign key makes the database check that another document exists:

snippet: sample_foreign_key

The field gets a column and an index. `CascadeAction` says what happens when the other document is deleted or its id changes: `NO_ACTION`, `RESTRICT`, `CASCADE`, `SET_NULL` or
`SET_DEFAULT`. It does not apply to soft deletes. `SET_NULL` empties the column but not the field in the JSON.

You can store documents in any order. `save_changes()` finds one that the keys allow:

snippet: sample_foreign_key_order

A key can also refer to a table of your own, by its column: `ForeignKey("region_id", "public.regions.id")`.
