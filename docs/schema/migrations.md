# Schema Migrations

For production, leave `auto_create` at `NONE`, and update the database when you deploy. Register everything first, and then:

snippet: sample_migrations

- A `Migration` has the statements, those that undo them, and whether it only creates things. It is false if there is nothing to do.
- `write_migration_file` writes `2.customers.sql`, and `2.customers.drop.sql` to undo it. That cannot bring back data that was dropped.
- If a migration fails, it changes nothing, and raises `SchemaMigrationError`.
- With several databases, `apply_all_configured_changes_to_databases()` updates one after the other.

None of these need the store to be open. They do need the right to create temporary tables, which users have by default. The [command line](/configuration/cli) has the same as `db-apply`, `db-patch` and `db-assert`.

For an empty database, this writes everything:

snippet: sample_database_script

## Indexes on large tables

Creating an index blocks those who write. With `Index(..., concurrent=True)`, it is built without that, after everything else. Only `apply_all_configured_changes_to_database()` does this.
