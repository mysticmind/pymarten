# Tearing Down

`store.clean` is a `DatabaseCleaner`, for tests and development.

::: danger
It deletes data for good, of all tenants. Stop the daemon first.
:::

snippet: sample_cleaning

`await store.reset_all_data()` deletes all documents and events, and stores the [initial data](/documents/initial-data) again. For the data of one tenant, see [Removing a tenant](/documents/multi-tenancy#removing-a-tenant).

After `delete_all_event_data`, snapshots are still there but their streams are not. Reading an async one then fails with `SnapshotWithoutStreamError`, so delete the documents as well.
