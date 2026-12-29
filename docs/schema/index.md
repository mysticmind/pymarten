# Database Management

PyMarten knows which tables, indexes and functions your configuration needs. `auto_create` says what it may do if the database lacks something:

| `AutoCreate` | Missing tables | Existing tables |
|---|---|---|
| `NONE` (default) | An error | Checked, never changed |
| `CREATE_ONLY` | Created | Checked, never changed |
| `CREATE_OR_UPDATE` | Created | Updated |
| `ALL` | Created | Also dropped and made again if they cannot be updated, **without their documents** |

It happens when something is first used. If it does not fit and may not be changed, you get a `SchemaMismatchError` that lists what is missing.

::: danger `CREATE_OR_UPDATE` also removes
It drops columns and indexes that the configuration no longer has, as in .NET. If you remove `soft_deleted`, deleted documents come back. If you change `tenancy` back to `SINGLE`, the documents of all tenants are mixed for good. Name indexes that you made yourself in `ignored_indexes`, or for events in `ignored_event_indexes`.
:::

- `schema` is where the tables are, `public` by default. Events can have an `event_schema`, and each document type a `schema`.
- `schema_role` is a role that owns everything and makes the changes, so that the user of the connection need not.

In production, consider [migrations](./migrations) instead.
