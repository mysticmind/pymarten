# A Pool of Databases

A `DatabasePool` shares out tenants among several databases. In the one it gets, each tenant has [partitions](/documents/multi-tenancy#partitions) of its own. This is the sharded tenancy of .NET, with the same tables:

snippet: sample_database_pool

A new tenant gets its database with its first session, or with `add_tenant`, and keeps it.

| `TenantAssignment` | Chooses |
|---|---|
| `HashAssignment` | By a hash of the name. This is the default |
| `SmallestDatabase` | The database with the fewest tenants, or the smallest by your own measure |
| `ExplicitAssignment` | Nothing. Only tenants that were added with `add_tenant` are accepted |

This one measures connections instead of tenants:

snippet: sample_tenant_assignment

- `add_database` adds a database at any time. Tenants stay where they are.
- `mark_full` gives a database no more tenants.
- `pooled_databases` returns a `PooledDatabase` for each, with the number of its tenants.
- `disable` and `enable` keep a tenant out for a while, and let it in again. `disabled()` lists those that are out.
- `assign(tenant, identifier)` and `forget(tenant)` only change the list of tenants, and neither make nor drop partitions.

::: danger
`remove_tenant` deletes all data of the tenant. Naming another database in `add_tenant` for one that has a database already does not move its data.
:::
