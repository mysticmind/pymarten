# Database per Tenant

A `MultiDatabaseStore` has the same documents, events and projections in several databases. What finds the database of a tenant is a `Tenancy`:

| `Tenancy` | Databases |
|---|---|
| `StaticDatabases` | Are known in advance |
| `DatabaseTable` | Are listed in a table, so that tenants can be added while the application runs |
| `SingleServer` | Are created on one server when a tenant is first used |
| [`DatabasePool`](./database-pool) | Share out the tenants |

## Known databases

snippet: sample_static_databases

If tenants share a database, they need `TenancyStyle.CONJOINED` to have documents of their own there. A session stays in its database: `session.for_tenant` fails with `WrongDatabaseError` for tenants of others.

`MultiDatabaseDaemon`, which `projection_daemon()` returns, runs a daemon for each database, also for those that are added later. Like a `ProjectionDaemon`, it has `start()`, `stop()` and `catch_up()`.

## One database at a time

`for_tenant` and `databases` return ordinary stores for everything else:

snippet: sample_store_of_tenant

`find_for_tenant` returns `None` for a tenant that is not known, and never creates a database.

## All databases at once

snippet: sample_query_across_databases

Sorting and limits apply to each database, not to all results together.

## Databases in a table

snippet: sample_database_table

`tenants.disabled()` lists those that are disabled.

.NET can use the same table. It contains connection strings with their passwords, so protect it. `remove` and `remove_all` forget tenants, but leave their databases.

## Databases on one server

snippet: sample_single_server

`NewDatabase` says how they are created: the owner, the template, the encoding and so on.

::: warning
A session for any tenant creates a database, so check names that come from outside.
:::

## A way of your own

Derive from `Tenancy`:

| Method | Returns |
|---|---|
| `find(tenant)` | The `TenantDatabase` of a tenant, or `None`. It must not create anything |
| `databases()` | All of them. Daemons call it again and again, to notice new ones |
| `provide(tenant)` | The database for a session. Override it to create one if there is none |
| `planned()` | Like `databases()`, if that creates what is missing. This must not |
| `holds(identifier, tenant)` | Whether a tenant is in a database, as far as that is known already |

Only the first two are needed.
