# Tenants in Shared Tables

With `TenancyStyle.CONJOINED`, tenants share tables, and a column tells whose each document is:

snippet: sample_conjoined

- `tenancy` in `register` makes an exception for one type.
- `tenant_id_style` says whether the case of tenant ids matters. It must be the same as in .NET.
- A session that uses multi-tenant documents needs a tenant. For documents that belong to nobody in particular, there is `DEFAULT_TENANT`. With `allow_default_tenant=False`, using that fails with `DefaultTenantError`.

Every session is for one tenant, and only sees its documents:

snippet: sample_tenant_sessions

Queries can look at others if you say so:

snippet: sample_query_tenants

`start_indexes_by_tenant` puts the tenant first in the indexes of a type, which helps if there are many small tenants.

## Let PostgreSQL check it

With row level security, PostgreSQL itself keeps documents apart, also from SQL of your own that forgets to:

snippet: sample_row_level_security

Connect as a role that is not a superuser, because those see everything. Events have no such policy.

## Partitions

`StoreOptions.partition_tenants` splits the tables of all multi-tenant documents. With `ManagedTenantPartitions`, each tenant has a partition of its own:

snippet: sample_tenant_partitions

Add tenants before they store anything, at any time. For others, saving fails with `UnknownTenantError`. A `TenantTable` is a table of yours that gets the same partitions. `store.fetch_tenants()` lists who has one.

## Removing a tenant

snippet: sample_delete_tenant

With partitions, this is faster:

snippet: sample_remove_tenants
