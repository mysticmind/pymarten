# Multi-Tenancy

Choose how far apart tenants are to be:

| Way | How | Good for |
|---|---|---|
| [Shared tables](/documents/multi-tenancy) | A column with the tenant, `TenancyStyle.CONJOINED` | Many small tenants |
| [Partitions](/documents/multi-tenancy#partitions) | A part of each table for each tenant | Large tenants, or when they must be easy to remove |
| [Databases](./database-per-tenant) | A database for each tenant, or a few for groups of them | Strict separation, or different places |
| [A pool](./database-pool) | Several databases, each with partitions for its tenants | Very many tenants |

In all of them, a session is for one tenant: `store.lightweight_session(tenant="acme")`.

`TenantIdStyle` decides whether `Acme` and `acme` are the same. It must be as in .NET.

Tenants can be disabled in the ways that keep a table of them. Their sessions then fail with `DisabledTenantError`, and those of unknown tenants with `UnknownTenantError`.
