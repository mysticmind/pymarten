# Events of Tenants

With `TenancyStyle.CONJOINED`, each session appends to the streams of its tenant, and only sees these. Tenants can use the same ids for their streams. Queries for events have `for_tenants` and `for_all_tenants`, as [those for documents](/documents/multi-tenancy).

Projections build documents for each tenant separately, except for a multi stream projection that calls [`across_tenants` or `roll_up_by_tenant`](./projections/multi-stream-projections#tenants).

## Streams that all tenants share

A price list or a catalogue may be the same for everybody:

snippet: sample_global_aggregate

snippet: sample_register_global_aggregate

Every stream that gets an event of such an aggregate then belongs to all tenants, so use these events for nothing else. Methods that only take the id of a stream need the default tenant:

snippet: sample_read_global_stream

## Partitions

`partition_events_by_tenant=True` gives each tenant partitions for its events, and a sequence of its own:

snippet: sample_tenant_partitions

No tenant then waits for the events of another. The daemon keeps the progress of each projection for every tenant, and `daemon.rebuild(Order, tenant="acme")` rebuilds the documents of one. Whatever takes a sequence number needs to know the tenant too.

An event store that has events cannot be split. `ConjoinedToPartitionedMigration` copies it into another schema or database, one tenant after another, with all sequence numbers:

snippet: sample_migrate_to_partitions

`build_plan` returns a `TenantToMigrate` for each tenant, and `execute` a `TenantMigrationResult`. Stop everything that appends before you begin. If it is interrupted, run it again. If it cannot copy the events of a tenant, it raises `EventMigrationError`.
