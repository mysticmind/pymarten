# Store Options

`StoreOptions` is a frozen dataclass, so it can be shared, and changed copies are made with `dataclasses.replace`. A module for the store keeps everything in one place, also for the [command line](./cli):

snippet: sample_store_module

What concerns single document types, events and projections is registered with `store.documents`, `store.events` and `store.projections` before the store is used.

## Where to read about each option

| Option | See |
|---|---|
| `schema`, `event_schema`, `auto_create`, `schema_role` | [Database management](/schema/) |
| `schema_objects`, `extensions` | [Your own database objects](/schema/extensions) |
| `document_defaults` | [Documents](/documents/) |
| `hilo` | [Document identity](/documents/identity#numbers) |
| `json` | [JSON](./json) |
| `initial_data` | [Initial data](/documents/initial-data) |
| `ngrams_without_accents` | [Full text search](/documents/full-text#parts-of-words) |
| `tenancy`, `tenant_id_style`, `allow_default_tenant`, `partition_tenants`, `row_level_security` | [Tenants in shared tables](/documents/multi-tenancy) |
| `listeners`, `async_listeners` | [Listeners](/listeners) |
| `telemetry` | [OpenTelemetry](/otel) |
| `command_timeout`, `pool_size`, `check_connections_after`, `read_from`, `translate_error` | [Connections](./connections) |
| All that is about events | [Configuring the event store](/events/configuration) |

The [reference](/reference/store#storeoptions) has every option with its default.
