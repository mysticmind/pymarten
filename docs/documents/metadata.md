# Metadata

Marten records when each document was last changed, its version, and the name of its class. More can be switched on for each type:

snippet: sample_metadata_registration

To see it on the document and use it in queries, annotate a field with `Metadata`. That switches it on as well:

snippet: sample_metadata_fields

For the version, see [Optimistic concurrency](./concurrency).

| Metadata | What it is |
|---|---|
| `LAST_MODIFIED`, `CREATED_AT` | Times, as the database has them |
| `LAST_MODIFIED_BY` | From `session.metadata.last_modified_by` |
| `CORRELATION_ID`, `CAUSATION_ID` | From the session. In a trace of [OpenTelemetry](/otel), they are set for you |
| `HEADERS` | A dictionary for anything else |
| `TENANT_ID` | See [Tenants in shared tables](./multi-tenancy) |
| `DELETED`, `DELETED_AT` | See [Soft deletes](./deletes#soft-deletes) |
| `DOTNET_TYPE`, `STORED_TYPE` | The class of the document, in .NET and in a [hierarchy](./hierarchies) |

`SessionMetadata` holds what the session records with every change, for [events](/events/metadata) too:

snippet: sample_session_metadata

## Reading it

`metadata_for` returns the `DocumentMetadata` of a stored document, whether or not its class has fields for it:

snippet: sample_metadata_for

Conditions use the annotated fields. For the times, there are also methods that need none, `modified_since`, `modified_before`, `created_since` and `created_before`:

snippet: sample_query_metadata

`informational=False` leaves out the columns for the last change, the version and the class. That makes the table smaller, if you
need none of them.
