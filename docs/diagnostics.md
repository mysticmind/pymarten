# Diagnostics

## Queries

`explain` and `to_command` show [what a query does](/documents/querying/sql#looking-at-queries). A session counts its statements, which helps to find those in loops:

snippet: sample_request_count

`describe_index_usage` tells [which indexes are used](/documents/indexing/#are-they-used).

## Configuration

`describe_documents`, `describe_event_store` and `pymarten describe` list what is registered:

snippet: sample_describe_documents

An `EventStoreUsage` has a `ProjectionUsage` for each projection, which tells whether it can [park](/events/projections/failures) documents.

## Events

snippet: sample_event_statistics

`step_through` finds [the event that made an aggregate wrong](/events/read-aggregates#why-is-it-wrong), and the [command line](/configuration/cli) shows it with `projection-run`.

## Logs

PyMarten uses the `logging` module, below the name `pymarten`. The daemon says what it does, and why it waits.

On the level `DEBUG`, `pymarten.sql` has every statement with the time it took, but without the values of its parameters:

```python
logging.getLogger("pymarten.sql").setLevel(logging.DEBUG)
```

Errors of the database have a note with the statement that failed.
