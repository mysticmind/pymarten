# FAQ & Troubleshooting

## The database does not match the configuration

`SchemaMismatchError` lists what is missing. Run [`pymarten db-apply`](/configuration/cli), or set [`auto_create`](/schema/). If .NET owns the schema, the registration in Python must be the same as there.

## A condition raises an error about `and`, `or` or `in`

Python does not let libraries change what these do. Write `&`, `|`, `not_(...)` and `col(...).in_([...])`; see [Conditions](/documents/querying/operators).

## My editor does not know `.in_` or `.is_`

It takes `c.city` for a `str`. Write `col(c.city)`.

## A query with SQL finds nothing

The JSON has the names of .NET: `data ->> 'CustomerId'`, not `customer_id`. See [JSON](/configuration/json).

## Documents of an async projection do not appear

- Is a [daemon](/events/projections/async-daemon) running?
- `store.projection_progress()` tells how far it is, and why it does not go on.
- Were the documents [parked](/events/projections/failures)?
- To see what you have just saved, [wait for it](/events/projections/waiting).

## The daemon seems to be stuck

A transaction that has been open for long can hold it up. See [Gaps and late events](/events/projections/async-daemon#gaps-and-late-events).

## `ConcurrencyError`

Somebody else was faster. Load the data again and repeat what you did. [`store.decide`](/events/deciders) does so by itself. The subclasses `StreamVersionError`, `DocumentVersionError` and `TagConcurrencyError` tell what has changed.

## `UnknownEventTypeError`

The database has an event whose class this application does not know. [Register](/events/#naming-events) it, or [upcast](/events/versioning) it if the class is gone.

## `ConfigurationError`

The message says what is wrong with the options, a registration or a call. Most of them are raised when the application starts.

## Which errors are there?

All of them derive from `MartenError`. The [reference](/reference/errors) lists them. `EmptyEventStreamError`, `EventNotFoundError` and the like say what they are about in their names.
