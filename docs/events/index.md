# PyMarten as Event Store

Events are Pydantic models. They need no id and no base class:

snippet: sample_event_types

They are appended to streams, in the same sessions that store documents, and in the same transaction. This is the usual way through this part of the documentation:

1. Write your rules as [deciders](./deciders), and let `store.decide` read, decide and append.
2. [Read aggregates](./read-aggregates) and [query events](./querying).
3. Build [projections](./projections/) for whatever else you want to read.

## Naming events

Events are stored under the name of their class in lower case, `order_placed`, as in .NET. A store learns the types from its projections, and from what you append. An application that only reads has to name the others:

```python
store.events.register(OrderPlaced, OrderShipped)
store.events.register(OrderEvent)  # or all types of a union
```

An event with a name that is not registered raises `UnknownEventTypeError`. See [Event versioning](./versioning) for other names.

## Ids of streams

By default, streams are identified by a `UUID`. A store can use strings instead, for all of its streams:

snippet: sample_string_streams
