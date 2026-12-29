# Joins

snippet: sample_join

Selecting `c` gives whole documents, and `o.total` a value. `outer_join` also returns the documents that have no counterpart:

snippet: sample_outer_join

Joins never mix tenants, and leave out soft-deleted documents of both types.

To join a type with itself, or twice, give its fields an alias:

```python
parent = fields(Item, alias="parent")
await session.query(Item).join(parent, parent.id == i.parent_id).select(i.name, parent.name).to_list()
```

You can join [events](/events/querying) as well:

```python
e = fields(Event)
shipped = session.events.query_raw_event_data_only(OrderShipped)
await session.query(Order).join(shipped, e.stream_id == o.id).select(o, fields(OrderShipped).carrier).to_list()
```

If you want the related documents next to the results rather than in rows with them, use [include](./include).
