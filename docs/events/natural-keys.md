# Natural Keys

People know an order by its number, not by a UUID. Mark that field of the aggregate as its natural key, and the methods that find it in an event:

snippet: sample_natural_key

Wherever an id of a stream is expected for reading or writing an aggregate, the key works too:

snippet: sample_use_natural_key

`store.decide(NumberedOrder, OrderNumber("A-17"), ...)` does as well.

- The aggregate must be registered with a projection, because the keys are written together with the events.
- Two active streams cannot have the same key. Saving fails with `DuplicateNaturalKeyError`.
- The key can change, as above, and a stream can lose it.
- Give the key a type of its own, a `RootModel` of `str`, `int` or `Int64`.

If it is not simply a field of the event, write a static method that returns it:

```python
@natural_key_source
@staticmethod
def number_of(event: OrderImported) -> OrderNumber | None:
    return OrderNumber(f"{event.country}-{event.number}") if event.number else None
```

## Other aggregates of the same stream

They can use the key of the first one, with `MappedNaturalKey`:

snippet: sample_mapped_natural_key
