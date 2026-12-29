# Event Versioning

Events stay as they were stored, while your classes change.

## Changes that need nothing

- Adding a field with a default. Old events get the default.
- Removing a field. It is ignored in old events.
- Renaming the class, if you [keep the old name](#names).

## Upcasting

For anything else, make a new class, and say how to get there from the old one:

snippet: sample_old_event

snippet: sample_upcast

The stored events stay as they are, and nothing else in the application sees the old type any more. If you do not want to keep the class, use the name under which the events are stored. The function then gets their JSON:

snippet: sample_upcast_json

The function may be `async`, but it is called for every event that is read, so it should be fast. To make the change permanent, [rewrite the stored events](./rewriting).

If the old and the new class have the same name, store the new events under another one: `store.events.register_as("order_placed_v2", OrderPlaced)`.

## Names

By default, an event is stored under the name of its class. `register_as` gives it another one, and can say which class it is in .NET. `event_names` in the options sets a rule for all:

snippet: sample_nested_events

snippet: sample_event_names

`nested_event_alias` puts the name of the outer class in front, so that the two `Created` do not collide. This is `EventNamingStyle.SmarterTypeName` in .NET.
