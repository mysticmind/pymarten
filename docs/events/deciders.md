# Deciders

A decider is the standard way to write rules in PyMarten. It has two pure functions:

- `evolve(state, event) -> state` builds the state. The state is `None` before the first event. Returning `None` deletes it.
- `decide(command, state) -> events` decides what happens.

Neither of them loads or saves anything. PyMarten does that around them.

## The state

snippet: sample_decider_state

Only put into it what decisions need. For screens and reports, write [projections](./projections/). The annotation of the event says which types the method receives. With `Event[...]` it gets the [metadata](./metadata) too, and without, only the data.

`frozen=True` is not required, but makes sure that deciding changes nothing.

## The decisions

snippet: sample_decider_commands

snippet: sample_deciders

A decider has the type `Decide`, and returns a `Decision`:

- one event,
- several, as a list or by `yield`,
- or `None`, if nothing has to happen.

snippet: sample_decider_several_events

To refuse a command, raise an error of your own. If a decision needs anything else, such as a price list or the time, look it up before, and put it into the command.

## Deciding and saving

snippet: sample_store_decide

`store.decide` reads the stream, builds the state, calls the function and appends its events. If somebody else has changed the stream in the meantime, it starts again with the new state, up to three times. Set `retries` for another number. The result is an [`EventStream`](/reference/events#eventstream) with the new events and the version.

If the command comes from a user who has looked at a certain version, pass that on. It then never decides again:

snippet: sample_store_decide_version

## Saving something else too

In a session, the events are saved together with everything else. If the stream has changed, `save_changes()` raises `ConcurrencyError`, and it is up to you to repeat it:

snippet: sample_session_decide

## Testing

Call the functions. There is nothing to set up:

snippet: sample_decider_tests

## Related

- Decisions on events of several streams: [Dynamic consistency boundary](./dcb)
- Streams that are found by an order number instead of an id: [Natural keys](./natural-keys)
- States with one method for each event: [Aggregates](./projections/aggregate-projections)
