# Evolving to Events

Rather than overwriting the state, store what has happened. Events are named in the past tense, and have what is known at that
moment:

snippet: sample_tutorial_events

All events of one shipment form a *stream*, whose id is that of the shipment. Its state follows from them. `evolve` is a pure
function that takes the state so far and an event, and returns the next state:

snippet: sample_tutorial_state

Times and reasons are no longer extra fields that somebody has to remember, they are the data itself. A new question about the
past only needs another function over the same events.

Next: [Deciding](./deciding)
