# Quick Start

This is a whole program, in four parts. First the events, and a type for all of them:

snippet: sample_quickstart_events

The state of an order. `evolve` is a pure function from the state so far and an event to the next state:

snippet: sample_quickstart_state

A command, and the decider for it:

snippet: sample_quickstart_decide

And a store that puts them together. The snapshot keeps the state as a document, which `load` and queries can read:

snippet: sample_quickstart_main

To run it, follow [Getting Started](/getting-started), which has the whole program in one piece.

The rules are tested without a database:

snippet: sample_quickstart_test

Next, read about [deciders](./deciders).
