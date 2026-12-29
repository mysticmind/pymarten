# Deciding

A command says what somebody wants. A *decider* is a pure function that looks at the command and the current state, and returns the
events that follow, or refuses:

snippet: sample_tutorial_deciders

All rules are in one place, and testing them needs no database and no mocks:

snippet: sample_tutorial_decider_tests

`store.decide` puts it together. It reads the stream, builds the state, calls the function, and appends the events:

snippet: sample_tutorial_decide

If someone else changes the shipment in the meantime, it reads the new state and decides again. So two people cannot both
deliver the same shipment.

Next: [Read models](./read-model-projections)
