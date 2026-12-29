# Understanding Event Sourcing

Most applications store the current state of things, and overwrite it when something changes. With event sourcing, they store what has happened, and work out the state from that.

- An **event** is a fact in the past tense: `OrderPlaced`, `OrderShipped`. It never changes.
- A **stream** holds the events of one thing, such as an order, in their order. Its id is that of the order.
- A **state**, or *aggregate*, is what these events add up to.
- A **command** is a request: `ShipOrder`. It can be refused.
- A **decider** looks at a command and the state, and decides which events follow.
- A **projection** turns events into something to read: a document, a table, a message.

## What it is good for

- You know not only how things are, but how they got there. An audit log cannot be wrong if it is the data itself.
- New questions can be asked of old data. Write another projection, and build it from all events.
- Rules are pure functions, which are easy to read and to test.
- What happens in one part of a system can be handed to others, in order and without losing anything.

## What it costs

- Reading needs projections, and those in the background are a moment behind.
- Events are there for good, so their types need care when they [change](./versioning), and personal data needs a [plan](./protection).
- For things that nobody asks "why" about, a [document](/documents/) is simpler. Both work together in one transaction, so choose for each part of the system.
