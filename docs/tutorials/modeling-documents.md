# Modeling Documents

A driver and a shipment are documents: Pydantic models with an `id`.

snippet: sample_tutorial_documents

Each type gets a table of its own, with the JSON in one column. Nothing has to be declared for it. The shipment refers to its
driver by id, as in a relational database. What belongs to a single document, such as the lines of an order, would be a list
inside of it instead.

Store some, change one, and search:

snippet: sample_tutorial_store_documents

This is all that many applications need. But look at what gets lost:

- The status says that a shipment is under way, but not who changed it, or what it was before.
- When a delivery is late, nobody can tell which step took so long.
- Every new question of this kind needs another field, and the answers for the past are gone.

Next: [Evolving to events](./evolve-to-event-sourcing)
