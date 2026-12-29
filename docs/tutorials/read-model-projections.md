# Read Models

Screens and reports need data in other shapes than decisions do. *Projections* build documents from events.

The shipment itself is one already. As a `snapshot`, PyMarten keeps it as a document that you can query. This one counts
the shipments of each day, from the events of all streams:

snippet: sample_tutorial_daily

Register both:

snippet: sample_tutorial_register

- `INLINE` updates the shipment in the transaction that saves its events. It is always up to date.
- `ASYNC` leaves the counting to a [daemon](/events/projections/async-daemon) in the background, because all shipments of a day
  would otherwise wait for each other.

Read them like any document:

snippet: sample_tutorial_read

`catch_up` does the work once, which is handy in scripts and tests. An application lets the daemon run instead.

Next: [Going to production](./production)
