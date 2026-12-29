# Failures and Parking

If a projection fails for one document, the daemon *parks* that document: it stays as it is, and the others go on. Other errors, such as a lost connection, are tried again after a delay that grows to a minute, and do not hold up other projections.

## Looking at what is parked

snippet: sample_parked

Each `ParkedIdentity` has the error, the event and the number of attempts. [`ParkedIdentitiesCheck`](/health) reports them.

## Going on

Fix the projection, deploy it, and replay:

snippet: sample_replay_parked

The document is built again from its events, and takes part in the projection again. If the event itself is wrong, give it up:

snippet: sample_discard_parked

A `DeadLetterEvent` is stored for each event that was dropped. Both return a `ParkedResult` with a `ParkedOutcome`. If another process runs the projection, that is `REQUESTED`: it does so within a few seconds. The [command line](/configuration/cli) can do all this, with `pymarten projections parked`.

## What can be parked

Documents of single stream projections, and those of [multi stream projections](./multi-stream-projections#finding-the-events-of-a-document-again) whose events can be found again. Event projections, flat tables and the parts of composite ones wait as a whole, and are tried again.

If too many documents fail, the projection itself must be wrong. It then stops with `ParkedLimitReachedError`:

- after `max_parked` documents, or
- if more than `parked_trip_fraction` of the documents of one batch fail, and at least `parked_trip_minimum`.

`park_failures=False` switches parking off.
