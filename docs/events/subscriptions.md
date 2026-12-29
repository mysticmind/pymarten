# Event Subscriptions

A `Subscription` receives events in the background, in order, to do something other than building documents:

snippet: sample_subscription

snippet: sample_subscribe

The [daemon](./projections/async-daemon) runs it. The progress is saved together with what you do in the session. If that fails, or an error is raised, the same events come again. So work that is done elsewhere must bear repetition: here, the id of the event is a key that the other side can recognise.

| Attribute | Meaning |
|---|---|
| `event_types`, `stream_type` | Which events it gets. Without them, all known types |
| `start_from` | [Where to begin](./projections/async-daemon#where-to-begin). `first_run()` leaves out what was there before |
| `batch_size`, `include_archived_events`, `version`, `name` | As for [projections](./projections/#settings-of-all-projections) |

## Failures

`SubscriptionController` has two ways to report them, as above:

- `record_dead_letter_event` skips an event and stores a `DeadLetterEvent`.
- `report_critical_failure` saves what was done until then, and tries again later from there.

snippet: sample_dead_letters

## Repeating events

snippet: sample_rewind_subscription

## Tenants

The `EventRange` has events of all tenants. `session.for_tenant(event.tenant_id)` returns a session for one of them, whose changes are saved with the others.

## Learning about the commit

`process_events` can return a [`ChangeListener`](/listeners), which is told when the changes are saved.
