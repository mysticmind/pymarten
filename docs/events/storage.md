# Storage

All tables are those of .NET Marten. The most important ones:

| Table | What it holds |
|---|---|
| `mt_events` | The events, with their data as [`jsonb`](/documents/jsonb) |
| `mt_streams` | One row for each stream, with its version |
| `mt_event_progression` | How far each async projection and subscription is |
| `mt_parked_identities` | Documents that a projection has [set aside](./projections/failures) |
| `mt_event_tag_…` | The [tags](./dcb) of one type |
| `mt_natural_key_…` | The [natural keys](./natural-keys) of one aggregate |
| `mt_high_water_skips`, `mt_high_water_late_events` | [Gaps](./projections/async-daemon#gaps-and-late-events) that the daemon has passed over |

Events are written by the function `mt_quick_append_events`, which checks the version of the stream and gives out the sequence numbers.

Do not change these tables by hand. For what looks impossible otherwise, see [Rewriting stored events](./rewriting).

`describe_event_store` returns an `EventStoreUsage` with the registered types and projections. The [command line](/configuration/cli) shows it with `pymarten describe`.
