# Rewriting Stored Events

Events should not change. Sometimes they have to.

::: warning
All of this rewrites history. Take a backup first. What was built from the events stays as it is until you [rebuild](./projections/rebuilding) it, and properties in the JSON that your class does not have are lost.
:::

## A single event

snippet: sample_overwrite_event

`completely_replace_event` puts another event in its place, also of another type:

snippet: sample_replace_event

## Many events

`rewrite_stored_events` stores old events as they would be stored today. That makes an [upcast](./versioning#upcasting) or a [binary format](./binary-serialization) permanent. `transforms` can change them further:

snippet: sample_rewrite_events

It works in pages, each a transaction of its own, and only writes what has changed. If it is interrupted, go on with the `RewriteCursor` of the last `RewriteProgress`. A `pause` between pages leaves room for others.
