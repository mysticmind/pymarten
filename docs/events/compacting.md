# Stream Compacting

A stream that grows for years gets slow, even though nobody needs its early events. Compacting replaces them by one `Compacted` event with a snapshot of the aggregate:

snippet: sample_compact_stream

::: danger
This deletes events for good. To keep them elsewhere, pass a function as `archive`. If it fails, nothing is compacted.
:::

- `version` or `timestamp` say up to where. Without either, the whole stream is replaced.
- The aggregate goes on from the snapshot by itself. Another one that is built from the same stream must handle `Compacted[Order]`, or it loses its past.
- It fails with `CompactingTooEarlyError` while an async projection has not read the events, and with `OpenSkipError` if one may have missed some.
- To read the stream, .NET needs `opts.Events.AddEventType<Compacted<Order>>()`.

If streams grow long, consider whether they could be shorter by design, for example one for each month.
