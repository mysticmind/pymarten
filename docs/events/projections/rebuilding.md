# Rebuilding

After changing a projection, build its documents again from all events:

```python
daemon = store.projection_daemon()
await daemon.rebuild(Trip)
```

Everything happens in one transaction. Others see the old documents until it is done, and keep them if it fails. While an inline projection is rebuilt, no events can be appended. If another process runs the projection, you get `ProjectionRunningElsewhereError`, so stop that first.

To avoid any interruption, deploy a [new version](./versioning) next to the old one.

`rebuild_all` rebuilds every projection, several at a time:

snippet: sample_daemon_tasks

There are no side effects during a rebuild, and [listeners](/listeners) are not told.

## By identity

For streams with many events, or for so many events that one transaction would take too long, build one document after the other:

snippet: sample_rebuild_by_identity

Each document is written once, with all of its events, instead of again and again. In our benchmark with 100,000 events, that took half as long for streams of 200 events, and as long as by sequence for streams of 10. PyMarten saves `rebuild_page_size` documents at a time, 100 by default, and starts with those that changed last. For a snapshot, give `rebuild_strategy` to `snapshot`.

::: warning
The old documents are deleted first. Until the rebuild is done, some documents are missing.
:::

If it is interrupted, nothing runs the projection until you decide what to do:

snippet: sample_resume_rebuild

`rebuild_plans` returns a `RebuildPlan` for each tenant that has documents. Its `state` is a `RebuildState`. If somebody else starts the rebuild anew or abandons it in the meantime, yours fails with `RebuildReplacedError`.

A document whose events fail is [parked](./failures), and counts as `failed`. With `park_failures=False`, the rebuild stops there. Fix the projection, then resume.

This works for async projections whose documents each belong to one stream, or to one value of a tag. If a projection has something else, such as a `shard_count`, a slice index or a `start_from`, it is rebuilt by sequence as usual, and a warning says why.

.NET Marten 10.8 keeps the same list, so either side can go on with a rebuild that the other has begun.

## One document

`rebuild_identity` repairs a single document much faster. For a [multi stream projection](./multi-stream-projections#finding-the-events-of-a-document-again), its events must be findable. If they are not, `rebuild_identity_by_scan` reads all events, and reports its `ScanProgress` to a function.

`in_same_transaction` is a function that can save something together with the repair, such as a note about it.

For the document of one stream, there is a shortcut. The daemon can go on meanwhile:

```python
await store.rebuild_single_stream(Order, order_id)
```
