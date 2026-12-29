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

## One document

`rebuild_identity` repairs a single document much faster. For a [multi stream projection](./multi-stream-projections#finding-the-events-of-a-document-again), its events must be findable. If they are not, `rebuild_identity_by_scan` reads all events, and reports its `ScanProgress` to a function.

`in_same_transaction` is a function that can save something together with the repair, such as a note about it.

For the document of one stream, there is a shortcut. The daemon can go on meanwhile:

```python
await store.rebuild_single_stream(Order, order_id)
```
