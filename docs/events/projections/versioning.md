# New Versions of Projections

To change a projection without downtime, raise its `version`:

snippet: sample_versioned_projection

For a snapshot, it is a parameter: `store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC, version=2)`.

The new version builds documents of its own, in a table such as `mt_doc_driver_2`, from the beginning. Processes with the old code go on with theirs.

1. Deploy the new version with the `ASYNC` lifecycle to one process, next to the old application.
2. Wait until it has [caught up](./async-daemon#how-far-is-it).
3. Switch the application over.
4. Drop the old table, and `store.delete_projection_progress("Driver:All")`.

While it catches up, the new version has no [side effects](./side-effects) for events that the old one has handled. `gate_side_effects_behind_prior_version = False` changes that.

PyMarten can [tell you](./definitions) when a projection has changed and you forgot this.
