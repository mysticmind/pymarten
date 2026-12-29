# Composite Projections

If one projection needs what another has built, put them together. The daemon runs them stage by stage, and saves everything in one transaction:

snippet: sample_composite

`CompositeProjection` has `snapshot` and `add` like `store.projections`, with a `stage` instead of a lifecycle.

A later stage can load the documents of earlier ones, and gets events about them: `Updated[Trip]` when one was written, and `ProjectionDeleted[Trip]` when one was deleted:

snippet: sample_composite_stage

Composite projections always run in the daemon. Their parts have the version of the whole, so change that of the `composite` to [start anew](./versioning). Each still has its own documents and rules.
