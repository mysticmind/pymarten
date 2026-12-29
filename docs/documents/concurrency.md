# Optimistic Concurrency

By default, the last save wins. To notice that somebody else has changed a document since you loaded it, choose a `Concurrency`:

snippet: sample_concurrency

- `OPTIMISTIC` gives each saved document a new version, a `UUID`.
- `REVISIONS` counts: 1, 2, 3. [Snapshots](/events/projections/aggregate-projections) always have these.

A field `version` shows it on the document. It is optional, and `version_field` names another one:

snippet: sample_versioned_models

The session remembers the version of what it has loaded, and refuses to save over a newer one with `ConcurrencyError`:

snippet: sample_optimistic_concurrency

## Naming the version yourself

A web form gets the document in one request and sends it back in another. Send the version along, and pass it on:

snippet: sample_expected_version

`assert_expected_version` changes nothing, but fails the save if that document is not at the version. `session.version_for(document)`
tells which version the session knows.

With revisions, you can set the next number yourself:

snippet: sample_revisions

Deleting can depend on the version too:

snippet: sample_delete_expected_version

## Switching it off

A session with `check_versions=False` saves in any case:

snippet: sample_without_version_checks

For events, see [Appending events](/events/appending).
