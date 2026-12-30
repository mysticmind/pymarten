# Noticing Changes of Projections

After a change to a projection, the documents it has already stored are still as the old code built them, until you [rebuild](./rebuilding) it or raise its [version](./versioning). That is easy to forget. PyMarten can compare projections with what they were before, in two places.

## In a pull request

```bash
pymarten --store shop.database:store projections fingerprint --write projections.lock.json
```

Commit this file. It describes each projection: the fields of its documents, the events it handles, and a hash of each method. Then let your CI run this, which needs no database:

```bash
pymarten --store shop.database:store projections fingerprint --check projections.lock.json
```

It fails if a projection differs, and says what the change needs:

| `ChangeNeeds` | When |
|---|---|
| `NOTHING` | Nothing that matters has changed, such as the lifecycle |
| `BACKFILL` | The document has new fields, which are missing in what is stored |
| `REBUILD` | A method has changed, a field is gone, or there are new events |
| `NEW_VERSION` | All documents are affected, such as by another type of a field or another id |

Raise the version if necessary, and write the file again. With `--fail-on new_version`, smaller changes do not fail.

Comments, docstrings and formatting make no difference. Renaming a variable does, because PyMarten cannot tell a refactoring from a change of behavior.

## In the database

snippet: sample_track_definitions

The database then remembers the definition of each inline and async projection in the table `mt_projection_definitions`. They are compared when a daemon starts a projection, and before a store first saves events with inline ones:

| `DefinitionTracking` | If a projection has changed, but not its version |
|---|---|
| `RECORD` | It is logged with the level `INFO` |
| `WARN` | It is logged as a warning, at every start |
| `REFUSE` | The projection does not run. Saves with inline ones, and `catch_up`, raise `ProjectionDefinitionChangedError` |

New types of events need nothing if there are no such events yet. PyMarten looks for them.

This goes on until you do one of these:

- **Rebuild the projection.**
- **Raise its version.**
- **Accept the change**, if it makes no difference to the documents: `projections fingerprint --accept Trip`, or in Python:

snippet: sample_accept_definition

You can do that before you deploy the new code. A daemon that refused the projection then goes on without a restart.

While old and new processes run side by side, an old one finds that its definition was replaced. It says so, and goes on even with `REFUSE`.

`store.projection_definitions()` returns a `ProjectionDefinitionState` for each projection. Its `is_mixed` tells whether documents were built with several definitions, and its `change`, a `DefinitionChange` with a `ComponentChange` for each difference, what these are. Its `stored`, a `StoredDefinition`, has each `ProjectionDefinition` itself.

## What it cannot see

- Functions outside of the projection and its document, such as those that its methods call, and the classes of the events
- Code without its source, such as in a compiled package. Only the structure is compared then
- What a projection shares with .NET, because both describe it in words of their own
