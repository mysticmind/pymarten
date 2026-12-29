# Listeners

## Sessions

A `SessionListener` learns what sessions do. It can add changes before they save, and gets a `ChangeSet` afterwards:

snippet: sample_session_listener

snippet: sample_register_listeners

`before_save_changes` can keep the session from being saved, by raising an error. `after_commit` cannot: the changes are saved by then. A `ChangeSet` also has the documents that inline projections wrote, the events, and a `DeletedDocument` for each that was deleted.

To listen to one session only:

snippet: sample_listener_of_session

[Bulk inserts](/documents/bulk-insert) do not tell listeners.

## The daemon

A `ChangeListener` learns what async projections and subscriptions save, but not what they rebuild:

snippet: sample_change_listener

snippet: sample_async_listeners

`before_commit` is part of the transaction, and comes again if that is repeated. `after_commit` happens at most once.
