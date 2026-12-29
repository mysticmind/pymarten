# Opening Sessions

A session is a unit of work. It collects changes, and `save_changes()` writes all of them in one transaction. Open one for each
request or task, and do not share it between tasks that run at the same time.

| Session | Use it |
|---|---|
| `store.query_session()` | To read only |
| `store.lightweight_session()` | To read and write. This is the usual one |
| `store.identity_session()` | If loading the same document again must return the same object |
| `store.dirty_tracked_session()` | To save changed documents without `store()` |

All of them are asynchronous context managers. They take a `tenant`, `listeners` and `options`. What is not saved when the block
ends is discarded.

## Identity map

snippet: sample_identity_session

This also finds documents that are not saved yet. In a lightweight session, you can ask for it for some types only:

snippet: sample_use_identity_map_for

## Dirty tracking

snippet: sample_dirty_tracked_session

To find changes, such a session serializes each document when it is loaded, and again for each save. For large results, prefer a
lightweight session and `store()`.

## Pending changes

snippet: sample_pending_changes

## Options

`SessionOptions` limits how long statements may take, and sets the isolation of the transaction:

snippet: sample_session_options

With an `isolation`, everything from the first read to the save happens in one transaction. `SERIALIZABLE` then refuses to save what is
based on data that has changed since. If something in such a session fails, it cannot go on: it raises `SessionUnusableError`, and
you open another one.

## Your own transaction

Give a session your connection to do something else in the same transaction. Then it is you who commits:

snippet: sample_own_connection

The other way round, let your code take part in the transaction of the session. A `TransactionParticipant` gets the connection
as the last thing before the commit, and `after_commit` is called once that has succeeded:

snippet: sample_transaction_participant

For a single statement, there is [`queue_sql`](./execute-custom-sql).

## Several tenants

`session.for_tenant("acme")` returns a session for another tenant that is saved with this one. See
[Tenants in shared tables](./multi-tenancy).

## Retries

`save_changes()` tries again by itself after errors that are temporary, such as a deadlock. After any other error, the changes are
still pending. `eject_all_pending_changes()` forgets them.
