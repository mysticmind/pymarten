# Side Effects

A projection can react to the documents that it has built, by appending events, publishing messages, or storing something else:

snippet: sample_side_effects

`raise_side_effects` gets an `EventSlice`: the document, or `None` if it was deleted, and the events that were applied. Everything happens in the transaction that saves the document. It is not called during a rebuild.

::: warning
An event that you append comes back to the projection. Make sure that this ends, here with `is_long`. Inline projections cannot append events.
:::

With `inline_side_effects=False`, inline projections have no side effects at all.

## Messages

`publish_message` gives a message to the `MessageOutbox` of the store, which you write for your message broker. Without one, messages are discarded:

snippet: sample_message_outbox

snippet: sample_register_outbox

A `MessageBatch` is made for each transaction. `after_commit` is not repeated if the process stops at the wrong moment. To lose no message, store them in `before_commit` and send them from there.

Each message comes with `MessageMetadata`: the tenant, and the correlation id if all events agree on it. Sessions can publish messages as well:

snippet: sample_publish_message
