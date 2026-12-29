# Document Identity

Every document has an id, in the field `id` unless you name another. Its type decides who assigns it:

snippet: sample_identity_types

| Type | Assigned |
|---|---|
| `UUID` | By you, usually with `default_factory=uuid7`. These are in the order of time, which is good for the index |
| `str` | By you, or by the store as a [key](#other-settings) |
| `int`, `Int64` | By the store, when the document is saved. `int` is a 32-bit column as in .NET, `Int64` a 64-bit one |
| `date` | By you |
| `RootModel` of one of these | Like the type inside. Type checkers then tell the id of a product from that of a customer |

## Numbers

A document without a number gets one when it is given to `save_changes`:

snippet: sample_assigned_ids

Each process reserves a block of numbers, so that it need not ask for every document. Numbers can therefore have gaps. `Hilo`
sets the size of these blocks, for one type or, as `StoreOptions.hilo`, for all. If the `sequence_name` of several types is the
same, they share their numbers. After a migration from elsewhere, start above what is taken:

snippet: sample_reset_hilo

For numbers from an ordinary sequence of PostgreSQL, see [Sequences](./sequences).

## Other settings

snippet: sample_identity_options

`identity_key=True` gives documents with a `str` id a key made of the alias of the type and a number.
