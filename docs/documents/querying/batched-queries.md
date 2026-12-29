# Batched Queries

`batch` sends several reads in one trip to the database, and returns their results in the same order:

snippet: sample_batch

It takes whatever the reading methods of the session, of its queries and of `session.events` return, before you await it. If one read fails, all do. Type checkers know the type
of each result.
