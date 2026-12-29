# Reusable Queries

.NET Marten has compiled queries, because translating LINQ takes time. Building a query in PyMarten is cheap, and PostgreSQL prepares statements that are
used often. So a reusable query is a function:

snippet: sample_reusable_query

If callers should add to it, take the session as a parameter and return the query instead of its results.
