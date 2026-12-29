# SQL

PyMarten takes SQL as [template strings](https://docs.python.org/3/library/string.templatelib.html), with a `t` in front. What is in braces is sent as
a parameter and never becomes part of the SQL.

## Documents

`query_sql` follows the `from` clause, in which the table is called `d`:

snippet: sample_query_sql

Mind that the JSON has the names of .NET, such as `CustomerId`, unless your [JSON options](/configuration/json) say otherwise. The results
include soft-deleted documents, but never those of other tenants.

## Any rows

`query_rows` runs a whole query, and is told the type of each column. A document type in braces stands for its table:

```python
rows = await session.query_rows(
    (Customer, Order, int),
    t"select {Customer:c}, {Order:o}, count(*) over () "
    t"from {Customer} c join {Order} o on o.data ->> 'CustomerId' = c.id::text",
)
```

snippet: sample_query_rows

With a single type instead of a tuple, the results are its values. `stream_rows` does the same without holding all rows in memory.

::: warning
Such a query gets no conditions of its own. Leave out other tenants and deleted documents yourself.
:::

## Looking at queries

`explain` shows the plan of PostgreSQL, and `to_command` returns a `Command` with the SQL and its parameters:

snippet: sample_explain
