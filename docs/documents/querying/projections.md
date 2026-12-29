# Selecting and Grouping

`select` returns values instead of documents: tuples, or bare values if there is only one. `distinct` leaves out duplicates:

snippet: sample_select

`select_as` makes objects of them:

snippet: sample_select_as

## Groups

`func` is that of SQLAlchemy, so every aggregate function of PostgreSQL is there:

snippet: sample_group_by

## One document for each value

`distinct_on` keeps the first document for each value, according to the order. This is the latest order of each customer:

snippet: sample_distinct_on

## Queries on top of queries

What follows `from_self` applies to the results so far. Without it, `where` always comes before `limit`:

snippet: sample_from_self
