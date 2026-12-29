# Conditions

`where` takes conditions on `fields(Model)`. Several of them must all be met. Combine them with `&`, `|` and `not_`, with each comparison in
parentheses:

snippet: sample_combine_conditions

Python's `and`, `or`, `not`, `in` and `is None` cannot work here, and raise an error that says what to write instead.

## `fields` and `col`

Editors and type checkers take `c.city` for a `str`, and so know `==`, `<` and `startswith`. `col(c.city)` is the same field, but tells them what
else a query can do with it, as in SQLModel. It changes nothing at runtime.

What `col` returns depends on the type of the field:

| Object | For |
|---|---|
| `Field` | Texts, numbers and other single values |
| `Moment` | Dates and times |
| `Items` | [Lists](./child-collections) |
| `Entries` | [Dictionaries](./child-collections#dictionaries) |
| `Cases` | [Union types](./unions) |

Each is an `Expression`, which can also be used with `func` and other parts of SQLAlchemy.

## Values

snippet: sample_query_values

## Null

snippet: sample_query_nulls

Comparisons with null follow SQL, as in .NET: `c.city != "Paris"` does not find customers without a city.

## Text

snippet: sample_query_strings

For words, use [full text search](../full-text), and for parts of words an [ngram search](../full-text#parts-of-words).

## Times

`Moment`, which `col` returns for dates and times, has their parts:

snippet: sample_query_moments

## Sorting

`order_by(desc(o.placed_at), o.id)` sorts by several values. `asc` is there for symmetry. After either, `.nulls_last()` and `.nulls_first()`
say where documents without the value go.

## Nested objects

`c.address.city` reaches into a nested model. If the address can be `None`, write `col(c.address).city`, so that type checkers agree.
