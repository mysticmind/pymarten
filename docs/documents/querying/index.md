# Querying Documents

snippet: sample_query

`fields(Order)` has the fields of the model, and editors suggest them. A query is only sent when you ask for its results, so you can build
it in steps. Each method returns a new query and leaves the old one as it is.

The examples use these models:

snippet: sample_query_models

## Results

snippet: sample_query_results

| Method | Returns |
|---|---|
| `to_list()` | All results |
| `first()`, `last()` | One result or `None`. `last` needs an order |
| `one()`, `one_or_none()` | The only result. Several raise `MultipleDocumentsError`, and none raises `NoDocumentError` for `one` |
| `count()`, `exists()` | A number, or whether there is any |
| `to_page()`, `page_after()`, `stream()` | See [Paging and streaming](./paging) |
| `json()` | See [Raw JSON](./query-json) |

Totals are calculated in the database:

snippet: sample_query_totals

## In this section

- [Conditions](./operators), and those on [lists and dictionaries](./child-collections)
- [Selecting and grouping](./projections), [joins](./joins) and [includes](./include)
- [SQL](./sql), for everything else
- [Batches](./batched-queries), which need only one trip to the database
