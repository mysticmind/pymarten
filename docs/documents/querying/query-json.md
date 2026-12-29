# Raw JSON

`json()` returns `JsonResults`, which has the results as JSON text, without making objects of them. That is much faster if the text only goes to a client:

snippet: sample_query_json

snippet: sample_query_json_one

`to_page` returns one object with the items and the totals, as .NET writes it. Selected values work too: those of `select_as` become objects with
their names.
