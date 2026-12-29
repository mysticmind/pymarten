# Loading by Id

snippet: sample_load

`load` returns `None` if there is no such document. `load_many` leaves out those that do not exist, and returns the others in no particular order.
`check_exists` does not read the document, and `load_json` does not parse it.

Queries can start from an id too, and then add conditions:

snippet: sample_with_id
