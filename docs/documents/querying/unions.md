# Union Types

A field can have one of several types:

snippet: sample_union_models

Conditions name the one they are about:

snippet: sample_query_unions

The fields that the types have tell them apart. If these are the same, give both a field with a `Literal` type. The same goes for the items of
lists.
