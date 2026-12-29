# Including Related Documents

`include` also loads the documents that the results refer to, each of them once, with one more query:

snippet: sample_include

They go into the list or dictionary that you pass. For the other direction, name the `key` of the other documents, and use a
`defaultdict(list)` because several can have the same one:

snippet: sample_include_many

Conditions after the target limit which related documents are loaded, but not the results themselves.
