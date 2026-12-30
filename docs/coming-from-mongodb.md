# Coming from MongoDB

PyMarten also stores documents as JSON and searches inside them, but in PostgreSQL. A document is a Pydantic model instead of
a dictionary, and conditions are Python expressions instead of dictionaries with operators. So your editor completes the names
of fields, and a type checker finds the wrong ones.

PyMarten does not speak the protocol of MongoDB, and does not accept its filters.

## Documents

snippet: sample_mongodb_models

There is a table for each model, which takes the place of a collection. Changes are collected in a [session](/documents/sessions),
and saved together:

snippet: sample_mongodb_store

## Finding documents

snippet: sample_mongodb_find

Below, `c` is `fields(Customer)`.

| MongoDB | PyMarten |
|---|---|
| `find_one({"_id": id})` | `session.load(Customer, id)` |
| `{"name": "Bob"}` | `c.name == "Bob"` |
| `{"age": {"$gt": 20, "$lt": 40}}` | `c.age > 20, c.age < 40` |
| `{"name": {"$in": ["Alice", "Bob"]}}` | `col(c.name).in_(["Alice", "Bob"])` |
| `{"$or": [{"age": {"$lt": 18}}, {"name": "Alice"}]}` | `(c.age < 18) \| (c.name == "Alice")` |
| `{"nickname": None}` | `col(c.nickname).is_(None)` |
| `{"address.city": "Paris"}` | `col(c.address).city == "Paris"` |
| `{"tags": "vip"}` | `col(c.tags).contains("vip")` |
| `{"tags": {"$all": ["vip", "new"]}}` | `col(c.tags).contains_all(["vip", "new"])` |
| `{"tags": {"$size": 1}}` | `col(c.tags).length() == 1` |
| `{"name": {"$regex": "^A"}}` | `c.name.startswith("A")` |
| `count_documents(...)` | `.count()` |
| `distinct("name")` | `.select(c.name).distinct()` |
| `$lookup` | [`join`](/documents/querying/joins) or [`include`](/documents/querying/include) |
| `$unwind` | [`each`](/documents/querying/child-collections#a-row-for-each-item) |
| `$text` | [Full text](/documents/full-text) |

Several conditions for the same item of a list:

snippet: sample_mongodb_elem_match

An aggregation is a query with groups:

snippet: sample_mongodb_aggregate

## Changing and deleting

snippet: sample_mongodb_update

There are [more changes](/documents/partial-updates-patching) like these. You can also load a document, change the object and
store it again. [Optimistic concurrency](/documents/concurrency) then makes sure that nobody else has changed it.

## Indexes

snippet: sample_mongodb_indexes

See [Indexes](/documents/indexing/) for others.

## What is different

**Missing values are not unequal to something.** This is the trap to look out for:

snippet: sample_mongodb_not_equal

The same goes for `not_in` and `not_`.

- **Documents have a shape.** Pydantic checks them when they are read, so a new field needs a default for those that are
  stored already.
- **Transactions are the normal case.** Everything in one `save_changes` is saved, or nothing.
- **Nothing expires by itself.** There is no TTL index. Delete old documents with `delete_where` from a job of your own.
- **There are no change streams for documents.** If others must follow what happens, store [events](/events/), and use
  [subscriptions](/events/subscriptions).
- **Files belong elsewhere,** or in a [binary document](/documents/binary-documents) if they are small. There is no GridFS.
