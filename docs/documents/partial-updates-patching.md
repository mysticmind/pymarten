# Partial Updates

A `Patch` changes parts of documents in the database, without loading them:

snippet: sample_patch

`patch_where` changes all documents that meet some conditions, and needs at least one. For every document, pass `sqlalchemy.true()`:

snippet: sample_patch_where

| Method | What it does |
|---|---|
| `set(c.name, "Alice")` | Set a field |
| `increment(c.visits, 2)` | Add to a number, by default 1 |
| `append(c.tags, "vip")`, `insert(c.tags, "vip", 0)` | Add to a list, at the end or at a position |
| `append_if_not_exists`, `insert_if_not_exists` | The same, unless it is there. With `where`, a condition says what counts as the same item |
| `remove(c.tags, "vip")` | Remove the first such value from a list, or with `every=True` all |
| `remove_where(o.lines, lambda line: line.quantity == 0)` | Remove the first item that meets a condition, or with `every=True` all |
| `append(c.prices, 5, key="tea")`, `remove_key(c.prices, "tea")` | Add to a dictionary, or remove from it |
| `rename("OldName", c.name)` | Give a stored property the name that a field has now |
| `duplicate(c.name, c.title)` | Copy a field to others |
| `delete(c.name)`, `delete("OldName")` | Remove a field from the JSON |

The last ones help when a model has changed:

snippet: sample_patch_shape

A patch does not see documents that are only pending in the session, and does not change objects that you have loaded.
