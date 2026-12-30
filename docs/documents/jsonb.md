# Built on JSONB

Everything that PyMarten stores for you rests on one feature of PostgreSQL: the type
[`jsonb`](https://www.postgresql.org/docs/current/datatype-json.html). It holds JSON in a parsed, binary form, so the database can look
inside, compare parts, and index them. That is what makes PostgreSQL a document database, and lets events be stored without
a table for each type.

## What is stored

This model

snippet: sample_jsonb_model

becomes one row in the table `mt_doc_customer`, whose column `data` is `jsonb`:

```sql
select jsonb_pretty(data) from mt_doc_customer;
```

```json
{
    "Id": "01a2c6b1-eaaf-7170-b992-0dc334f6e602",
    "City": "Berlin",
    "Name": "Alice",
    "Tags": ["vip"],
    "Visits": 0
}
```

The names are those of .NET by default. [JSON options](/configuration/json) change that.

| What | Where |
|---|---|
| Documents | `mt_doc_…`, in the `jsonb` column `data` |
| Events, and their headers | `mt_events`, in the `jsonb` columns `data` and `headers` |
| Snapshots and other projected documents | Like any other document |
| Ids, versions, times and tenants | Ordinary columns beside the JSON |

Three things are not `jsonb`: the bytes of [binary documents](./binary-documents) and [binary events](/events/binary-serialization), the
rows of [flat tables](/events/projections/flat), and [duplicated fields](./indexing/duplicated-fields), which are copied to columns.

## Queries look inside

You write conditions on your model. PyMarten turns them into the operators of `jsonb`:

snippet: sample_jsonb_query

| Python | SQL |
|---|---|
| `c.city == "Berlin"` | `d.data ->> 'City' = 'Berlin'` |
| `c.visits > 3` | `cast(d.data ->> 'Visits' as integer) > 3` |
| `col(c.tags).contains("vip")` | `d.data @> '{"Tags": ["vip"]}'` |
| [Patches](./partial-updates-patching) | An update of a part of `data`, without loading the document |

[`to_command` and `explain`](./querying/sql) show what a query runs.

## Indexes, too

PostgreSQL can index what is inside, so there is no need to move a field to a column first:

snippet: sample_jsonb_indexes

| Index | In PostgreSQL | Helps |
|---|---|---|
| `Index("city")` | B-tree on `data ->> 'City'` | `==`, `<`, sorting |
| `GinIndex("tags")` | GIN on `data -> 'Tags'` | `contains` |

See [Indexes](./indexing/) for all of them.

## Why this is useful

- **No mapping, and few migrations.** A new field with a default needs no change of the table.
- **One read for a whole document,** with its nested models and lists, instead of joins.
- **Still SQL.** Transactions, joins, foreign keys, backups and your reporting tools work as with any other table:

```sql
select data ->> 'City' as city, count(*) from mt_doc_customer group by 1;
```

## What to keep in mind

- **A change writes the whole value again.** Keep documents to a sensible size, and put what changes at different times into
  different ones.
- **`jsonb` does not keep the order of keys,** or spaces. Only the content counts.
- **A condition without an index reads every row,** as in any table. Add one for what you search often.
