# JSON

By default, field names are written as .NET declares them: `customer_name` becomes `CustomerName`. Your models keep the names of Python. If .NET, or a client that gets the [raw JSON](/documents/querying/query-json), expects something else, say so:

snippet: sample_json_options

| Option of `JsonOptions` | Values |
|---|---|
| `casing` | `Casing.DEFAULT`, `CAMEL` or `SNAKE` |
| `enums` | `EnumStorage.INTEGER` or `STRING` |
| `column_enums` | The same for columns of duplicated fields and flat tables, if it differs |

These must match the serializer of a .NET store on the same database, and cannot be changed once there is data.

## Names of enum members

As strings, members have the name that .NET would give them: `PICK_UP` becomes `PickUp`. `json_names` sets others, as `[JsonStringEnumMemberName]` does in .NET:

snippet: sample_json_names

## Everything else

Pydantic decides how values are written, so its settings and serializers in your models apply. If a value cannot be written or read, you get a `SerializationError` that says where it was.
