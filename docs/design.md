# PyMarten design

**Status:** in development. The document store and the event store are usable; the README shows how. Phase 2 lacks some
suites and append notifications. `tests/parity/plan.toml` lists the suites that are ported
in full.
**Reference:** the Marten 10.8.0-alpha.3 package, which the tests run. The source in `../marten` is
commit `f066b68f7`, between 10.7.0 and 10.8.0. File paths below are relative to that repo.

PyMarten is Marten for Python: the same features, API concepts and storage as the latest .NET Marten, written in
modern, idiomatic Python.

- **Parity** in features, API, stored data and behaviour, measured against Marten 10.8.
- **Python style** in names, typing, async code and configuration. It is not a line-by-line port of the C# code.
- **The recommended way only.** Where Marten 10.7 offers several ways to do something, PyMarten has the one Marten's
  documentation recommends. Nothing exists to support older versions or older approaches.

"PyMarten" is a working name (`pip install pymarten`, `import pymarten`).

## 1. Decisions

| Topic | Decision | State |
|---|---|---|
| Models | Pydantic v2, behind a swappable serializer | Agreed |
| Query API | SQLAlchemy-style: `where`, `order_by`, `in_()` | Agreed |
| SQL generation for queries | SQLAlchemy Core, never its ORM | Adopted (section 8) |
| JSON format | Settings that mirror the .NET store | Agreed |
| End goal | Feature, API and storage parity with .NET Marten | Agreed |
| Marten version | 10.8 only, and only what it recommends | Agreed |
| Python | 3.14 or later, tested on 3.14 and 3.15 | Agreed |
| Main use | Python services sharing a live database with .NET Marten | Agreed |
| Inline projections | Target stores use them on streams Python writes to; move them to async (section 3.2) | Need agreed, **fix proposed** |
| Multi-tenancy | In the first release | Agreed; style to be confirmed (section 3.5) |
| Schema owner | .NET when shared; PyMarten when standalone, producing the same schema (section 3.4) | **Proposed** |
| Database access | Async-first, psycopg 3 | **Proposed** |

Python 3.14 is chosen for three features PyMarten will use: template strings for safe raw SQL, deferred annotations
for models that refer to each other, and `uuid7()` in the standard library. How `uuid7()` values sort next to the ids
Marten 10 generates still has to be checked.

## 2. Scope

Full parity is reached in stages. A feature counts as done only when the same scenario gives the same stored data and
results in .NET and Python.

### 2.1 Parity roadmap

Phases are described in section 9.

| Area | Features | Phase |
|---|---|---|
| Event store | Start, append, fetch, stream state, metadata | 2 |
| | Live aggregation; `fetch_for_writing`, `fetch_for_exclusive_writing` and `fetch_latest` for live aggregates | 2 |
| | Conjoined and database-per-tenant tenancy | 2 |
| Documents | Load, store, insert, update, delete, soft delete | 3 |
| | Lightweight, identity-map and dirty-tracked sessions | 3 |
| | Optimistic versions and numeric revisions, document metadata | 3 |
| | Id strategies, including HiLo; strongly typed ids; hierarchies | 3 |
| Querying | Filtering, ordering, paging, projections, child collections, includes, joins, grouping | 3 |
| | Raw SQL, batched queries, query plans, JSON streaming, full-text search | 3 |
| | Patching and bulk insert | 3 |
| Schema | Create, compare, migrate and export; every index type; foreign keys; partitioning | 4 |
| Projections | Single-stream, multi-stream, event, flat-table, composite, custom | 5 |
| | Inline, live and async lifecycles; enrichment; side effects | 5 |
| Async daemon | Progress, high-water mark, leader election, rebuilds, parking, dead letters | 6 |
| | Subscriptions, waiting for non-stale data | 6 |
| Advanced events | DCB, natural keys, archiving, compacting, skipping | 7 |
| | Upcasting, rewriting, data masking, binary payloads, bulk append | 7 |
| Advanced tenancy | Per-tenant partitions, sharded databases, tenant administration | 7 |
| Extensions | PgVector, PostGIS, TimescaleDB | 7 |
| Operations | Command line, OpenTelemetry, health checks, projection testing | 7 |

### 2.2 Same result, different form

| .NET | Python |
|---|---|
| LINQ | SQLAlchemy-style queries (section 8) |
| Compiled queries | A function that returns a query. Building the SQL took 0.3 to 0.6 ms of CPU time in a measurement, of about 2.7 ms for a whole query, so there is no separate feature to save it |
| `AddMarten()` and dependency injection | A plain `DocumentStore` that any framework can use |
| `ToJsonArray()`, `StreamJsonArray()`, `StreamPagedJsonArray()` | `query.json()`, with `to_text()`, `stream()` and `to_page()` |
| `ToJsonPageByCursorAsync()`, for JSON only | `query.page_after()`, or `query.json().page_after()`; both sides read each other's cursors |
| `ToAsyncEnumerable()` | `query.stream()` |
| `StubEventStream`, for tests without a database | `pymarten.testing.StubEventStream`, whose `appended` has the data of the events |
| `session.Events.StreamLatestJson<Order>(id, stream)` | `await session.events.fetch_latest_json(Order, order_id)`, which returns a `str` |
| `ProjectionScenario`, which records steps and then runs them | `pymarten.testing.ProjectionScenario`, whose calls act at once, so that a test uses plain `assert` |
| A hosted service that runs the daemon | The application holds the daemon, as a context manager or with `start` and `stop` |
| ASP.NET Core helpers | An optional web integration, later |

### 2.3 Left out

- **.NET-only parts:** EF Core projections, source generators, AOT, F# and NodaTime support
- **Compatibility switches:** `RestoreV8Defaults()`, `RestoreV9Defaults()` and similar
- **Older storage:** `mt_upsert_*` document functions, 32-bit event numbers, upgrades from Marten 9 or earlier
- **`Rich` append mode:** PyMarten appends with `QuickWithServerTimestamps`, the default, or plain `Quick`. It can
  still share a database with a .NET store that uses `Rich` (section 3.1)
- **Older append methods,** in favour of `fetch_for_writing`, which Marten "very strongly recommends":

  | Left out | Marten's documentation says | Use instead |
  |---|---|---|
  | `AppendOptimistic` | "may not be very effective" | `fetch_for_writing` |
  | `Append` with an expected version | "preserved for backward compatibility" | `fetch_for_writing` |
  | `AppendExclusive` | Locks without loading the aggregate | `fetch_for_exclusive_writing` |
  | `UseExclusiveLockOnConcurrentAppends` | "little reason left to turn it on" | The default lock |

- **`Marten.Newtonsoft`:** PyMarten reads and writes the System.Text.Json format only
- **Obsolete members:** anything Marten 10.7 marks as obsolete, such as `UseOptimizedProjectionRebuilds`
- **Repeated overloads:** five `LoadAsync` overloads become one `load()`

The **storage** is not trimmed. Columns Marten 10.7 creates but no longer uses, such as the two threshold columns in
`mt_event_progression`, are kept, because the schemas must match exactly.

.NET stores sharing a database with PyMarten must run Marten 10 and should not restore older defaults. A store that uses
Newtonsoft should move to System.Text.Json first. Until then, sharing with it is unsupported: simple values may look the
same, but polymorphic members carry Newtonsoft's own `$type` metadata. PyMarten should detect unsupported features where
the schema reveals them and refuse to start,
rather than write partly correct data.

## 3. Compatibility contract

Marten has no network protocol. Compatibility means agreeing on the Postgres schema, the stored JSON, and the
behaviour of the SQL that writes them.

### 3.1 Appending

All appends go through `mt_quick_append_events` (`src/Marten/Events/Schema/QuickAppendEventFunction.cs`).
The function locks the stream row, checks the version, draws sequence numbers and inserts the events.

Its parameters, in order:

| Parameter | Present |
|---|---|
| `stream`, `stream_type`, `tenantid` | Always |
| `event_ids`, `event_types`, `dotnet_types`, `bodies`, `bdatas` | Always |
| `causation_ids`, `correlation_ids`, `headers`, `user_names` | Each only if that metadata is enabled, here with `event_metadata` |
| `timestamps` | Only in `QuickWithServerTimestamps`, the Marten 10 default |
| `tag_*_values`, `tag_hstores` | Only if DCB tag types are registered |
| `expected_version` | Always; defaults to null, meaning no check |

It returns an array: the stream's final version, followed by one sequence number per event.

Because the signature depends on .NET configuration, PyMarten reads the live signature from the Postgres catalog at
startup and compares it with its own settings.

Marten creates this function whatever append mode the .NET store uses. For `Rich` and `Quick` stores it has no
`timestamps` parameter, so PyMarten uses its `Quick` form for both, and the database sets the event time. Appending
from both sides at once to a `Rich` store must be proven by the compatibility tests (section 7.2).

Errors to translate:

| Error | Meaning | PyMarten exception |
|---|---|---|
| `MT001` | Stream is archived | `ArchivedStreamError` |
| `MT003` on append | Version mismatch | `ConcurrencyError` |
| `MT003` on start | Stream already exists | `StreamAlreadyExistsError` |
| `23505` on `mt_streams` during start | Lost a race to create the stream | `StreamAlreadyExistsError` |
| `23505` on `mt_streams` during append | Lost a race to create the stream | `StreamVersionError`. .NET 10.7.0 gives the raw error |

Like .NET, a save is tried up to four times when Postgres reports an error such as a deadlock, which proves that nothing
was saved.

`start_stream` passes an expected version of 0.

### 3.2 What the function does not do

The .NET client does more around an append than call this function. These gaps matter:

1. **Inline projections do not run.** See below; this affects the target stores.
2. **Sequence gaps.** A transaction that fails after drawing sequence numbers leaves a gap that can delay the
   .NET daemon's high-water mark. .NET writes tombstone events to fill such gaps, in the background after the failed
   save. PyMarten writes the same rows. Their timestamp is `-infinity`, which Python's `datetime` cannot hold, so
   future queries across streams must leave tombstones out or convert it. Released Marten 10.7.0 loses tombstones when
   the store is disposed straight after a failed save (GH-6453, fixed later). PyMarten waits for them.
3. **Lock order.** When one save appends to several streams, .NET first locks them in one statement, in stream id
   order (`LockStreamsForAppend`). PyMarten must use the same order to avoid deadlocks.
4. **Daemon wake-up.** .NET has an optional `pg_notify` when events are appended. Without it, the daemon should still
   find events by polling, only later.

#### Inline projections

Marten runs inline projections inside the .NET session. When Python appends an event, it is saved but the projected
document is not updated. This is worse than a delay:

- For an inline aggregate, .NET's `FetchLatest` and `FetchForWriting` load the stored document and trust it
  (`src/Marten/Events/Fetching/FetchInlinedPlan*.cs`), so .NET could make decisions on wrong state.
- The next .NET append probably folds only its own events onto that document, so Python's events would stay missing
  until a rebuild. That logic is in JasperFx.Events, so the compatibility tests must confirm it.

| Option | Assessment |
|---|---|
| **Move affected projections to async** | **Recommended.** No duplicated logic, and one owner per projection |
| Python calls a .NET service, which appends | Good fallback where a document must be updated in the same transaction |
| Write the same projection in Python too | Only for a projection that must stay inline. Both versions need shared tests proving they give identical documents |
| Rebuild after Python writes | Rejected as routine: wrong data in between; useful only for repair |

What moving to async means for the .NET apps:

- The async daemon must be running.
- Documents read by query or `LoadAsync` become eventually consistent.
- For single-stream aggregates, `FetchLatest` and `FetchForWriting` still return current state, because Marten applies
  any events the daemon has not reached. `QueryForNonStaleData` can wait for the daemon in other cases.
- Marten supports the switch with `SubscribeAsInlineToAsync()`, if the projection's structure is unchanged. It needs
  **system downtime**: Marten's docs warn that events can be skipped in a blue/green or rolling deployment. **Switch
  before Python starts writing**; otherwise rebuild the projection to pick up Python's events.

PyMarten runs inline snapshots written in Python, but it can never run projections written in C#. It appends the events
first, which locks the stream, and then reads, folds and writes the snapshot in the same transaction. Handlers therefore
see real versions and sequence numbers, and simultaneous appends cannot overwrite each other's work. .NET folds before
the append. A snapshot that is missing, or behind its stream, is completed from the stored events. `mt_version` is the
version of the stream, always as a `bigint`. As in .NET, an event that the aggregate ignores leaves the snapshot alone.

Multi-stream projections lock each document they change, with an advisory lock, before they read it. Marten warns that
simultaneous saves can overwrite each other's changes to such documents. Between Python writers they cannot. .NET does
not take these locks, so a multi-stream projection that both sides run inline still has that risk.

**Natural keys** have the same weakness. The table that finds a stream by its key is updated by whoever appends the
event. If Python appends events that set or change such a key, the aggregate must be registered in Python too.

**Tags** are the ids in Marten's Dynamic Consistency Boundaries. Each tag type has a table, or all of them share an
`hstore` column. `mt_dcb_tag_version` has a version for each tag, and for each tag together with a type of events. A
boundary reads the versions before the events. A save compares them, and gives new ones to the tags of the events that it
appends. Both sides lock the versions in the same order, so that they do not deadlock. This only works if everybody who
appends knows the same tag types: the append function has a parameter for each. PyMarten therefore refuses to append if
the function has a parameter for a tag type that is not registered. Reading still works.

The database does not reveal which projections are inline, so PyMarten cannot detect a mistake, and nothing stops Python
from appending to a stream that has a .NET-only inline projection. Before Python writes events, check every inline
projection of the .NET store that consumes them. This includes multi-stream projections that consume the same event
types, not only the stream's own aggregate.

### 3.3 Event types

- `type` holds the alias. By default this is the class name in snake case: `OrderShipped` becomes `order_shipped`.
- .NET looks up the alias first, and falls back to `mt_dotnet_type` only if the alias is not registered
  (`src/Marten/Events/EventDocumentStorage.cs`, `Resolve`). If several types have the alias, `mt_dotnet_type` decides.
- PyMarten does the same: `register_as("placed", PlacedV2, dotnet_type="Shop.V2.Placed, Shop")`. Types can only share an
  alias if each has a `dotnet_type`. The one that was registered first also gets events without any.
- PyMarten writes a null `mt_dotnet_type` unless it was given one, so **.NET must register every event type Python writes**.
  Otherwise .NET raises `UnknownEventTypeException`, which can stop a projection. A .NET type name can optionally be
  configured per event.
- Stores using `SmarterTypeName` or `FullTypeName` need explicit aliases in Python.
- `mt_streams.type` holds the aggregate alias. Python uses the .NET alias, set explicitly where names differ.

### 3.4 Schema ownership

- **Shared with .NET:** .NET creates and migrates the schema. PyMarten only validates it at startup, checking tables,
  column types and function signatures, and stops with a clear list of differences.
- **Standalone:** PyMarten creates and migrates the schema itself, and the result matches Marten 10.8's exactly for the
  same settings.

To find out what must change, PyMarten creates what the store needs among the temporary objects of its connection, reads
both that and the real schema from the PostgreSQL catalogue, and undoes the temporary part. PostgreSQL thus settles
whether two definitions are the same. The statements that turn one description into the other also work in reverse, which
gives the script to undo a migration. The rules are those of Weasel 10.5, Marten's schema library:

- Only tables that the store knows are touched. Their columns, indexes and foreign keys that it does not know are dropped.
- Defaults and nullability of existing columns are not compared, nor are check constraints that others added.
- A new copy of a duplicated field is filled from the JSON.
- `AutoCreate.NONE` counts as `CREATE_OR_UPDATE` when changes are asked for explicitly.

A migration is one transaction per call, under the advisory lock of .NET (4004). `add_tenants` first takes the one
under which .NET 10.7 adds tenants, 4596 with a hash of the schema. It refuses to touch what .NET made for
features that PyMarten does not have, such as other parameters of the append function. Nor does it remove partitions
when the store has no `partition_by`: a store that lacks the setting would undo the work of another. `AutoCreate.ALL` never replaces the tables of the event store.

Partitioned document tables are those of .NET, down to the names, but documents move differently. PostgreSQL wants the
column that decides about the partition in the primary key, so an id is only unique within a partition. When that field
of a document changes, or a deleted document is stored again, **.NET leaves the old row behind**, and finds the document
twice. PyMarten moves the row, removes what .NET has left when it saves the document, and until then loads the latest
one. Queries of either side do find both. Two sessions that store the same new document at once, with different
values, can still both succeed. Partitions of `RollingPartitions` are only dropped by an explicit call, while .NET also
does so when it applies its schema at startup. .NET 10.7 does not recognize the limits of partitions by a `DateOnly`,
even its own, so it rebuilds such a table each time; let PyMarten own that schema, or use a time.

The tenants of `ManagedTenantPartitions` are in the `mt_tenant_partitions` of .NET, so either side can add and remove
them. Both keep the partition of a tenant that shares it with others. PyMarten also creates the tables of documents when
it adds tenants, attaches a partition again when more tenants share it, and has an error for unknown tenants.

A database has one schema owner. Marten's migration can drop columns it does not expect, as its version 10 migration
guide describes, so two owners that disagree would damage each other's tables.

### 3.5 Multi-tenancy

Sessions carry a tenant: `store.lightweight_session(tenant="acme")`. "Multi-tenancy" covers several Marten setups:

| Style | What PyMarten needs | First release |
|---|---|---|
| Conjoined: shared tables with `tenant_id` | Pass the tenant on writes, filter by it on every read | Yes |
| Database per tenant | `MultiDatabaseStore` with a `Tenancy`: `StaticDatabases`, `SingleServer`, `DatabaseTable` or `DatabasePool` | Yes |
| Per-tenant event partitions | `partition_events_by_tenant`; a sequence, a mark and progress for each tenant | Yes |
| Sharded database pool | `DatabasePool`, with Marten's tables, lock and hash | Yes |

Rules:

- In a multi-tenant store, opening a session without a tenant is an error in Python, unless explicitly allowed.
  Marten's fallback tenant is `*DEFAULT*`.
- Every read is tenant-filtered. With conjoined tenancy the same stream id can exist in two tenants, so a missing
  filter would leak data. With per-tenant partitions, `seq_id` is not unique across tenants either.
- Tenant ids must follow the store's `TenantIdStyle`, which can force upper or lower case.
- `StoreOptions.allow_default_tenant=False` is `DefaultTenantUsageEnabled = false`. A session of a multi-tenant type
  needs a tenant even without this, but `DEFAULT_TENANT` counts as one.
- **Global projections** store events under `*DEFAULT*` whatever the session's tenant. Register them in Python with
  `is_global=True` too, or it would write their events to the wrong tenant. As in .NET, a stream is global if it was
  started for such an aggregate, or gets one of its events, and an inline projection still sees the tenant that appended
  an event. Unlike .NET 10.7, `Archived` alone does not make a stream global. There, no tenant can archive its own streams
  with that event once a global projection is registered. So to archive a global stream, append `Archived` to what
  `fetch_for_writing` returns, or use the session for `DEFAULT_TENANT`.

What .NET does with a database per tenant, and so does PyMarten:

- Events have the id of their tenant in `tenant_id`, also in a database for one tenant with single tenancy. Tenants that
  share such a database cannot use the same stream ids. With conjoined tenancy they can.
- Positions of events name the database. Its identifier is the name given to `StaticDatabases`, the name of the database
  for `SingleServer`, and the id of the tenant for `DatabaseTable`, where tenants that share a database each have their
  own entry.
- `mt_tenant_databases` contains connection strings for Npgsql. PyMarten translates them, leaves out settings that only
  Npgsql has, and refuses to write settings that only libpq has.
- There is no default tenant. A disabled tenant is refused with an error of its own.
- As in .NET, a session refuses tenants of other databases, by what is known without asking the server. Each `Tenancy`
  tells this with `holds`. Streams that belong to all tenants are in every database.
- The sessions of `query_across_databases` can load by id, too. If several tenants of a database have the same id, `load`
  and `fetch_stream` fail. .NET returns the document that it finds first, and mixes the events.

Row level security (`row_level_security`) uses the policy, setting and names of .NET, so both sides can share it. What
differs is how sessions use it:

- The setting only lasts for a transaction. .NET sets it for the connection, and resets it afterwards.
- Every setting that a document type names is set, not only that of the store.
- The changes of `for_tenant` are saved as the tenant that they are for. A query for several tenants fails unless the
  role may see all rows. In .NET, the rows of others are missing.
- PostgreSQL cannot `COPY` to such a table, so `bulk_insert` always goes through a temporary one. `rebuild` truncates the
  table, because no tenant can see all rows.
- While a table is changed, its owner is exempt from the policy. Otherwise, rows that have to move would be lost.
- As in .NET, a store without this setting removes the policy when it updates the schema.

`DatabasePool` is the sharded tenancy of .NET:

- `mt_database_pool` and `mt_tenant_assignments` are the same tables, and both sides take the advisory lock 41730001 while
  they choose a database. An assignment is final unless you name another database. No data is moved then.
- `HashAssignment` uses the hash of .NET (FNV-1a over UTF-16 units). .NET reads the databases in no particular order, so a
  new tenant can still get another database there. It does not matter, because the choice is written down.
- The suffix of a partition is the id of the tenant. As in .NET, the names of tables have it in lower case with `_` for
  other characters than `a-z`, `0-9` and `_`, but the name of the sequence has it as it is. Tenants whose names become the
  same, such as `a-b` and `a_b`, share the partitions of a database.
- Removing a tenant deletes everything it has. .NET 10.7 only drops partitions, so without
  `partition_events_by_tenant` the events stay, and are there again if the tenant comes back.
- .NET uses the schema `tenants` for `mt_tenant_partitions` unless told otherwise. PyMarten uses that of
  `ManagedTenantPartitions(schema=...)`, so set the same one.

One `DocumentStore` for each database does the work, with one shared set of registrations. This is different from .NET:
one object runs the daemons of all databases, and a session for `query_across_databases` refuses to load by id or to
read streams if the tenants of a database share tables, because an id is not unique there.

## 4. JSON

The settings use Marten's own vocabulary:

```python
store = DocumentStore(
    dsn,
    schema="public",
    stream_identity=StreamIdentity.GUID,
    json=JsonOptions(casing=Casing.DEFAULT, enums=EnumStorage.INTEGER),
)
```

| Setting | Options | Default, as in Marten |
|---|---|---|
| Casing | `DEFAULT`, `CAMEL`, `SNAKE` | `DEFAULT`: .NET member names, usually PascalCase |
| Enums | `INTEGER`, `STRING` | `INTEGER` |
| Enums in columns (`column_enums`, .NET's `DuplicatedFieldEnumStorage`) | `INTEGER`, `STRING` | As in the JSON |

**Write strictly, read leniently.** Writes use exactly the configured format. Reads accept unambiguous alternatives,
such as an enum as an integer or a name, or a decimal as a number or a string.

| Type | Handling |
|---|---|
| Field names | Derived from the Python name and casing; explicit alias for exceptions such as `OrderID` |
| `Decimal` | Written as a JSON number, never through `float`; Pydantic's default is a string |
| `timedelta` | Written in .NET form (`01:00:00`); Pydantic's default is ISO 8601 |
| `datetime` | Must be timezone-aware; .NET's seventh fractional digit is lost in Python |
| String enums | Mapped to the .NET member name (`SHIPPED` to `Shipped`), or in the JSON to the one that `@json_names` gives it, for .NET's `[JsonStringEnumMemberName]` |
| Enums as dictionary keys | Always that name, whatever the setting for enums, as .NET does |
| Computed fields | Written, as .NET writes properties without a setter, and never read; they are calculated again |
| Unions | The value itself. Models are told apart by a `Literal` field, or by the fields that only some have. `$type` as the alias of such a field reads and writes what .NET stores for `[JsonDerivedType]` |
| Pydantic serializers | Used for the field or model they are for. Reading that back is up to its validators |
| Unknown fields | Ignored on events; must be preserved on documents, or saving deletes data .NET wrote |

Custom .NET converters are handled with per-type overrides. PyMarten can also sample existing rows at startup and warn
if the casing or enum format looks wrong. This is a warning only, since the database does not record the settings.

## 5. Public API

Marten's names are kept, in Python form, so its documentation still helps PyMarten users.

| .NET | Python |
|---|---|
| `store.LightweightSession()` | `store.lightweight_session()` |
| `store.IdentitySession()`, `DirtyTrackedSession()` | `store.identity_session()`, `dirty_tracked_session()` |
| `store.QuerySession()` | `store.query_session()` |
| `session.LoadAsync<Order>(id)` | `await session.load(Order, id)` |
| `session.QueryForNonStaleData<Order>(timeout)` | `session.query_for_non_stale_data(Order, timeout)`, with `or_stale=True` for `ReturnStaleData` |
| `session.LoadManyAsync<Order>(ids)` | `await session.load_many(Order, ids)` |
| `.Include(x => x.CustomerId, customers)` | `.include(Customer, customers, on=o.customer_id)`, with `key=` for another field than the id |
| `session.Store(order)`, `Insert`, `Update`, `Delete` | `session.store(order)`, `insert`, `update`, `delete` |
| `session.SaveChangesAsync()` | `await session.save_changes()` |
| `session.Events.StartStream<Order>(id, e)` | `session.events.start_stream(id, e, aggregate=Order)` |
| `session.CreateBatchQuery()`, then `batch.Load<Order>(id)`, then `batch.Execute()` | `await session.batch(session.load(Order, id), ...)` |
| `session.Events.FetchForWriting<Order>(id)` | `await session.events.fetch_for_writing(Order, id)` |
| `RollUpByTenant()`, `TenancyGrouping = TenancyGrouping.AcrossTenants` | `self.roll_up_by_tenant()`, `self.across_tenants()`. The documents then belong to no tenant without saying so |
| `stream.TryFastForwardVersion()` | `stream.fast_forward()` |
| `session.Events.FetchForExclusiveWriting<Order>(id)` | `await session.events.fetch_for_exclusive_writing(Order, id)` |
| `session.Events.FetchLatest<Order>(id)` | `await session.events.fetch_latest(Order, id)` |
| `session.ForTenant("acme")` | `session.for_tenant("acme")` |
| `session.VersionFor(order)` | `session.version_for(order)` |

Python conventions used throughout:

- `snake_case` names, no `Async` suffix, and keyword arguments instead of overloads
- `async with` for lifetimes and `async for` for streaming results
- Full type hints checked in strict mode, with a `py.typed` marker, and `Protocol` for extension points
- Standard-library types (`UUID`, `Decimal`, `datetime`) and frozen dataclasses for options
- One exception hierarchy under `MartenError`


```python
class OrderPlaced(BaseModel):
    customer_id: UUID
    total: Decimal


class OrderShipped(BaseModel):
    carrier: str


type OrderEvent = OrderPlaced | OrderShipped


class Order(BaseModel, frozen=True):
    id: UUID
    total: Decimal
    shipped: bool = False

    @classmethod
    def evolve(cls, order: Order | None, event: Event[OrderEvent]) -> Order | None:
        match event.data:
            case OrderPlaced(total=total):
                return cls(id=event.stream_id, total=total)
            case OrderShipped() if order:
                return order.model_copy(update={"shipped": True})
        return order


def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None:
    return OrderShipped(carrier=command.carrier) if order and not order.shipped else None


store.events.register(OrderEvent)

async with store.lightweight_session() as session:
    session.events.start_stream(order_id, OrderPlaced(...), aggregate=Order)
    await session.save_changes()

await store.decide(Order, order_id, ship, ShipOrder(carrier="DHL"))  # again, if someone else was faster

async with store.query_session() as session:
    events = await session.events.fetch_stream(order_id)
    order = await session.events.aggregate_stream(Order, order_id)
```

- A session is a unit of work. Nothing is written until `save_changes()`, which uses one transaction.
- Leaving the `async with` block does not save. Unsaved work is discarded.
- The decider pattern is the standard: `evolve` and `decide` are pure functions, and the state is frozen. Examples and
  new features start from it. `create` and `@applies` stay, because Marten's conventions are the same.
- `store.decide` can repeat a decision after a conflict because it is pure. Marten itself has no such method; it leaves
  this to the aggregate handlers of Wolverine. It is built on `fetch_for_writing`, which loads the state and guards its
  version, and stores nothing of its own.
- If a session fetches a stream twice, saving checks the version of the last fetch, as in Marten. But events that were
  decided on the first one are still checked against that; Marten would save them.
- An unregistered event type raises an error on read, as in .NET.

## 6. Structure

```text
src/pymarten/
  store.py            DocumentStore and options
  session.py          unit of work
  connection.py       the connection of a session
  liveness.py         notices that a connection leads nowhere
  serialization.py    JSON as .NET writes it
  documents/          mapping, tables, changes, queries
  events/             registry, append, fetch, aggregation
  schema/             creation, migration and validation
  errors.py
tools/
  parity_catalog.py   generates the parity catalogues
tests/
  parity/             Marten's test catalogues and the porting plan
  compliance/         ported compliance suites
  unit/
  compat/             two-way tests
  compat/dotnet/      small .NET app using Marten 10.8
```

PyMarten depends on psycopg, Pydantic and SQLAlchemy Core.

## 7. Testing

Three layers, each answering a different question:

| Layer | Question |
|---|---|
| Compliance | Does PyMarten behave as every Critter Stack store must? |
| Baseline | Does it match Marten's own, more specific behaviour? |
| Compatibility | Can it share a live database with .NET Marten? |

### 7.1 Compliance and baseline tests

Marten 10.8 runs shared suites from the MIT-licensed `JasperFx.Events.ComplianceTests` package (3.44.0-alpha.3), which ships as
C# source, alongside its own test projects. `tests/parity` catalogues both:

| Source | Contents |
|---|---|
| `compliance.json` | 132 suites, 1,713 tests (1,903 when tests shared between suites are counted in each) |
| `baseline.json` | 7,126 tests in Marten's own projects |
| `plan.toml` | The phase for each suite, or the reason it is excluded |

The rules, checked on every test run:

- Every suite and test project is planned or excluded with a reason. This mirrors Marten's own suite inventory check.
- A Python test names what it ports: `@pytest.mark.compliance("EventAppendCompliance.<test>")`, or `baseline`.
- A suite listed as `ported` must have a Python counterpart for every test.

**Compliance suites are ported in full, before the feature they cover is written.** They run against each supported
combination of settings, as Marten's do. Baseline tests are ported only where they add something the compliance suites
do not. Tests of features listed in section 2.3 are listed with a reason under
`excluded_tests` in `plan.toml`.

LINQ suites are ported as the equivalent PyMarten query, comparing results.

To move to a newer Marten, regenerate the catalogues. New suites then fail the check until they are planned.

A second package, `JasperFx.Events.ComplianceTests.DotNet`, is not catalogued yet. It should be reviewed for anything
that is not specific to .NET.

### 7.2 Compatibility with .NET

This is built **before** the event store, because it defines what "done" means. A small .NET app creates the schema and
reads or writes on request. Tests run against a real Postgres (15 and latest).

1. .NET writes, Python reads.
2. Python writes, .NET reads.
3. Both append to the same stream, alternately and concurrently.
4. Python appends, and a .NET async projection processes the events.
5. Python appends to a stream with an *inline* projection, to record exactly what goes wrong. Then the projection is
   switched to async, to prove the fix.
6. Python appends to a store whose .NET side uses `Rich` mode, alternately and concurrently.
7. Two tenants use the same stream id, and neither side ever sees the other tenant's events.

These run for each combination of casing, enum storage and stream identity, plus metadata on and off. Values cover the
hard cases: large and precise decimals, dates with offsets, durations, nulls, enums, nested objects and Unicode.

So far (`tests/compat`), 1 to 4 run for each stream identity and for single and conjoined tenancy, with default JSON
settings on the latest Postgres. So do documents, in both directions, and .NET Marten's own schema check accepts the
tables, indexes and functions that PyMarten creates or changes. Both sides also migrate copies of one schema between many
configurations, with the same result, including the stored rows. Tombstone rows are compared, and the .NET daemon moves past failed Python saves. The
rest is still to do.

Stored rows and JSON are also compared directly, not only through each side's lenient reader. The schema PyMarten
creates is compared with Marten's in the same way.

### 7.3 Code quality

`ruff` for linting and formatting, `mypy` in strict mode, `pytest`, and `uv`
with a lock file. CI covers Python 3.14 and 3.15.

## 8. Documents

```python
o = fields(Order)

orders = await (
    session.query(Order)
    .where(o.total > 100, o.customer.city == "Berlin")
    .where(col(o.status).in_(["paid", "shipped"]))
    .order_by(desc(o.placed_at))
    .limit(20)
    .to_list()
)
```

LINQ syntax is not ported, because Python has no expression trees. The goal is the same query capability and results.

Type checkers and editors take `fields(Order)` for an `Order`, so they know its fields, without generated code or a plugin.
They take `o.status` for a `str`, which has no `desc()` or `in_()`. Two known idioms fill the gap: the functions `desc`,
`asc` and `not_` of SQLAlchemy, and the `col(field)` of SQLModel, which has the type of
the field in SQL, so that its methods are known. A condition has the type `bool`
then, so signatures accept that, but a real `True` or `False` is refused when the query is built.

Python itself evaluates `and`, `or`, `not`, `in` and `is`, which would silently drop part of a query. Conditions refuse
them; use `&`, `|`, `not_()`, `in_()` and `is_(None)`.

Raw SQL is fully supported through template strings, which send values as parameters:

```python
orders = await session.query_sql(Order, t"where data ->> 'Carrier' = {carrier}")
```

SQLAlchemy Core writes the SQL. Before it was adopted, a prototype showed that it can:

1. Produce the same JSON expressions as Marten, with field names as literals rather than bound parameters, so that
   Postgres can use indexes .NET created.
2. Handle nested fields, child collections and every casing.
3. Produce SQL that runs directly through psycopg.

`fields(Order)` returns SQLAlchemy expressions that look up JSON names when the query runs, because the casing belongs to
the store and not to the model.

Document writes also need care. Marten 10 no longer creates `mt_upsert_*` functions for documents
(`docs/documents/storage.md`), so PyMarten generates equivalent SQL, including version checks.

Grouping and joins follow SQLAlchemy too. The conditions that hide documents, such as those for tenants and soft deletes,
apply to each joined type. For an outer join they are part of the join, so the other side is kept. .NET Marten joins two
sources at most, and refuses some conditions after an outer join; PyMarten has neither limit. Documents can also be
joined with a query for events, for the data of one type of event, or for streams. Its conditions are part of the join.

`each(o.lines)` stands for the items of a list. Joining it does what `SelectMany` does in .NET, and leaves the fields of
the document available. In .NET, operators after `Take` work on that page. SQLAlchemy does not agree, so PyMarten
refuses them unless `from_self()` comes first. A second `order_by()` adds to the first, also as in SQLAlchemy.

`Index(..., concurrent=True)` builds an index with `CREATE INDEX CONCURRENTLY`, like `IsConcurrent` in .NET. Only
`apply_all_configured_changes_to_database()` does so, and the first use of a table just warns: the build waits for older
transactions, which could be the one of the session that needs the table.

With foreign keys, `save_changes` writes a document after those it refers to, and deletes it before them. Projections
that run together do the same, whatever the order they are registered in. Changes to one document always keep their
order. .NET puts all deletes first, so it cannot delete an author in the same session that moves the last book to
another one. Python can.

Fields annotated with `Metadata` are filled in from the columns, and queries on them use the columns. What the session
says is also put on the document before it is written, because .NET does so, and reads the headers only from the JSON.

`session.patch(Order, id)` and `patch_where(Order, *conditions)` change parts of documents with Marten's own SQL
functions, and then refresh the duplicated columns. The methods are those of .NET, except that `where=`, `key=` and
`every=` replace overloads, and `remove_where` and `remove_key` have names of their own.

Identity-map and dirty-tracked sessions work as in .NET. Storing another object with the id of a known document is an
error, unless the model is frozen, because a changed copy is then the only way to change it. What events and projections
read never comes from the map, and a document that an inline projection has written is loaded again. Documents of other
tenants, found by a query that asks for them, are not tracked: their ids can be the same, and saving them would move
them to the tenant of the session.

Ids can be of a type of their own, a `RootModel` around a UUID, a string, an integer or a date:
`class OrderId(RootModel[UUID], frozen=True)`. Such value types can also be used in other fields and in events. They are
stored as the value alone, as those of Vogen and StronglyTypedId are. A plain C# `record struct` needs a JSON converter
that does the same, because .NET would otherwise write `{"Value": ...}`. `NewType` works too, but only type checkers
see it.

The `pymarten` command has the commands of .NET that are about Marten, with the same options, and the JSON of
`event-query`, `stream-query` and `projection-run` has the same shape. It finds the store as `module:attribute`, as web
servers do, because there is no host to ask. Naming a projection that does not exist is an error, where .NET does
nothing and reports success. `resources`, `check-env`, `codegen`, `db-dump --by-feature` and `stream-query --where` are
missing.

**Deliberate differences from .NET Marten 10.7.0**

| Topic | .NET | PyMarten | Why |
|---|---|---|---|
| Durations over a day | Casts `1.02:00:00` to an interval, which Postgres reads as 1.02 days | Reads it as a day and two hours | The .NET result is wrong |
| Integer ids | Assigned by `Store()` | Assigned by `save_changes()` | Reserving them needs the database, and `store` is not async |
| Optimistic concurrency without a version field | The session remembers the version | The document remembers it | It also works across sessions |
| Raw SQL on tenanted types | Sees every tenant | Sees the session's tenant | Safety |
| Type name, if none is registered | Always written | Left as it was | Python does not know the .NET name |
| A new stream with the id of a deleted one | Folds its events into the document that the old stream left | Starts a new document | Deleted data must not come back |
| Turning numeric revisions off | Fails with an SQL error | Gives the documents new versions | Nothing of value is lost |
| Deleting all documents | Also deletes all events, and the counters for numeric ids | Deletes documents | The name says so, and an id must not be assigned twice |
| Initial data | Stored when the host starts | Stored by `populate_initial_data()` or `reset_all_data()` | There is no host |
| `CREATE_ONLY`, when an existing table differs | Fails | Leaves it alone when it is first used, if it fits; fails when asked to apply all changes | An extra index is no reason to stop |
| `ALL`, when a column cannot be converted | Fails with an SQL error | Replaces the document table, as documented | Marten's documentation promises this |
| Tombstones in event queries | Returned as events | Left out | They only mark sequence numbers that a failed save used up |
| `IsArchived` in a condition on events | Also finds archived events | Refused, unless `include_archived()` is called | A condition should not change which events are looked at |
| `QueryEventsAsync(EventQuery)` | Takes the filters as an object | Conditions and `to_page()` | One way to query |
| Rank of a text search | The search is given a second time, and can differ from the first | `match.rank` | It cannot rank by something else than was searched |
| `ApplyEventDataMasking` | `IncludeStream` with a filter, `IncludeEvents` | Conditions on `Event`, at least one | One way to say which events |
| Rewriting events | Also as a job of Wolverine, with its cursor in `mt_event_range_marks` | Only as a call, which reports its cursor | There is no Wolverine for Python |
| Upcasting binary events | Not possible | Possible from the old class | The function gets an object, whatever its format was |
| Binary documents | `BinaryData` of an `IBinaryDocument`; selecting only that fails | Any field of type `BinaryData` | Fields have Python names, and types can say how they are stored |
| URLs, IP addresses and paths | A `Uri` is text | `AnyUrl`, `IPv4Address`, `PurePath` and the like are text | Pydantic writes some URLs in another way than they were given, such as with a slash at the end. .NET keeps what it was given |
| How documents are stored, for tools | `IDocumentStoreDiagnostics`, `DocumentStoreUsage` | `store.describe_documents()` | Tables, ids, tenancy, versions, indexes, partitions and subclasses |
| Bytes of a document type inside an event or another document | Lost | Text in the JSON, as for other bytes | Data must not get lost |
| Conditions on the data of binary events | Find nothing | Refused | The database cannot look into the data |
| Natural keys of a plain `string` or `int` | Read from the only property of that type that the event has, even if the method does something else | The method is called | The only string of an event may be something else |
| `NaturalKeyFor()` | Sets the key when a projection is registered | A method with `@natural_key_source` that returns the key | One way to say it |
| Mapped natural keys | Checked when the store is built | The owner must be registered first | Mistakes show at the line that makes them |
| Tag types | Any type with one public value | A `RootModel` | It is what ids are too |
| `TagWith`, `TagEventsBy` | Two methods, the second for all events | `tag_with`, also with `BaseModel` | One way to say it |
| One document for each tag | `SingleTagProjection`, or `[AggregateByTag]` on the document | `snapshot(…, by_tag=…)`, or `identity_from_tag` as the only rule | One way to say it |
| Building the document of a tag again | `RebuildSingleTagAsync` | `rebuild_identity`, as for one stream | The document has an id in both cases |
| Listing the tags of a type | By the name of the class or the suffix | By the class | The result has tags of that class |
| An unknown tag type | Refused when the session is saved | Refused when the event is appended | Mistakes show at the line that makes them |
| What conflicts with a boundary | `DcbConflictScope` can include all events with a tag, whatever their types | Only events that the query finds | This is the default, and the recommended one |
| Query plans | Classes with `IQueryPlan` or `IBatchQueryPlan` | Functions that take a session; `batch` takes what any of them returns | A function is all that it needs |
| Streams of a session that are not saved yet | `PendingChanges.Streams()`, with actions that can be changed | `pending_streams`, which cannot | Changes go through `events` |
| Fetching a stream for writing with an empty UUID | Works until something is appended | Refused, like an empty string | Mistakes show at the line that makes them |
| Overwriting an event that does not exist | Does nothing | `EventNotFoundError` | A correction must not get lost |
| Vector searches | Methods for documents with and without the distance; a wrong length is an error of its own | `vector_search` always returns matches with their `distance` | One way to search |
| PostGIS | `NearestToAsync` and others, which return whole documents, also deleted ones and those of other tenants, and switch the store to Newtonsoft | `spatial(field)` with `is_within`, `distance_to`, `contains` and `intersects` for any query, and `SpatialIndex` | They are queries like others. The stored GeoJSON is the same. A document without a shape is not found; in .NET it makes the search fail |
| Versions a change depends on | `DeleteExpectedVersion`, `DeleteExpectedRevision`, `AssertExpectedVersion`, `AssertExpectedRevision` | `delete_expected_version` and `assert_expected_version`, for both kinds of versions | The type of the document says which kind it is |
| Settings for all document types | `Policies`, with a method for each, or any code | `StoreOptions.document_defaults`, with the settings that make sense for all; `informational=False` for `DisableInformationalFields()` | As in .NET, the table of dead letters follows them, and what a registration says comes first |
| Schemas | `Events.DatabaseSchemaName`, and `DatabaseSchemaName` of a document type | `event_schema`, and `register(schema=)`; everything is where .NET puts it | An n-gram index of a type with its own schema works. .NET 10.7 looks for the function in the wrong schema |
| Names of tables in SQL | `Options.Schema.For<T>()`, `ForEvents()`, `ForStreams()` | `{Order}`, `{Event}` and `{StreamState}` in the SQL | Nobody has to put names together |
| Options of the event store | `EnableUniqueIndexOnEventId`, `EnableEventTypeIndex`, `UseMandatoryStreamTypeDeclaration` | `unique_event_ids`, `index_event_types`, `mandatory_stream_types` | Bulk inserts also refuse streams without a type, which .NET lets pass |
| Session options | `SessionOptions` with `Timeout`, `IsolationLevel`, `ForTransaction()`, `ConcurrencyChecks`; every command may take 5 seconds | `SessionOptions` with `timeout`, `isolation`, `connection`, `check_versions`; no limit by default | A limit that nobody asked for surprises. A save that fails undoes itself, but not the rest of the caller's transaction |
| Own schema objects | `Storage.ExtendedSchemaObjects` and `FeatureSchemaBase`, with the classes of Weasel | `StoreOptions.schema_objects`, or `schema_objects` of a projection, with tables of SQLAlchemy, and SQL for functions and sequences; `TenantTable` for `PartitionPerTenant()` | SQL needs no model of its own, because PostgreSQL does the comparison |
| Columns of fields | `Duplicate(x => x.Status, pgType:, configure:, notNull:)` | `duplicated=[Duplicate("status", type=…, not_null=True, indexed=False)]` | A plain name is enough without these. In place of `configure:`, leave out the index and give one of your own |
| Indexes by tenant | `StartIndexesByTenantId`, for a type or as a policy | `start_indexes_by_tenant`, for a type or in `document_defaults` | |
| Rights on tables | `Migrator.Role`, and templates with `GRANT` | `schema_role`, and `alter default privileges` | PostgreSQL does what the templates are for, also for tables that come later |
| Changes for other tenants | `AnyTenant()` or `TenantIsOneOf()` in the condition | `tenants=None` for all, or `tenants=["a", "b"]`, for `delete_where`, `patch_where` and so on | |
| Time | `Events.TimeProvider` | `clock`, a function | |
| Names of nested events | `EventNamingStyle.SmarterTypeName` | `event_names=nested_event_alias` | Any function of the class works. Generic events are named as in C#: `Renamed[str]` is `Renamed<string>` |
| Waking daemons | `UseListenNotifyForEventAppends` | `notify_daemons` | On the same channel, so each side wakes the daemons of the other |
| Several servers | `MultiHostSettings`, with a preference for reading and one for writing | `read_from` for sessions that only read; the rest uses the primary server | Tables can only be created and written there |
| Errors of the application | `ExceptionTransforms` | `translate_error`, a function | It is not asked about errors that are tried again |
| A session whose transaction has failed | `SessionTransactionUnusableException` | `SessionUnusableError`, with what failed as its cause | With a connection of your own, only what failed is undone, so both go on |
| The statement that failed | `MartenCommandException.CommandText` | A note on the error (`__notes__`), which tracebacks show | Without the values of parameters |
| Logging | `IMartenLogger` and `IMartenSessionLogger` | The logger `pymarten.sql` on the level DEBUG, and `session.request_count` | As usual in Python. Values of parameters are never logged |
| Logging of schema changes | The same logger, or that of the database | The logger `pymarten.schema`: that something changes on the level INFO, and the SQL on DEBUG | Applications often want one without the other |
| Selecting a field that a stored document lacks, such as a new one | The default of the C# type, 0 or `false` | The default of the model, as in the loaded document. `None` if it may be `None`, if the class of the document does not have the field, or with `distinct()` and `group_by()` | A selected field is what the loaded document has |
| `!=` on plain values in a list | `Words.Any(w => w != "a")` finds documents that do not have the word | Finds documents that have another word | That is what it says |
| `!=` on the fields of items in a list | Also finds stored nulls, but not items without the key | Finds both | Both are `None` when they are read |
| Progress that is ahead of the events | `TryCorrectProgressInDatabaseAsync` reads the sequence, then moves back what is above it | `correct_projection_progress` locks the progress before it reads the sequence | A daemon that goes on in between would be moved back, and apply events twice |
| Projections whose documents share a table | A rebuild deletes the documents of all classes in it, unless `TeardownDataOnRebuild` is off, which keeps wrong ones of its own. The base class decides whether there are revisions | A rebuild deletes what is of the classes that the projection builds. The base class must have `Concurrency.REVISIONS` | Nobody expects a rebuild to delete what it does not build again. Without revisions, nothing tells which events a document has seen |
| Projections of streams of one type | `FilterIncomingEventsOnStreamType` has no effect on inline and live projections, or on parts of a composite one | `stream_type` is refused there. Rebuilding one document and `fetch_document_events` follow it, too | A setting that does nothing hides a mistake |
| Connections that hang | Every command has a time limit, 30 seconds by default | After 15 seconds, another connection asks the database whether it still works for this one. If not, the connection is given up, those that are idle are replaced, and what the lost session had locked is free again (`check_connections_after`). Connecting has the same limit, unless `connect_timeout` is given | A limit would also end what may take long, such as waiting for a rebuild. PyMarten applies events within a transaction, so a lost session would block the projection |
| Rare events among many | When loading takes too long, .NET first looks for the next event that matches, and then goes on in steps of 10,000 | The page covers a tenth of the sequence numbers, or a tenth of that, until the database allows it (`statement_timeout`) | PyMarten has no time limit unless it is given one. Each step is saved, so the projection gets ahead anyway |
| Retries of reads | Everything except timeouts, three times, configurable with Polly | Lost connections and errors that pass, three times. Not within a transaction, nor for `query_rows` and `next_sequence_value` | Wrong SQL fails again anyway, and SQL of the user can write |
| Free SQL | `AdvancedSql.QueryAsync<T1, T2, T3>()`, up to three types, each selected with `row(…)`; the columns of a document have to be listed in the right order | `session.query_rows((A, B, …), t"select {A:a}, …")`, any number of types, or `stream_rows` instead of `StreamAsync` | `{A:a}` writes the columns of a document, so they cannot be wrong |
| HiLo | `HiloSequenceDefaults`, `HiloSettings`, `UseIdentityKey()` | `StoreOptions.hilo`, and `hilo` and `identity_key` of `register` | They have to be the same on both sides, or ids clash |
| TimescaleDB | `UseTimescaleDB()` with a target for each table | `partition_by=Hypertable(…)` for documents, and `hypertable` of a `FlatTableProjection` | It is another way to split a table. Neither side wants to change what the other one made |
| Vector projections | A class with a provider; `MapFromAggregate` must be async | `VectorProjection` with a function that calls the model; may be inline too | Inline projections see the events that are being saved |
| Vector and hybrid searches of a subclass or with conditions | `Search` takes a filter, the extension methods do not | Any query with `where()` | They are queries like others |
| Conditions on list items | Often `@>` or JSON path | `@>` on the whole document for what is compared with `==`, so that any GIN index helps, and a subquery for the rest | One form that supports every condition |
| Side effects of a multi-stream projection that append to "its own" stream, when the id is no stream id | Go to a stream with an empty id | Refused | Nobody would find them |
| Changes that `BeforeSaveChangesAsync` makes to events | Saved without a timestamp or metadata, or lost | Saved like any other | Marten's issue 6455 |
| An error in a session listener after the commit | The next save writes the same changes again | They are done | They are saved |
| An error in a daemon listener before the commit | Logged, and the work is saved | The work is undone and repeated | Marten's documentation promises "at least once" |
| `HardDeleteWhere` on soft-deleted types | Listeners are not told | Told, like other deletions by a condition | They would miss it |
| Events that projections or subscriptions append in the daemon | Listeners are not told | Told | They would miss them |
| What the daemon notes about its projections | Can be turned off with `EnableExtendedProgressionTracking` | Always noted, only when something changes; `DaemonOptions.status_heartbeat` adds regular signs of life | It is on by default in Marten 10 |
| Starting and stopping one projection of a running daemon | `StartAgentAsync` and `StopAgentAsync`, with the name of a shard | `start_projection` and `stop_projection`, with the projection and, if wanted, a tenant | Nobody has to know how the names of shards are made |
| A projection that failed | Is paused until the daemon is started again | Is paused, but tried again after a while | Trouble that passes needs nobody |
| Waiting for no projection at all | Reached at once | Refused | It would be a mistake |
| Rebuilding one document of a projection that is behind, without a daemon | From all events of the stream | As far as the projection is | The other events still need their side effects |
| A version of a part of a composite projection | Ignored; that of the composite projection counts | Refused | It would have no effect |
| Inline documents of a stream to which the daemon appends | Updated with the next save to that stream | Updated at once | They should not be out of date |
| Lists with a column of their own | `List<T>` cannot be saved in 10.7.0, arrays can | A list of plain values has an array column, others `jsonb` | Fixed the same way in .NET after 10.7.0 |
| Patches with a field of another type, a value the model would not accept, or the id | Written | Refused | The document could not be read afterwards |
| Documents that events refer to | `EnrichEventsAsync` with `group.EnrichWith<T>().ForEvent<E>().ForEntityIds(…).AddReferences()` | `enrich_with(T, E, rule)` and `enrich_with_many` in the constructor of the projection | `References[T]` comes right after the event that refers to it, so the result does not depend on how events fall into pages. Everything else is code in `enrich_events` |
| Event projections that append events | Possible | Refused; a subscription can do that, and an aggregate projection in `raise_side_effects` | A rebuild would append them again |
| Enriched events | Only for projections in the daemon | Wherever the aggregate is built, also inline and live | The same events must give the same aggregate |
| `ApplyMetadata` of a projection | Called when all events of a batch are applied, once for each. Live and inline, also for events that the projection does not handle | `apply_metadata` is called right after each event that the projection handles, except with `determine_action` | The document does not depend on which events were applied together, so that a rebuild gives the same one |
| Cache for writing | Keeps the very aggregate that the caller got | Keeps a copy, and forgets everything when events are rewritten, projections rebuilt or data deleted through the same process | A caller that changes the aggregate would otherwise change what the next one gets |

A flag that is missing counts as not set, as in .NET, and `!=` leaves out missing values, as .NET 10.7.0 does.

**Safeguards.** The first use of a type compares its table with its registration. Unknown columns are refused, because
leaving them empty would mislead .NET queries. Unknown JSON properties are kept with the loaded document and written back.

## 9. Phases

1. **Test foundation:** the parity catalogue, then the .NET app, Postgres setup and first fixtures
2. **Event store:** the first release
3. **Documents and querying**
4. **Schema management:** enables standalone use
5. **Projections**
6. **Async daemon and subscriptions**
7. **Advanced features:** the rest of the parity roadmap

Each async projection should belong to one language, because both must have the same logic. Running the same one on both
sides is safe otherwise: PyMarten locks the row with the progress of a projection for each batch, .NET checks that the
row has not changed, and both use the same advisory locks to divide the work. The daemon works as follows:

- One transaction holds a batch of events, its documents and the progress. So each event is applied exactly once.
- The high-water mark waits at a gap for as long as an open transaction could fill it, with the evidence .NET uses. It also
  waits for every prepared transaction in the database, because one can have drawn a number without leaving a trace.
- With partitions for archived streams, an id can belong to an archived stream and a live one, if strict ids are off. The
  append function may then find either, so PyMarten inserts such events itself. .NET only does so when it starts a stream.
  PyMarten never removes partitions, because a store in Python that lacks the setting would do that to one of .NET.
- With `partition_events_by_tenant`, each projection runs once for every tenant, and the names of its progress end with
  that, such as `Orders:All:acme`. As in .NET, one lock is for all tenants of a projection. One query reads the marks of
  all tenants, and new tenants are found while the daemon runs. A batch locks the row of its tenant, so removing one waits
  for that batch, and nothing is written for it afterwards. .NET 10.7 leaves the sequences of removed tenants behind, and
  reports them as missing when it checks a schema, even its own.
- A daemon has four transactions at a time for each database, and projections take turns for them. Events are only loaded
  within one, so there is no need for .NET's `TenantLoadBudget`, which limits the memory that many tenants take.
- What was missing when the mark went on is noted as in .NET. With `late_events`, the daemon with the first shard looks for
  events that turn up there, and each daemon repairs its own projections of single streams. The other side can do either.
- A projection that fails parks the document, with the rows and rules of .NET. What is parked is read from
  the database for each batch, so either side can park, replay and discard.
- **A .NET daemon in Solo mode takes no locks, and remembers what is parked.** Replay or discard there while it runs, or
  it will not notice, and hold back later events. In HotCold mode PyMarten sees its lock, and asks it to do the work.
- With `park_failures=False`, every projection waits. `daemon.failures` has the errors, with a note about the event.
  Skipping what fails, as Marten 9 did, is left out.
- Errors of the database or network park nothing, not even if they are only the cause of another error, because other
  documents would fail as well. The projection waits and tries again.
- A projection of many streams parks if it can find the events of one document: by the stream or a tag, or in the slice
  index that `use_slice_index()` keeps. The index has the table, rows and marks of .NET. A replay from it goes on with
  the stored document, because old rows are deleted after a while. An event that cannot be read still makes the whole
  projection wait, because nobody knows to which documents it belongs.
- Other projections are tried again, with growing delays. They do not run while they have parked documents, because they
  would skip their events.
- OpenTelemetry gets the spans and metrics of .NET, under the same names, except that a space or other character that
  OpenTelemetry for Python refuses in the name of a metric becomes `_`. A page is loaded and applied in one transaction, so
  the lag is measured once, after it. Counters of your own belong into a `SessionListener`.
- What is known about skipped events is deleted when they are repeated, in a rebuild or by rewinding a subscription.
  Rewinding in .NET also deletes it for the event before the first one that is repeated. PyMarten keeps that.
- With `shard_count`, shards have the names, slices and locks of .NET, and `Name:All` is fenced off in the same way. A
  rebuild is still one transaction that reads the events once, and then sets all shards to the same position. .NET
  replays each shard by itself. Daemons in Python divide the shards evenly, with one more advisory lock that all of them
  hold together. In .NET, the first process to start usually has all of them, unless Wolverine places them. A daemon with the old number notices a rebuild when it next applies events.
- A composite projection is one shard. Its parts record the same progress, as in .NET. PyMarten refuses to run one whose
  parts have not applied the same events, such as after adding a part, because it would repeat or miss events. Rebuild it.
- Later stages can also query what earlier ones wrote. In .NET they only receive `Updated` and `ProjectionDeleted`.
- **.NET 10.7.0 does not create or fill a flat table that is part of a composite projection**, but records progress for it,
  and fails when an event deletes a row. Register it on its own if .NET runs it. PyMarten supports it.
- Flat tables are written with plain upserts that do what the functions of .NET do, so those functions need not exist. The
  columns must be exactly those of the projection, because only an event that changes all of them may add a row.
- The definition of a projection is stored in the table and JSON of .NET, but in Python's words: names of modules and
  types, and hashes of the syntax tree of each method, without comments, docstrings and layout. So the two sides cannot
  compare theirs. PyMarten takes over a definition that .NET stored without a warning. .NET warns about one of PyMarten,
  because it does not know better. A mix that .NET has noted stays one until a rebuild.
- Unlike .NET, the columns of a flat table are a part of its definition, and a rebuild by identity that goes on with
  other code than it began with does not count as clean.
- Flat tables combine the changes to a row in Python, as .NET 10.8 does in SQL, but only where the result is certain:
  tables with constraints are written event by event, where .NET keeps their order in groups. A rebuild in SQL is one
  statement in one transaction, not ranges of 50,000 events. Before it, a query checks every value, where .NET compares a
  sample. A single value in another form lets the whole rebuild go through Python.
- A subscription that starts from the present skips what was appended while no daemon ran, as in .NET. The present is noted
  before `start()` returns, so later events are never missed. A lost connection does not move it.
- A save archives and un-archives streams before it appends, and deletes streams last, as in .NET. Streams that a
  projection archives, itself or for an `Archived` event, follow once every projection has read the events.
- An `Archived` event works only if a projection has a document for the stream, as in .NET. A rebuild that meets the event
  again archives the stream again, and one that finds the stream archived does not bring its document back.
- Side effects run in the transaction of the batch, in the order of .NET: the events they append come after everything
  else, and are projected in a later batch, even if the stream was archived meanwhile. If they fail, the whole batch is
  undone and tried again, because they are about more than one document. Replaying a parked document has only the side
  effects that were missed. Messages are handed to the outbox just before the commit, once the rest has succeeded.
- A version of a projection above 1 has progress, parked documents and, for aggregates, a table of its own. As in .NET, it
  has no side effects up to the event that the previous version had reached when the new one started. Stop the old one
  before, or both have side effects for the events after that. Old tables are never removed, and old progress only by
  `store.delete_projection_progress`.
- `rebuild_single_stream` takes the row lock of the projection's progress, like any batch, or that of the stream if the
  projection is inline. It is refused if another process has the advisory lock of the projection.
- A floor in `mt_event_projection_floors` applies to all versions of a projection or subscription, and wins over the start
  it asks for, except the present. Rebuilds and rewinds respect it too.
- `StartFrom.after_inline()` skips what was appended before the daemon first ran the projection, whoever appended it. So
  stop all processes that still run it inline, start the daemon, and only then let others append.
- A rebuild is one transaction. In .NET, readers see missing documents while it runs. For an inline projection, it
  blocks appends, so that no event is missed or applied twice.

## 10. Risks and open questions

**Risks**

- **Key behaviour lives outside the Marten repo.** Marten 10.8.0-alpha.3 uses JasperFx.Events 3.44.0-alpha.3 and Weasel 10.6.4. Neither
  source is checked out on this machine, and those package versions are not in the local NuGet cache. Event naming edge
  cases, tombstones and daemon rules must be checked there.
- **Parity is a large, moving target.** Marten's core library alone is over 100,000 lines, and it keeps changing.
  The roadmap table must stay honest about what is done.
- **Marten changes its internals.** The append function is not a published interface. Each PyMarten release should
  state the Marten versions it was tested with, and CI should test new ones.
- **Inline projections** (section 3.2) are the biggest risk to correctness. .NET changes must ship before Python writes.

**Questions**

1. Can the affected inline projections move to async? If any cannot, which ones?
2. Which tenancy style is used: conjoined, database per tenant, per-tenant partitions or sharded?
3. Are there any global projections?
4. Which casing, enum storage and stream identity do the stores use? Which ones use
   Newtonsoft, and can they move to System.Text.Json?
5. Is this an official JasperFx project? If so, Marten could publish a schema and settings manifest, including which
   projections are inline. That would replace much of the guesswork in sections 3 and 4.
