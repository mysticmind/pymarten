# Coming from .NET Marten

PyMarten has the features of Marten 10, and the same names wherever Python has no idiom of its own. Methods are written
in `snake_case` and have no `Async` at the end.

| .NET | Python |
|---|---|
| `DocumentStore.For(opts => ...)` | `DocumentStore(dsn, StoreOptions(...))` |
| `opts.Schema.For<Customer>().Index(x => x.City)` | `store.documents.register(Customer, indexes=[Index("city")])` |
| `opts.Policies.AllDocumentsSoftDeleted()` | `StoreOptions(document_defaults=DocumentDefaults(soft_deleted=True))` |
| `opts.Projections.Snapshot<Order>(SnapshotLifecycle.Inline)` | `store.projections.snapshot(Order, SnapshotLifecycle.INLINE)` |
| `store.LightweightSession()` | `store.lightweight_session()` |
| `session.Query<Customer>().Where(x => x.City == "Paris")` | `session.query(Customer).where(fields(Customer).city == "Paris")` |
| `.OrderByDescending(x => x.Name).Take(10).Skip(20)` | `.order_by(desc(c.name)).limit(10).offset(20)` |
| `.Select(x => x.Name).Distinct()` | `.select(c.name).distinct()` |
| `.Include(...)`, `.GroupJoin(...)` | [`include`](/documents/querying/include), [`join` and `outer_join`](/documents/querying/joins) |
| `x.City.IsOneOf("Paris", "London")` | `col(c.city).in_(["Paris", "London"])` |
| `ToListAsync()`, `FirstOrDefaultAsync()`, `SingleAsync()` | `to_list()`, `first()`, `one()` |
| `ToPagedListAsync(1, 20)` | `to_page(1, size=20)` |
| `ToAsyncEnumerable()` | `stream()` |
| Compiled queries | [A function that returns a query](/documents/querying/reusable) |
| `CreateBatchQuery()` | `session.batch(...)` |
| `MatchesSql("...")`, `QueryAsync<T>("...")`, `AdvancedSql` | [`query_sql` and `query_rows`](/documents/querying/sql), with template strings |
| `session.Events.StartStream<Order>(id, ...)` | `session.events.start_stream(id, ..., aggregate=Order)` |
| `FetchForWriting<Order>(id)` | `fetch_for_writing(Order, id)`, or better [`decide`](/events/deciders) |
| `Apply`, `Create` and `ShouldDelete` methods | `evolve`, or `@applies`, `create` and `should_delete` |
| `EventProjection` with `Project` methods | [`EventProjection`](/events/projections/event-projections) with `@projects` |
| `services.AddMarten().AddAsyncDaemon(DaemonMode.HotCold)` | `store.projection_daemon(DaemonOptions(mode=DaemonMode.HOT_COLD))` |
| `UseTenantPartitionedEvents` | `StoreOptions(partition_events_by_tenant=True)` |
| `AddGlobalProjection` | `snapshot(..., is_global=True)` |
| `ConcurrencyException` | `ConcurrencyError` |

## What is different

- **There is one recommended way.** What Marten keeps for older applications is not here, such as `AppendOptimistic`.
- **`CREATE_OR_UPDATE` is not the default.** Without `auto_create`, PyMarten leaves the schema alone, because .NET may own it.
- **Nothing is generated or compiled.** There is no code generation, and there are no compiled queries.
- **There is no container.** Pass the store to whatever needs it. A projection is an object that you make, so give it what
  it needs in its constructor.
- **`await` only where something is sent to the database.** `session.store` and `session.events.append` only collect.

Before both work on the same database, read [Sharing a database with .NET](/sharing-with-dotnet).
