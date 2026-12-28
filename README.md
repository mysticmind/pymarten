# PyMarten

[Marten](https://martendb.io) for Python: a document database and event store on PostgreSQL. It uses the same tables and
JSON as .NET Marten 10.7, so both can work on one database.

**Status:** in development, and ready to try out. Do not use it on production data yet.

Needs Python 3.14 and PostgreSQL. Install it with `pip install <path to this folder> "psycopg[binary]"`.

## Quick start

Save this as `shop.py`, set `DATABASE_URL`, and run it. It creates its own tables, and updates them when you change
the configuration.

```python
import asyncio
import os
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid7

from pydantic import BaseModel, Field

from pymarten import AutoCreate, DocumentStore, Event, StoreOptions, col, desc, fields


# A document is a Pydantic model with an id.
class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    city: str
    joined: datetime
    tags: list[str] = []


# Events are Pydantic models too.
class OrderPlaced(BaseModel):
    customer_id: UUID
    total: Decimal


class OrderShipped(BaseModel):
    carrier: str


type OrderEvent = OrderPlaced | OrderShipped


# The state of an order. Each event leads to the next one.
class Order(BaseModel, frozen=True):
    id: UUID
    total: Decimal
    carrier: str | None = None

    @classmethod
    def evolve(cls, order: Order | None, event: Event[OrderEvent]) -> Order | None:
        match event.data:
            case OrderPlaced(total=total):
                return cls(id=event.stream_id, total=total)
            case OrderShipped(carrier=carrier) if order:
                return order.model_copy(update={"carrier": carrier})
        return order


class ShipOrder(BaseModel):
    order_id: UUID
    carrier: str


# Decides what happens. This is a plain function, so it can be tested without a database.
def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None:
    if order is None:
        raise LookupError(f"there is no order {command.order_id}")
    return OrderShipped(carrier=command.carrier) if order.carrier is None else None


async def main() -> None:
    options = StoreOptions(schema="shop", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(os.environ["DATABASE_URL"], options) as store:
        customer = Customer(name="Asha", city="Chennai", joined=datetime.now(UTC), tags=["vip"])
        order_id = uuid7()

        # Nothing is written until save_changes, which writes everything in one transaction.
        async with store.lightweight_session() as session:
            session.store(customer)
            session.events.start_stream(order_id, OrderPlaced(customer_id=customer.id, total=Decimal("99.50")))
            await session.save_changes()

        c = fields(Customer)
        async with store.query_session() as session:
            print(await session.load(Customer, customer.id))
            print(
                await session.query(Customer)
                .where(c.city == "Chennai", col(c.tags).contains("vip"))
                .order_by(desc(c.joined))
                .limit(10)
                .to_list()
            )

        # If someone else changes the order in the meantime, it decides again.
        command = ShipOrder(order_id=order_id, carrier="DHL")
        await store.decide(Order, order_id, ship, command)
        async with store.query_session() as session:
            print(await session.events.aggregate_stream(Order, order_id))


asyncio.run(main())
```

## Documents

| To | Write |
|---|---|
| Save | `session.store(doc)`, or `insert` and `update` to insist that it is new or exists |
| Read by id | `await session.load(Customer, id)`, `load_many(Customer, ids)`, `check_exists(Customer, id)` |
| Delete | `session.delete(doc)`, `delete(Customer, id)`, `delete_where(Customer, c.city == "Pune")` |
| Change parts, without loading | `session.patch(Customer, id).set(c.city, "Pune").increment(c.visits).append(c.tags, "new")`, or `patch_where(Customer, c.city == "Pune")` |
| Search | `session.query(Customer).where(...).order_by(...).limit(...)`, then `to_list()`, `first()`, `one()`, `count()`, `exists()`, `to_page(1, size=20)`, `sum(...)` |
| Pick values | `.select(c.name, c.city).distinct()` |
| Group | `session.query(Customer).group_by(c.city).having(func.count() > 1).select(c.city, func.count())`, with SQLAlchemy's `func` |
| Join | `session.query(Customer).join(Order, o.customer_id == c.id).select(c, o.total)`, or `outer_join` |
| Items of lists | `line = each(o.lines)`, then `session.query(Order).join(line).select(o.id, line.quantity)` |
| Make objects | `.select_as(Summary, name=c.name, city=c.city)` |
| One per value | `.distinct_on(o.customer_id).order_by(desc(o.placed_at))` |
| Continue after `limit` | `.limit(10).from_self().where(o.total > 100)` |
| Page through many | `page = await query.order_by(o.placed_at, o.id).page_after(cursor, size=50)`, with `page.next_cursor` for the next one |
| Not hold all in memory | `async for order in session.query(Order).stream():` |
| Get JSON | `await query.json().to_text()`, or `query.json().stream()` as the response of a web server; `load_json(Order, id)` |
| Look at the plan | `await query.explain(analyze=True)` |
| Use SQL | ``await session.query_sql(Customer, t"where d.data ->> 'City' = {city}")`` |
| Read several things at once | `customer, count = await session.batch(session.load(Customer, id), session.query(Order).count())`, in one trip to the database |

`c = fields(Customer)` has the fields of the model, and editors suggest them after `c.`. Compare them with `==`, `<` and so
on, and combine conditions with `&`, `|` and `not_(...)`, each comparison in parentheses. Python's `and`, `or`, `not`, `in`
and `is None` do not work here, and raise an error. The rest has the names of SQLAlchemy:

| To | Write |
|---|---|
| Sort | `order_by(desc(c.joined), c.name)` |
| Look into a text | `c.name.startswith("A")`, `col(c.name).istartswith("a")`, `col(c.name).contains("nn")` |
| Compare with several values | `col(c.city).in_(["Pune", "Chennai"])`, `col(c.city).not_in([...])` |
| Find what is missing | `col(c.city).is_(None)`, `col(c.city).is_not(None)` |
| Look into a list | `col(c.tags).contains("vip")`, `col(c.tags).length() > 2` |
| Look into a list of objects | `col(c.orders).any(lambda order: order.total > 100)`, `col(c.orders).all(...)` |
| Reach into an object | `c.address.city`, or `col(c.address).city` if the address can be `None` |

`col(field)`, as in SQLModel, is the field itself. Type checkers and editors take `c.city` for a `str`, and `col` tells them
what else queries can do with it, so that they suggest it and find typos. Only for objects do they allow anything. Without a
type checker, `c.city.in_([...])` does the same.

Comparisons with null follow SQL, as in .NET: `c.city != "Pune"` does not find customers without a city.

A field can have one of several types. Conditions and orders name the one they are about:

```python
class Invoice(BaseModel):
    id: UUID
    payment: Card | Cash | None = None


i = fields(Invoice)
await session.query(Invoice).where(col(i.payment).is_type(Card)).to_list()
await session.query(Invoice).where(col(i.payment).as_type(Cash).amount > 50).to_list()
```

The fields that `Card` and `Cash` have tell them apart. If these are the same, give both a field with a `Literal` type.

Fields with `@computed_field` are stored too, so queries can use them. They are calculated again when a document is read.

Types that need settings are registered before they are used:

```python
store.documents.register(
    Customer,
    soft_deleted=True,
    concurrency=Concurrency.OPTIMISTIC,
    indexes=[Index("city"), Index("name", unique=True)],
)
```

`Index` has the options of PostgreSQL, such as `where`, `casing` and `include`. `FullTextIndex` and `NgramIndex` are for
searches, over fields or, with `FullTextIndex(sql="...")`, over an expression of your own:

```python
article = fields(Article)
match = text_search(article, '"snow fox" -desert')
await session.query(Article).where(match).order_by(desc(match.rank)).to_list()
```

To search by meaning, store vectors that a model made from the text. This needs the extension
[pgvector](https://github.com/pgvector/pgvector) on the server. `hybrid_search` combines it with a text search:

```python
store.documents.register(Article, indexes=[FullTextIndex("body"), VectorIndex("embedding", dimensions=1536)])

vector = await embed("animals in winter")
for match in await session.query(Article).vector_search(article.embedding, vector, limit=5):
    print(match.document, match.distance)
await session.query(Article).hybrid_search(text_search(article, "winter"), article.embedding, vector)
```

A `VectorProjection` makes such vectors from events, and calls the model only for texts that have changed.

For places and areas there is [PostGIS](https://postgis.net/). Fields with the types of `pymarten.geometry`, such as
`Point`, are stored as GeoJSON:

```python
store.documents.register(Shop, indexes=[SpatialIndex("location")])

shop = fields(Shop)
here, place = Point.at(-122.33, 47.61), spatial(shop.location)
nearby = session.query(Shop).where(place.is_within(5000, of=here)).order_by(place.distance_to(here))
```

[TimescaleDB](https://github.com/timescale/timescaledb) can split a table by time, compress or drop old parts, and keep
totals. This works for documents, and for a `FlatTableProjection` with a `hypertable`:

```python
store.documents.register(
    Reading,
    partition_by=Hypertable(
        "taken_at",
        chunk=timedelta(days=1),
        compress_after=timedelta(days=30),
        aggregates=[ContinuousAggregate(name="hourly", every="1 hour", select="avg(value) as average")],
    ),
)
```

A foreign key makes the database check that another document exists. `save_changes` then puts everything in an order that
this allows:

```python
store.documents.register(Invoice, foreign_keys=[ForeignKey("customer_id", Customer, on_delete=CascadeAction.CASCADE)])
```

`subclasses=[Company, Person]` stores those in the same table. `session.query(Customer)` then finds all of them, each as
its own class, and `session.query(Person)` only that class.

An aggregate can have a class for each of its states, so that a decider sees from the class what is possible. Register
them after the snapshot:

```python
store.projections.snapshot(Article, SnapshotLifecycle.INLINE)
store.documents.register(Article, subclasses=[Draft, Published])
```

Marten records when and by whom documents are changed. Annotate a field to see it on the document, and to use it in
queries:

```python
class Order(BaseModel):
    id: UUID
    changed_by: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None
    created_at: Annotated[datetime | None, Metadata.CREATED_AT] = None


session.metadata.last_modified_by = "alice"
```

`store.identity_session()` returns the same object whenever it loads the same document, also one that is not saved yet.
`store.dirty_tracked_session()` does so too, and `save_changes()` also saves the documents you have changed, without
`store()`:

```python
async with store.dirty_tracked_session() as session:
    order = await session.load(Order, order_id)
    order.status = "sent"
    await session.save_changes()
```

`session.eject(order)` makes a session forget a document, and `session.pending_changes` tells what it would save.

One session can change the data of several tenants, all in one transaction: `session.for_tenant("acme").store(order)`.
With several databases, they must share one.

Tenants can also have databases of their own. All of them have the same documents, events and projections:

```python
tenancy = StaticDatabases({"acme": (acme_dsn, ["acme"]), "others": (others_dsn, ["globex", "initech"])})
async with MultiDatabaseStore(tenancy) as store:
    async with store.lightweight_session(tenant="acme") as session:
        ...
    async with store.projection_daemon():  # for all databases, also those that are added later
        ...
    overdue = await store.query_across_databases(lambda session: session.query(Invoice).to_list())
    acme = await store.for_tenant("acme")  # a DocumentStore, for everything else
```

`SingleServer(admin_dsn)` creates a database for each tenant when it is first used, and `DatabaseTable(dsn)` reads the
databases from the table that .NET also uses, so that you can add and disable tenants while the application runs.
`SingleServer(admin_dsn, new_databases=NewDatabase(owner="app"))` says how they are created.
`DatabasePool(dsn, {"shard_01": first_dsn, "shard_02": second_dsn})` gives each new tenant one of several databases, and
partitions of its own there. `HashAssignment`, `SmallestDatabase`, `ExplicitAssignment` or a class of yours chooses which.
This is the sharded tenancy of .NET, with the same tables.

Your own SQL can be part of it too: `session.queue_sql(t"update stock set count = count - 1 where item = {item}")`.

`store.bulk_insert(customers)` stores many documents much faster than a session, from a list or a generator. All of them
are stored or none. `BulkInsertMode` says what happens to those that are already there.

A field of type `BinaryData` holds a file or other large content. It is stored as bytes in a column of its own instead of
in the JSON.

Ids are UUIDs, strings, integers or dates. `class CustomerId(RootModel[UUID], frozen=True)` gives them a type of their own.

Large tables can be split into partitions, so that a query for some values only looks at a part of the table:

```python
from pymarten import ListPartitions, Metadata, Period, RollingPartitions

store.documents.register(Issue, partition_by=ListPartitions("status", {"open": "Open", "done": ["Fixed", "Rejected"]}))
store.documents.register(Reading, partition_by=RollingPartitions("taken_at", Period.MONTH, ahead=2, behind=12))
store.documents.register(Customer, soft_deleted=True, partition_by=Metadata.DELETED)
```

There are also `RangePartitions` and `HashPartitions`. `StoreOptions(partition_tenants=...)` splits the tables of all
multi-tenant documents. With `RollingPartitions`, call `store.storage.apply_rolling_partitions()` regularly: it adds
those for the next months, and **drops the old ones with all their documents**. Splitting a table that has documents
copies them, so do that while nothing else runs.

`storage_parameters={"fillfactor": 90}` sets what PostgreSQL calls the storage parameters of a table, for documents that
change often. `StoreOptions(ngrams_without_accents=True)` lets `ngram_search` find "brûlée" with "brulee".

With `StoreOptions(partition_tenants=ManagedTenantPartitions())`, each tenant has a partition of its own. Add tenants
with `await store.storage.add_tenants(["acme", "globex"])` before they store anything, at any time.
`store.clean.delete_all_tenant_data("acme")` deletes all documents and events of a tenant, with or without partitions.

`StoreOptions(tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True)` does the same for the events, which is
`UseTenantPartitionedEvents` in .NET. Every tenant then has a sequence of its own, so no tenant waits for the events of
another, and the daemon keeps the progress of each projection for every tenant. Whatever takes a sequence number needs the
tenant too, and `daemon.rebuild(Order, tenant="acme")` rebuilds the documents of one. An event store that exists cannot be
split, but `ConjoinedToPartitionedMigration(old_store, new_store)` copies it into another schema or database, with all
sequence numbers.

With `StoreOptions(tenancy=TenancyStyle.CONJOINED, row_level_security=True)`, PostgreSQL itself keeps the documents of
tenants apart, also from your own SQL that forgets to. Connect as a role that is not a superuser, because those see
everything. Events have no such policy.

If all tenants should share some streams, say so when you register their aggregate:
`store.projections.snapshot(Catalogue, SnapshotLifecycle.INLINE, is_global=True)`. This is `AddGlobalProjection` in .NET.
Every stream that gets an event of such an aggregate then belongs to all tenants, so use these events for nothing else.

## Events

Write your rules as a *decider*: two pure functions, as in the example above.

- `evolve(state, event) -> state` builds the state. The state is `None` before the first event. Returning `None` deletes
  it.
- `decide(command, state) -> events` decides what happens: one event, several (`yield` them), or `None`. To refuse a
  command, raise an error. If it needs anything else to decide on, look that up before and put it into the command.

| To | Write |
|---|---|
| Decide on one stream, and save | `await store.decide(Order, order_id, ship, command)` |
| Save something else in the same transaction | `await session.events.decide(Order, order_id, ship, command)`, then `save_changes()`. That fails with `ConcurrencyError` if others have changed the stream |
| Decide on events of several streams | `decide_by_tags`; see [below](#deciding-on-events-of-several-streams) |

Tests need no database: `assert ship(ShipOrder(...), Order(...)) == OrderShipped(carrier="DHL")`.

You can also write an aggregate with a method for each type of event: a class method `create`, and methods marked with
`@applies` that change it or return the next one. For everything else, there are these methods of `session.events`:

| To | Write |
|---|---|
| Start or extend a stream | `session.events.start_stream(id, *events)`, `append(id, *events)` |
| Change a stream safely | `fetch_for_writing(Order, id)`, or `fetch_for_exclusive_writing` to lock it. `async with ... write_to_aggregate(Order, id) as stream:` also saves |
| Search all streams | `query_all_raw_events().where(e.timestamp > yesterday)`, where `e = fields(Event)`. Then as for documents: `to_list()`, `to_page(1, size=20)`, `count()`, ... Also `aggregate_to(Order)` and `aggregate_to_many(CustomerOverview)` |
| Search one type of event | `query_raw_event_data_only(OrderShipped).where(fields(OrderShipped).carrier == "DHL")` |
| Combine documents with events | `session.query(Order).join(session.events.query_raw_event_data_only(OrderShipped), e.stream_id == o.id).select(o, fields(OrderShipped).carrier)`. Also with `query_all_raw_events()` and `query_stream_states()` |
| Search archived events too | add `include_archived()` or `only_archived()` |
| Find streams | `query_stream_states().where(s.version > 100)`, where `s = fields(StreamState)` |
| Set a stream aside | `archive_stream(id)`, `unarchive_stream(id)`, or append `Archived(reason="...")` as its last event |
| Leave out events that were a mistake | `store.mark_events_as_skipped([4711])`, then repair what was built from them with `store.rebuild_single_stream(Order, id)` |
| Use a business name as id | `fetch_latest(Order, OrderNumber("A-17"))`, and the same for `fetch_for_writing`; see below |
| Find out why an aggregate is wrong | `await step_through(Order, events)` returns its state before and after each event |
| Shorten a long stream | `await compact_stream(Order, id, version=1000)` replaces its events up to there by one with a snapshot. If .NET reads the stream, it needs `opts.Events.AddEventType<Compacted<Order>>()` |
| Delete a stream for good | `tombstone_stream(id)`; documents built from it stay, unless you delete them too |
| Read | `fetch_stream(id)`, `aggregate_stream(Order, id, version=3)`, `fetch_stream_state(id)` |

To keep an aggregate as a document that you can load and query, register it before it is used. It is then brought up to
date in the same transaction as its events:

```python
store.projections.snapshot(Order, SnapshotLifecycle.INLINE)
```

An aggregate can have a natural key, such as an order number, to find its stream by. Mark the field, and write
a method that finds it in an event:

```python
class OrderNumber(RootModel[str], frozen=True):
    pass


class Order(BaseModel):
    id: UUID
    number: Annotated[OrderNumber, NaturalKey()]

    @natural_key_source
    @staticmethod
    def number_of(event: OrderPlaced) -> OrderNumber:
        return event.number
```

Two streams cannot have the same key: saving then fails with `DuplicateNaturalKeyError`. Another aggregate of the same
stream can use the key too, with `Annotated[OrderNumber, MappedNaturalKey(Order)]`.

Projections can also be classes. Register them with `store.projections.add(..., ProjectionLifecycle.INLINE)`:

| Class | Builds |
|---|---|
| `SingleStreamProjection[Order]` | One document per stream, with the methods outside the document |
| `MultiStreamProjection[Customer]` | Documents from many streams, grouped by rules: `self.identity(OrderPlaced, lambda e: e.customer_id)` |
| `EventProjection` | Whatever its `@projects` methods return or do for each event |

Instead of a method for each type of event, there can be one for all of them:

```python
type TripEvent = TripStarted | Arrival | TripAborted


class TripProjection(SingleStreamProjection[Trip]):
    def evolve(self, trip: Trip | None, trip_id: UUID, event: Event[TripEvent]) -> Trip | None:
        match event.data:
            case TripStarted(day=day):
                return Trip(id=trip_id, started_on=day)
            case Arrival(state=state) if trip:
                trip.state = state
            case TripAborted():
                return None  # deletes the document
        return trip
```

This is `evolve` as before, for when the state should not know its events. Override `evolve_async` to look something up in
a session, `enrich_events` to do that for many documents at once, or `determine_action` for documents that are
soft-deleted and can come back.

Events often refer to other documents. Say how, and these arrive as events of their own, looked up with one query for
many events:

```python
class OrderProjection(SingleStreamProjection[Order]):
    def __init__(self) -> None:
        super().__init__()
        self.enrich_with(Customer, OrderPlaced, lambda event: event.customer_id)

    @applies
    def on_customer(self, event: References[Customer], order: Order) -> None:
        order.customer_name = event.entity.name
```

With the `ASYNC` lifecycle, a daemon writes the documents. Run it in the background, in as many processes as you like:

```python
async with store.projection_daemon(DaemonOptions(mode=DaemonMode.HOT_COLD)):
    ...
```

It can also `catch_up()` once and return, or `rebuild(Order)` all documents of a projection. The daemons of .NET and
PyMarten record progress and take locks in the same way, so either can run a projection that both have registered under
the same name. Until a daemon has caught up, `fetch_latest` and `fetch_for_writing` add the events that are missing.

If many commands follow each other on the same streams, call `store.events.cache_for_writing(Order)`. This process then
remembers orders, and `fetch_for_writing` only reads what has happened since. Conflicts are found as before.

If a projection fails for one document, the daemon parks it and goes on with the others. Once the
projection is fixed, replay it, or give up the events that still fail:

```python
for parked in await daemon.parked_identities(Order):
    print(parked.identity, parked.natural_key, parked.exception_message)
await daemon.replay_parked_identity(Order, order_id)  # or discard_parked_identity
```

Other projections wait and try again.

To read what you have just written, wait until the daemon has got to it, in whatever process that runs:

```python
await session.save_changes()
position = session.last_appended_position  # str(position) fits into a header, and .NET understands it
result = await store.wait_for_projections(position, Order, timeout=timedelta(seconds=5))
if result.reached:
    order = await session.load(Order, order_id)
```

`store.projection_statuses()` tells what the daemon of this process does. `store.projection_progress()`, or
`store.progress_of("Order")` for just one, reads what all daemons have noted in the database, including those of .NET:
how far each projection is, and why it does not go on. Once a projection or an old version is gone for good,
`store.delete_projection_progress("Order:All")` removes what is left of it there.
`store.fetch_stream_stats(longest=3)` counts the streams of each type of aggregate and finds the longest, and
`store.describe_event_store()` lists the event types and projections that are registered.

If one document is wrong, for instance because someone changed it, repair it from its stream. The daemon can go on:

```python
await store.rebuild_single_stream(Order, order_id)
```

To change a projection without downtime, raise its `version`. The new one builds documents of its own, in a table such as
`mt_doc_order_2`, while processes with the old code go on with theirs. Use the `ASYNC` lifecycle, and switch over once it
has caught up:

```python
class OrderProjection(SingleStreamProjection[Order]):
    version = 2  # for a snapshot: store.projections.snapshot(Order, SnapshotLifecycle.ASYNC, version=2)
```

A projection class can also react to the documents it builds, by appending events or publishing messages. That happens in
the same transaction, and never during a rebuild:

```python
class OrderProjection(SingleStreamProjection[Order]):
    ...

    async def raise_side_effects(self, session, changes):
        if changes.snapshot is None:  # deleted
            changes.publish_message(OrderRemoved(changes.id))
        elif changes.snapshot.total > 1000 and not changes.snapshot.flagged:
            changes.append_event(OrderFlagged())  # not for inline projections
```

Messages go to `StoreOptions(message_outbox=...)`, a `MessageOutbox` that you write; without one, they are discarded.
Sessions have `publish_message` too.

For reports in SQL, a projection can keep rows of an ordinary table, which is described with SQLAlchemy:

```python
class OrderReport(FlatTableProjection):
    table = Table(
        "order_report",
        MetaData(),
        Column("id", Uuid, primary_key=True),
        Column("total", Numeric),
        Column("carrier", String),
        Column("changes", Integer),
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(OrderPlaced).map("total").set("carrier", None).increment("changes")
        self.project(OrderShipped).map("carrier").increment("changes")


store.projections.add(OrderReport(), ProjectionLifecycle.ASYNC)
```

An event adds the row if it changes all columns. Otherwise it only updates one that exists.

If one projection needs what another has built, put them in a composite projection. It runs in the daemon, stage by
stage, and saves everything together:

```python
composite = store.projections.composite("Fulfilment")
composite.snapshot(Order)
composite.add(CustomerOverviewProjection(), stage=2)  # can handle Updated[Order] and ProjectionDeleted[Order]
```

To do something else with events, such as sending them elsewhere, write a subscription. The daemon hands it all events in
order:

```python
class Shipping(Subscription):
    event_types = (OrderPlaced,)
    start_from = StartFrom.first_run()

    async def process_events(self, page, controller, session):
        for event in page.events:
            await carrier.book(event.id, event.data)


store.projections.subscribe(Shipping())
```

What it stores in the session is saved together with its progress. If that fails, the same events come again, so work done
elsewhere must bear repetition. `controller.record_dead_letter_event` skips an event, and `daemon.rewind_subscription`
repeats them.

`DaemonOptions(side_effects=False)` lets a new version catch up quietly before it takes over. `rebuild_all()` rebuilds
every projection, several at a time.

A projection that builds documents from many streams can park them too, if it can find the events of one again. That is
so if its only rules are `identity_from_stream` and `identity_from_tag`, and for all others once it calls
`self.use_slice_index()`: then the daemon notes which documents each event went to. Otherwise the whole projection waits
and is tried again, and only `daemon.rebuild_identity_by_scan` can repair a single document, by reading all events.
`session.events.fetch_document_events(Department, "engineering")` finds the events of one document.

PyMarten reports to [OpenTelemetry](https://opentelemetry.io) under the name `Marten`, with the metrics and spans of .NET:
how many events are appended and applied, how far projections are behind, and what is parked. It only depends on the API,
so nothing happens until your application sets up the SDK. `StoreOptions(telemetry=TelemetryOptions(...))` adds spans for
sessions, or turns metrics off. What a session saves within a trace gets the id of the trace as its correlation id.

`pymarten.health` has checks for the health endpoint of an application: whether projections keep up, whether a daemon
still looks for events, and whether documents are parked.

Projections that the daemon runs have a `start_from` as well, such as `StartFrom.after_inline()` for one that was inline
until now, and need not be rebuilt.

An application that only reads must name its event types first: `store.events.register(OrderPlaced, OrderShipped)`.
When an event type has changed, `store.events.upcast(OldOrderPlaced, OrderPlaced, convert)` reads the old events as new ones.

Events are stored as JSON. `store.events.use_binary_serializer(OrderPlaced, serializer)` stores those of one type in a
binary format of your choice, such as MessagePack. .NET can read them if it uses the same format.

Stored events can be changed when they must be: `store.apply_event_data_masking` removes personal data,
`store.rewrite_stored_events` stores old events as they would be stored today, and `session.events.overwrite_event`
corrects a single one.

A daemon does not go past an event that is still being saved. If you let it, with `DaemonOptions(skip_live_gap_after=...)`
or `store.advance_high_water_mark_to_latest()`, then also set `StoreOptions(late_events=LateEventDetection())`. The daemon
then looks for such events, logs them, and builds the documents of their streams again.
If something else keeps transactions open just to hold an advisory lock, such as an outbox, name the lock in
`DaemonOptions(unrelated_locks=frozenset({key}))`, so that the daemon does not wait for it.

In a large store that archives most of its streams, `StoreOptions(partition_archived_streams=True)` keeps archived
streams and their events in partitions of their own. The first store with this setting copies the existing ones, so do
that while nothing else runs. Ids of archived streams stay taken, unless you set `strict_stream_ids=False`.

Projections that the daemon runs do not see events of streams that were archived before it got to them. Set
`include_archived_events = True` on those that should.

## Listening to changes

A `SessionListener` learns what sessions save, and can add to it first. A `ChangeListener` does the same for the daemon:

```python
class Audit(SessionListener):
    async def before_save_changes(self, session):
        session.store(AuditRecord(user=session.metadata.last_modified_by))

    async def after_commit(self, session, changes):
        for document in (*changes.inserted, *changes.updated):
            await cache.put(document)


store = DocumentStore(dsn, StoreOptions(listeners=(Audit(),), async_listeners=(...,)))
```

`changes` also has the deleted documents, the events, and the documents that inline projections wrote. Use
`lightweight_session(listeners=[...])` to listen to one session.

## Changing the schema

`auto_create` decides what happens when the database lacks something the store needs. Without .NET, choose one of:

| `AutoCreate` | Missing tables | Existing tables |
|---|---|---|
| `NONE` (default) | An error | Checked, never changed |
| `CREATE_ONLY` | Created | Checked, never changed |
| `CREATE_OR_UPDATE` | Created | Updated, including new copies of `duplicated` fields |
| `ALL` | Created | Also dropped and made again if they cannot be updated, **without their documents** |

**`CREATE_OR_UPDATE` drops columns and indexes that the configuration no longer has,** as in .NET. If you remove
`soft_deleted`, deleted documents come back. If you change `tenancy` back to `SINGLE`, the documents of all tenants are
mixed for good. Indexes that you made yourself need `ignored_indexes`, or for the events, `ignored_event_indexes`.

In production, leave `auto_create` at `NONE` and update the database when you deploy. Register everything first:

```python
await store.storage.apply_all_configured_changes_to_database()  # all or nothing
await store.storage.write_migration_file("2.orders.sql")  # or for review, with 2.orders.drop.sql to undo it
await store.storage.assert_database_matches_configuration()  # fails and lists the differences
```

None of these need the store to be open. They do need the right to create temporary tables, which users have by default.

## Command line

The `pymarten` command does the same from a deployment script or a terminal, with the commands of .NET Marten:

```sh
export PYMARTEN_STORE=shop.database:store     # a store in a module, or a function that returns one
pymarten db-apply                             # also db-assert, db-patch, db-dump and db-list
pymarten projections run                      # the async daemon, in a process of its own
pymarten projections rebuild -p Order         # also list, floor and parked
pymarten event-query --stream 0b5a... --format Text
pymarten projection-run Order --stream 0b5a...  # its state after each event
pymarten --help
```

`pymarten.cli.run(store)` does this in a script of your own.

## Deciding on events of several streams

A rule such as "a course has at most 30 students, and a student at most 5 courses" concerns events of many streams. Give
these events tags, and let the save fail if anything has changed that the decision was based on. This is known as a
Dynamic Consistency Boundary:

```python
class StudentId(RootModel[UUID]): ...


class CourseId(RootModel[UUID]): ...


store.events.register_tag(StudentId, "student")
store.events.register_tag(CourseId, "course")


def enroll(command: Enroll, state: Enrollments | None) -> NewEvent[StudentEnrolled]:
    if state is not None and not state.has_room:
        raise CourseIsFull(command.course_id)
    return NewEvent(StudentEnrolled(name=command.name), tags=[command.student_id, command.course_id])


query = TagQuery(student_id) | TagQuery(course_id, types=[StudentEnrolled, CourseClosed])
await store.decide_by_tags(Enrollments, query, enroll, command)
```

If others have saved events in the meantime that the query finds, it decides again. In a session of your own, use
`session.events.decide_by_tags`, or `fetch_for_writing_by_tags` to append the events yourself. Saving then fails with
`TagConcurrencyError`.

`Enrollments` has an `evolve` method like any other state, but needs no id. .NET applications that use the
same event store must register the same tag types with the same names.

| To | Use |
| --- | --- |
| Tag events by a field | `student: Annotated[StudentId, EventTag()]` in the class of the event |
| Tag events by a rule | `store.events.tag_with(StudentEnrolled, lambda event: CourseId(event.course))` |
| Tag stored events | `session.events.assign_tag_where(CourseId(id), e.stream_id == id)` |
| Find events | `await session.events.query_by_tags(TagQuery(student_id))`, or `has_tag(student_id)` as a condition of `query_all_raw_events()` |
| Build an aggregate, or see if there are events | `await session.events.aggregate_by_tags(Enrollments, query)`, `await session.events.events_exist(query)` |
| Read the tags too | `query_by_tags(query, include_tags=True)`, or `include_tags()` on a query for events. They are in `event.tags` |
| Keep a document for each tag | `store.projections.snapshot(Course, SnapshotLifecycle.INLINE, by_tag=CourseId)`. A `MultiStreamProjection` can call `self.identity_from_tag(CourseId)` |
| Build the document of one tag again | `await store.projection_daemon().rebuild_identity(Course, course_id)` |
| Save something together with a rebuilt document | `rebuild_identity(Order, order_id, in_same_transaction=note_repair)`, a function that is given a session |
| List the tags that events have | `await store.fetch_tag_values(CourseId, prefix="ma", limit=100)` |
| Say which stream gets the events of a boundary | `register_tag(StudentId, "student", stream_identity=True)`, or `aggregate=Student` to start streams of that type |

## Importing events

`store.bulk_insert_streams` starts many streams much faster than a session, and `store.import_events` copies streams and
events from another store, with their ids, versions, times, metadata and tags:

```python
async with old_store.query_session() as session:
    states = await session.events.query_stream_states().to_list()
    events = await session.events.query_all_raw_events().include_archived().include_tags().to_list()
await store.import_events(states, events, keep_sequences=True)
```

Both also take generators, and store everything or nothing. Inline projections do not see these events, so rebuild them
with a daemon.

## Testing projections

A `ProjectionScenario` saves events and lets inline and async projections apply them at once. It first deletes **all
events** of the store and what projections have built from them, so use a database for tests:

```python
from pymarten.testing import ProjectionScenario

async with ProjectionScenario(store) as scenario:
    order_id = await scenario.start_stream(None, OrderPlaced(item="book"))
    await scenario.append(order_id, OrderShipped(carrier="DHL"))
    order = await scenario.load(Order, order_id)
    assert order.carrier == "DHL"
```

## Emptying the database

This is for tests and development. It deletes data for good, of all tenants. Stop the daemon first.

```python
await store.clean.delete_all_documents()
await store.clean.delete_documents(Customer)  # or delete_documents_except(Customer)
await store.clean.delete_all_event_data()
await store.clean.delete_single_event_stream(order_id, tenant="acme")  # without a tenant, that of each
await store.clean.completely_remove_all()  # drops the tables and functions, too
```

`await store.reset_all_data()` deletes all documents and events, and then calls the functions in
`StoreOptions(initial_data=(add_customers,))`, each with the store. `await store.populate_initial_data()` only does the
latter, for when an application starts.

## Sharing a database with .NET Marten

- Leave `auto_create` at its default, so that .NET alone manages the schema.
- `StoreOptions` must match the .NET store: `schema`, `stream_identity`, `tenancy`, and `json` for casing and enums.
- Register each document type with the settings it has in .NET. PyMarten refuses tables that do not fit.
- **Inline projections written in .NET do not run for events that Python appends.** Make them async in .NET first, or
  register the same projection in Python; see
  [the design](docs/design.md#inline-projections).
- Properties that your model does not have are kept when you save a document you loaded.

## Development

`uv run pytest` needs Docker, and the .NET 10 SDK for the tests against .NET Marten. The design is in
[docs/design.md](docs/design.md).
