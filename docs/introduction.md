# What is PyMarten?

PyMarten is a Python library that makes PostgreSQL a [document database](/documents/) and an [event store](/events/). It
stores both as [`jsonb`](/documents/jsonb), the binary JSON of PostgreSQL, which can be searched and indexed.

It is a port of [Marten](https://martendb.io) for .NET, and reads and writes the same tables, so applications in both
languages can [share a database](/sharing-with-dotnet).

Your documents and events are plain [Pydantic](https://docs.pydantic.dev) models. There is no base class to derive from, no
code to generate, and no mapping to write before you can start.

::: warning Status
PyMarten is in development, and ready to try out. Do not use it on production data yet. See
[what can change](/versions) between versions.
:::

## Main features

| Feature | What it does |
|---|---|
| [Document storage](/documents/) | Stores models as [JSONB](/documents/jsonb). The tables are created and updated for you |
| [Queries](/documents/querying/) | Conditions on the fields of your models, joins, grouping, paging, or your own SQL |
| [Searching](/documents/full-text) | Full text, [vectors](/documents/pgvector) and [places](/documents/postgis) |
| [Event store](/events/) | Appends events to streams, and checks that nobody else has changed them |
| [Deciders](/events/deciders) | Business rules as pure functions |
| [Dynamic consistency boundary](/events/dcb) | Decisions that depend on events of several streams |
| [Projections](/events/projections/) | Documents and tables that are built from events, inline or [in the background](/events/projections/async-daemon) |
| [Subscriptions](/events/subscriptions) | Hand events to anything else, in order |
| [Multi-tenancy](/configuration/multitenancy) | In shared tables, in partitions, or with databases of their own |
| [Schema management](/schema/migrations) | Migrations are worked out from your configuration |
| [Operations](/configuration/cli) | A command line, [health checks](/health) and [OpenTelemetry](/otel) |

## The main objects

| Object | What you do with it |
|---|---|
| `DocumentStore` | Make one for the application. It opens sessions, [decides](/events/deciders), and has methods for what concerns the whole store |
| `store.documents` | Register document types. This is a `DocumentRegistry` |
| `store.events` | Register event types, tags and rules for them. This is an `EventRegistry` |
| `store.projections` | Register projections and subscriptions. This is a `ProjectionRegistry` |
| `store.storage` | Create and update the [schema](/schema/). This is a `MartenStorage` |
| `store.clean` | [Delete](/schema/cleaning) what tests have stored. This is a `DatabaseCleaner` |
| `store.projection_daemon()` | Run projections in the background. This is a `ProjectionDaemon` |
| `QuerySession`, `DocumentSession` | Read, or read and write [documents](/documents/sessions) |
| `session.events` | Read and append events. This is a `QueryEventStore`, or in a session that writes, an `EventStore` |
| `Query`, `EventQuery`, `StreamQuery` | Search documents, events and streams. They have the [same methods](/documents/querying/) |

You need their names only for type annotations.

## Requirements

- Python 3.14 or later. Queries in SQL use its template strings.
- PostgreSQL. PyMarten is tested with version 18.
- An application that uses `asyncio`.

## Design

PyMarten follows idioms that Python developers know already:

- Models are those of Pydantic, with its validation and its types.
- Queries read like SQLAlchemy: `where`, `order_by`, `col(...).in_(...)`, `func.count()`.
- Sessions are asynchronous context managers.
- The [decider pattern](/events/deciders) is the standard way to write rules for events.

## The logo

The animal in the logo is a [Nilgiri Marten](https://en.wikipedia.org/wiki/Nilgiri_marten), the only marten that is native to southern India. It is rare, and known for its golden throat.
