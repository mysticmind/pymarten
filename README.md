<img src="docs/public/logo.svg" alt="Nilgiri Marten, the logo of PyMarten" width="140">

# PyMarten

[![PyPI](https://img.shields.io/pypi/v/pymarten?color=3776ab)](https://pypi.org/project/pymarten/)
[![Tests](https://github.com/mysticmind/pymarten/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/mysticmind/pymarten/actions/workflows/tests.yml)

[Marten](https://martendb.io) for Python: a document database and event store, built on PostgreSQL's `jsonb`. It uses the
same tables and JSON as .NET Marten 10.8 (tested with its preview `10.8.0-alpha.3`), so both can work on one database.

**Documentation:** [mysticmind.github.io/pymarten](https://mysticmind.github.io/pymarten/)

**Status:** in development, and ready to try out. Do not use it on production data yet. See
[what can change](https://mysticmind.github.io/pymarten/versions) between versions, and
[what has changed](https://github.com/mysticmind/pymarten/blob/main/CHANGELOG.md).

Needs Python 3.14 and PostgreSQL. The [quick start](#quick-start) goes from an empty folder to a program that runs.

## Built on JSONB

Documents and events are stored as `jsonb`, the binary JSON of PostgreSQL. The database can look inside and index what it
finds, so you get the freedom of documents with the transactions, joins and backups of PostgreSQL:

| You write | PostgreSQL runs |
|---|---|
| `session.store(customer)` | One row, with the whole model as `jsonb` |
| `c.city == "Berlin"` | `data ->> 'City' = 'Berlin'` |
| `col(c.tags).contains("vip")` | `data @> '{"Tags": ["vip"]}'` |
| `Index("city")`, `GinIndex("tags")` | Indexes on the values inside the JSON |

There is no mapping to write, and a new field with a default needs no migration.
[More about JSONB](https://mysticmind.github.io/pymarten/documents/jsonb)

## Quick start

**1. Create a project**, with [uv](https://docs.astral.sh/uv/):

```sh
uv init --python 3.14 my-app
cd my-app
uv add pymarten "psycopg[binary]"
```

In a project that you already have, only `uv add` is needed. If uv finds no solution, the project also allows older
versions of Python: set `requires-python = ">=3.14"` in its `pyproject.toml`.

**2. Start a database** in another terminal, and leave it running. You can also use a PostgreSQL server that you have:

```sh
docker run --rm --name pymarten-db -e POSTGRES_PASSWORD=secret -p 5432:5432 postgres:18
```

**3. Save this as `shop.py`** in the folder `my-app`. It creates its own tables, and updates them when you change the
configuration:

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
        customer = Customer(name="Alice", city="Berlin", joined=datetime.now(UTC), tags=["vip"])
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
                .where(c.city == "Berlin", col(c.tags).contains("vip"))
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

**4. Run it** in the first terminal:

```sh
export DATABASE_URL=postgresql://postgres:secret@localhost:5432/postgres
uv run shop.py
```

It prints the customer, the customers in Berlin, and the order after its two events:

```text
id=UUID('...') name='Alice' city='Berlin' joined=datetime.datetime(...) tags=['vip']
[Customer(id=UUID('...'), name='Alice', city='Berlin', joined=datetime.datetime(...), tags=['vip'])]
id=UUID('...') total=Decimal('99.50') carrier='DHL'
```

**5. Look into the database:**

```sh
docker exec pymarten-db psql -U postgres -c "select id, data from shop.mt_doc_customer"
docker exec pymarten-db psql -U postgres -c "select version, type, data from shop.mt_events order by seq_id"
```

Next, in the [documentation](https://mysticmind.github.io/pymarten/):
[Getting started](https://mysticmind.github.io/pymarten/getting-started) takes documents and events one at a time. Then
read about [documents](https://mysticmind.github.io/pymarten/documents/) and
[queries](https://mysticmind.github.io/pymarten/documents/querying/), the
[event store](https://mysticmind.github.io/pymarten/events/), and
[a web service with FastAPI](https://mysticmind.github.io/pymarten/tutorials/fastapi).

## Performance

How many operations one process does in a second, with events that are found by tag. *ES* is the
Python library [eventsourcing](https://github.com/pyeventsourcing/eventsourcing), on PostgreSQL (*PG*) and on
[UmaDB](https://github.com/umadb-io/umadb). The best of each row is bold:

| In a second | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | 557 | **572** | 497 | 410 |
| Append 1 event, 10 at once | **3,330** | 2,110 | 530 | 2,090 |
| Find 20 events by tag | 2,070 | **2,140** | 1,830 | 2,010 |
| Load, decide, append | 352 | 384 | **461** | 316 |
| Load, decide, append, 10 at once | **1,760** | 910 | 777 | 1,750 |

With one task at a time, PyMarten is about as fast as .NET Marten here. With many at once, .NET Marten is ahead, because
one Python process uses one core. For decisions that depend on many events, PyMarten can remember the state: with 2,000
events, that made 355 decisions a second instead of 49. `eventsourcing` is measured in a beta version, and UmaDB stores
events only. The page [Performance](https://mysticmind.github.io/pymarten/performance) has the other tables, the
processor time, and how it was measured.

## Documentation

Read it at [mysticmind.github.io/pymarten](https://mysticmind.github.io/pymarten/), with a search and the API reference.
The samples are tests in [tests/samples](tests/samples), so they work.

| Part | What it is about |
|---|---|
| [Getting started](https://mysticmind.github.io/pymarten/getting-started) | The first steps |
| [A web service with FastAPI](https://mysticmind.github.io/pymarten/tutorials/fastapi) | A complete [sample](examples/orders), with documents, events and tests |
| [Document database](https://mysticmind.github.io/pymarten/documents/) | [JSONB](https://mysticmind.github.io/pymarten/documents/jsonb), storing, [querying](https://mysticmind.github.io/pymarten/documents/querying/) and indexing Pydantic models |
| [Event store](https://mysticmind.github.io/pymarten/events/) | [Deciders](https://mysticmind.github.io/pymarten/events/deciders), streams, [several streams at once](https://mysticmind.github.io/pymarten/events/dcb) |
| [Projections](https://mysticmind.github.io/pymarten/events/projections/) | Documents and tables from events, and the [daemon](https://mysticmind.github.io/pymarten/events/projections/async-daemon) |
| [Multi-tenancy](https://mysticmind.github.io/pymarten/configuration/multitenancy) | Shared tables, partitions or databases |
| [Schema](https://mysticmind.github.io/pymarten/schema/) and [command line](https://mysticmind.github.io/pymarten/configuration/cli) | Deploying changes |
| [Sharing a database with .NET](https://mysticmind.github.io/pymarten/sharing-with-dotnet) | What to look out for |

To run the website yourself:

```sh
cd docs
npm ci
npm run dev
```

## Development

[CONTRIBUTING.md](CONTRIBUTING.md) explains how to report a bug, set up the project and send a change.

`uv run pytest` needs Docker, and the .NET 10 SDK for the tests against .NET Marten. The design is in
[docs/design.md](docs/design.md), and what is done in [docs/progress.md](docs/progress.md).

`npm run build` in `docs` fails if a sample is missing. A test fails if anything public is not explained in the guide.

## Logo

The logo is a Nilgiri Marten, the only marten that is native to southern India. It is rare, and known for its golden
throat.

## License

PyMarten has the [MIT license](LICENSE), as has .NET Marten, of which it is a port.
