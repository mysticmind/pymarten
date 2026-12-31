# Getting Started

From an empty folder to a program that stores documents and events. You need [uv](https://docs.astral.sh/uv/) and
Docker, or a PostgreSQL server that you already have.

## 1. Create a project

PyMarten needs Python 3.14 or newer. uv downloads it if you do not have it:

```sh
uv init --python 3.14 my-app
cd my-app
uv add pymarten "psycopg[binary]"
```

In a project that you already have, only `uv add` is needed. If uv finds no solution, the project also allows older
versions of Python: set `requires-python = ">=3.14"` in its `pyproject.toml`.

## 2. Start a database

In another terminal, let Docker run PostgreSQL, and leave it running:

```sh
docker run --rm --name pymarten-db -e POSTGRES_PASSWORD=secret -p 5432:5432 postgres:18
```

`--rm` deletes the database when you stop it. If port 5432 is taken, use `-p 5433:5432`, and `localhost:5433` below.

Back in the first terminal, say where the database is:

```sh
export DATABASE_URL=postgresql://postgres:secret@localhost:5432/postgres
```

## 3. Store documents

A document is a Pydantic model with an `id`. This is a whole program. Save it as `docs.py` in the folder `my-app`:

snippet: @/tests/samples/quickstart_documents.py

Run it:

```sh
uv run docs.py
```

It prints Alice twice, first loaded by her id, and then found by her city:

```text
id=UUID('...') name='Alice' city='Berlin' visits=3
[Customer(id=UUID('...'), name='Alice', city='Berlin', visits=3)]
```

Each run stores another Alice and Bob, so the list gets longer.

- A `DocumentStore` is made once, for the lifetime of the application. It holds the connections and the configuration.
- A session collects changes. `save_changes()` writes them in one transaction.
- `AutoCreate.CREATE_OR_UPDATE` creates the tables when they are first used. In production, you may prefer
  [migrations](/schema/migrations).

## 4. Store events

Instead of the current state, an event store keeps what has happened. Save this as `events.py`:

snippet: @/tests/samples/quickstart_events.py

Run it:

```sh
uv run events.py
```

It prints the two events of an order, and the order that was built from them:

```text
1 order_placed item='tea' quantity=2
2 order_shipped carrier='DHL'
id=UUID('...') item='tea' quantity=2 carrier='DHL'
```

The [quick start for events](/events/quickstart) explains the program part by part.

## 5. Look into the database

```sh
docker exec pymarten-db psql -U postgres -c "select id, data from mt_doc_customer"
docker exec pymarten-db psql -U postgres -c "select version, type, data from mt_events order by seq_id"
docker exec pymarten-db psql -U postgres -c "select id, data from mt_doc_order"
```

The names in the JSON begin with a capital letter, such as `"City"`, as .NET Marten writes them.

## Where to go next

- [Storing documents](/documents/storing) and [queries](/documents/querying/)
- [Deciders](/events/deciders) and [projections](/events/projections/)
- [A Web Service with FastAPI](/tutorials/fastapi), a complete sample

## In a web application

Open the store when the application starts, and a session for each request:

snippet: sample_web_application

[A Web Service with FastAPI](/tutorials/fastapi) is a complete sample to run and copy from. There is more in [Web applications](/documents/web).
