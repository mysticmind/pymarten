# Getting Started

PyMarten needs Python 3.14 or newer. Start a project with [uv](https://docs.astral.sh/uv/), and add PyMarten:

```sh
uv init --python 3.14 my-app
cd my-app
uv add pymarten "psycopg[binary]"
```

In a project that you already have, only `uv add` is needed. If uv finds no solution, the project also allows older
versions of Python: set `requires-python = ">=3.14"` in its `pyproject.toml`.

You need a PostgreSQL database. For a try, let Docker run one:

```sh
docker run --rm -e POSTGRES_PASSWORD=secret -p 5432:5432 postgres:18
export DATABASE_URL=postgresql://postgres:secret@localhost/postgres
```

## Documents

A document is a Pydantic model with an `id`. This is a whole program:

snippet: @/tests/samples/quickstart_documents.py

Save it as `app.py`, and run it in the terminal where you have set `DATABASE_URL`:

```sh
uv run app.py
```

- A `DocumentStore` is made once, for the lifetime of the application. It holds the connections and the configuration.
- A session collects changes. `save_changes()` writes them in one transaction.
- `AutoCreate.CREATE_OR_UPDATE` creates the tables when they are first used. In production, you may prefer
  [migrations](/schema/migrations).

Go on with [storing documents](/documents/storing) and [queries](/documents/querying/).

## Events

Instead of the current state, an event store keeps what has happened. See the [quick start for events](/events/quickstart).

## In a web application

Open the store when the application starts, and a session for each request:

snippet: sample_web_application

[A Web Service with FastAPI](/tutorials/fastapi) is a complete sample to run and copy from. There is more in [Web applications](/documents/web).
