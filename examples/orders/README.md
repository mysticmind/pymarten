# Orders

A small web service with [FastAPI](https://fastapi.tiangolo.com) and PyMarten: customers are documents, orders are events.

| File | What is in it |
|---|---|
| [`orders/domain.py`](orders/domain.py) | The events, the state of an order, and the deciders with all rules |
| [`orders/views.py`](orders/views.py) | What the warehouse and the list of bestsellers show |
| [`orders/database.py`](orders/database.py) | The store |
| [`orders/app.py`](orders/app.py) | The web service |
| [`tests`](tests) | The rules without a database, and the service with one |

## Running it

It needs [uv](https://docs.astral.sh/uv/) and Docker:

```sh
docker run --rm -d --name orders-db -e POSTGRES_PASSWORD=secret -p 5432:5432 postgres:18
export DATABASE_URL=postgresql://postgres:secret@localhost/postgres
uv run fastapi dev orders/app.py
```

Try it at <http://localhost:8000/docs>: add a customer, place an order for them, pay it, and look at `/warehouse`.

`docker stop orders-db` removes the database again. `uv run pytest` runs the tests, with a database of their own.

## In production

Set `PRODUCTION=1`, so that the service does not change the database by itself. Deploy changes before it starts:

```sh
PYMARTEN_STORE=orders.database:create_store uv run pymarten db-apply
```
