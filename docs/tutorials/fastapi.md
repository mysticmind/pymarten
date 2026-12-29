# A Web Service with FastAPI

This is a complete service for a small shop: customers are documents, and orders are events. The code is in
[`examples/orders`](https://github.com/mysticmind/pymarten/tree/main/examples/orders), with its tests. To run it, you need
[uv](https://docs.astral.sh/uv/) and Docker:

```sh
git clone https://github.com/mysticmind/pymarten
cd pymarten/examples/orders
docker run --rm -d --name orders-db -e POSTGRES_PASSWORD=secret -p 5432:5432 postgres:18
export DATABASE_URL=postgresql://postgres:secret@localhost/postgres
uv run fastapi dev orders/app.py
```

Then try it at `http://localhost:8000/docs`.

## The rules

All rules are [deciders](/events/deciders), which know nothing of the web or the database:

snippet: sample_orders_deciders

## The store

snippet: sample_orders_store

The order itself is a snapshot, saved together with its events, so a response always shows the latest state. The daemon builds the other views.

## Sessions

The store opens and closes with the application, and each request gets a session of its own:

snippet: sample_orders_sessions

## Commands

An endpoint only passes the command on:

snippet: sample_orders_pay

snippet: sample_orders_decide

The client can send the version that the user has seen. If the order has changed since, the command is refused. Without a version, it is
decided on the latest state.

## Errors

snippet: sample_orders_errors

## A view for the warehouse

A parcel exists until the order is shipped or cancelled:

snippet: sample_orders_parcel

snippet: sample_orders_warehouse

This is an [async projection](/events/projections/#when-it-runs), so it can be a moment behind.
