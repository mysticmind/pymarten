# Building a Freight & Delivery System

This tutorial builds a small part of a freight company: shipments are scheduled, picked up and delivered by drivers. It begins
with documents, sees where they fall short, and goes on with events.

1. [Modeling documents](./modeling-documents)
2. [Evolving to events](./evolve-to-event-sourcing)
3. [Deciding](./deciding)
4. [Read models](./read-model-projections)
5. [Going to production](./production)

You need what [Getting Started](/getting-started) needs. The whole code is in
[`tests/samples/test_tutorial.py`](https://github.com/mysticmind/pymarten/blob/main/tests/samples/test_tutorial.py), where it is
tested against PostgreSQL.

For a complete service that you can run and try in the browser, see [A Web Service with FastAPI](./fastapi).
