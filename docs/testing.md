# Testing

## Rules

[Deciders](/events/deciders#testing) are pure functions. Most of what matters can be tested without a database:

snippet: sample_decider_tests

If a function appends to an `EventStream` instead, `StubEventStream` stands in for it:

snippet: sample_stub_event_stream

## Projections

A `ProjectionScenario` saves events, and lets inline and async projections apply them at once:

snippet: sample_projection_scenario

snippet: sample_projection_scenario_session

::: danger
It first deletes **all events** of the store, and what projections have built from them, unless you set `delete_existing_data=False`. Use a database for tests.
:::

## With a database

Test against a real PostgreSQL, for example in a container with [Testcontainers](https://testcontainers-python.readthedocs.io). A schema of its own keeps each test apart from the others:

```python
@pytest.fixture
async def store(postgres: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"test_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(postgres, options) as store:
        yield store
        await store.clean.completely_remove_all()
```

- `store.reset_all_data()` is an alternative between tests that share a schema.
- `await store.projection_daemon().catch_up()` brings async projections up to date without a daemon in the background.
- `StoreOptions(clock=...)` sets the time of events.
