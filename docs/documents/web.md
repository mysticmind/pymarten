# Web Applications

Open the store in the lifespan of the application, together with the [daemon](/events/projections/async-daemon) if you have async projections, and
give each request a session of its own:

snippet: sample_web_application

With FastAPI, `lifespan` takes the application object, and the session is a dependency: `Annotated[DocumentSession, Depends(session_of)]`.

A complete service, with tests, is in [A Web Service with FastAPI](/tutorials/fastapi).

## Passing JSON through

A document that only goes from the database to the browser need not become an object. `load_json`,
[`query.json()`](./querying/query-json) and `fetch_latest_json` return its text, and `query.json().stream()` is an asynchronous generator of
bytes that fits into a streaming response:

```python
@app.get("/orders")
async def orders(session: Annotated[QuerySession, Depends(query_session_of)]) -> StreamingResponse:
    return StreamingResponse(session.query(Order).json().stream(), media_type="application/json")
```

Set `Casing.CAMEL` in the [JSON options](/configuration/json) if clients expect `customerName`.

## Conflicts

Turn `ConcurrencyError` into status 409, `DocumentNotFoundError` into 404, and the errors of your own deciders into 422 or whatever fits.
Send the version of a document along as an `ETag`, and pass it back to
[`update_expected_version`](./concurrency#naming-the-version-yourself) or to `expected_version` of [`decide`](/events/deciders).
