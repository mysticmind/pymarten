# Contributing

Thank you for helping. Bug reports are as welcome as code.

## Report a bug

[Open an issue](https://github.com/mysticmind/pymarten/issues) with a few lines of code that show the problem, what you
expected, and the versions of PyMarten, Python and PostgreSQL. If .NET Marten does something else with the same data, say
so: that is a bug, unless it is one of the [differences on purpose](docs/progress.md).

Ask in an issue before you start on a larger change, so that no work is wasted.

## Set up

You need [uv](https://docs.astral.sh/uv/) and Docker, in which the tests start PostgreSQL.

```sh
git clone https://github.com/mysticmind/pymarten
cd pymarten
uv sync
uv run pytest tests/unit
```

## Before you send a change

```sh
uv run ruff check
uv run ruff format
uv run mypy
uv run pytest tests/integration/test_sessions.py   # The tests of what you have changed
```

`uv run pytest` runs everything. That takes a while, so you can leave it to GitHub, which does it for each pull request.
The tests in `tests/compat` run .NET Marten on the same database. They need the .NET 10 SDK, and are skipped without it.

## What a change needs

- **A test** that fails without it. If it ports a test of Marten, mark it with `@pytest.mark.baseline("...")`.
- **The same storage as .NET Marten.** If you change what is written to the database, test it in `tests/compat`.
- **Documentation,** if it is public. A test fails if the guide does not mention a public name. Samples in the guide are
  taken from `tests/samples`, so they are tested as well.
- **A line in [CHANGELOG.md](CHANGELOG.md),** if users will notice it.

## Style

- Use what Python developers know: Pydantic models, type hints, `async with`, and queries like those of SQLAlchemy.
- Decisions are pure functions. See [deciders](docs/events/deciders.md).
- Only what is recommended in the latest Marten is ported, not what is outdated there.
- Examples use neutral names, such as Alice and Berlin.

[docs/design.md](docs/design.md) explains how PyMarten is built, and why.

## The documentation

```sh
cd docs
npm ci
npm run dev
```

`npm run build` also finds missing samples and links that lead nowhere.

## Publish a version

For maintainers: set the version in `pyproject.toml`, run `uv lock` here and in `examples/orders`, and complete the
changelog. Once the tests on `main` have passed, push a tag such as `v0.1.0a4`. GitHub then publishes it to PyPI and creates
the release.
