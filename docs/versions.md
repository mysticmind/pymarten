# Versions and Changes

PyMarten is an alpha: ready to try out, but not for production data yet. This page says what can change when you
update. What did change is in the [changelog](https://github.com/mysticmind/pymarten/blob/main/CHANGELOG.md).

## What can change

| Version | What to expect |
|---|---|
| `0.1.0a1`, `0.1.0a2` and so on | Anything in the Python API can change, though we avoid it without a good reason |
| `0.1.1` after `0.1.0` | Fixes and additions. Your code should go on working |
| `0.2.0` after `0.1.0` | Names and behavior can change. The changelog says what to do |

So until there is a `1.0`, stay within one minor version:

```toml
dependencies = ["pymarten>=0.1.0,<0.2"]
```

With an alpha, name the exact version, such as `pymarten==0.1.0a7`.

## The public API

It is what you can import from `pymarten` and its modules and what the guide or the [reference](/reference/) describes.
Names that start with an underscore can change at any time.

The text of errors and logs, and the exact SQL that PyMarten sends, can change in any version as well.

## What is stored

Tables, JSON and events follow .NET Marten 10, so that both can [share a database](/sharing-with-dotnet). We do not change
them for reasons of our own. If Marten changes them, PyMarten follows in a new minor version.

After an update, the database can need a [migration](/schema/migrations). `pymarten db-assert` tells you whether it does, and
`pymarten db-patch` writes the SQL. Try an update on a copy of your data first.

## Python, PostgreSQL and .NET Marten

PyMarten needs Python 3.14 or later. A new minor version can need a later Python.

It follows .NET Marten 10.8, which is not final yet, and is tested with `10.8.0-alpha.3`. If you share a database with
.NET Marten 10.7, stay with `pymarten==0.1.0a5`.
