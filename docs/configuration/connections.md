# Connections and Resiliency

A store takes a connection string of PostgreSQL, as a URL or as `host=... dbname=...`. It opens a pool of connections when it is entered, and closes it at the end. A session only uses a connection while it reads or saves, unless it keeps [one transaction](/documents/sessions#options).

snippet: sample_connection_options

- `command_timeout` ends statements that take too long. A session can have a [limit of its own](/documents/sessions#options).
- `pool_size` is the most connections for each database. The daemon has a few of its own.
- `check_connections_after` finds connections that were lost without notice, for example by a firewall.
- `translate_error` turns errors of the database into yours.

## Read replicas

`read_from=TargetServer.PREFER_STANDBY` sends sessions that only read to a standby server. Name all servers in the connection string: `host=one,two dbname=shop`. Standby servers are a moment behind.

## What is tried again

Saves are repeated by themselves after errors that go away, such as a deadlock. The daemon tries again after any error, with a delay. After a `ConcurrencyError`, somebody has to decide anew: [`store.decide`](/events/deciders) does that for you, and elsewhere it is up to your code.
