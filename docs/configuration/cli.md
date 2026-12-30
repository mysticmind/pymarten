# Command Line

`pymarten` manages a database from a terminal or a deployment script, with the commands of .NET Marten. Tell it where the store is: a store in a module, or a function that returns one.

```sh
export PYMARTEN_STORE=shop.database:create_store
pymarten describe
```

| Command | What it does |
|---|---|
| `db-apply` | Create and update everything in the database |
| `db-assert` | Fail if the database differs from what the store needs |
| `db-patch 2.orders.sql` | Write the changes to a script, and one that undoes them |
| `db-dump all.sql` | Write the SQL for an empty database |
| `db-list` | List the databases |
| `describe` | Show what is registered |
| `projections list` | List projections and subscriptions |
| `projections run` | Run the [daemon](/events/projections/async-daemon) until stopped |
| `projections rebuild -p Order` | [Rebuild](/events/projections/rebuilding) a projection |
| `projections fingerprint --check FILE` | Fail if [projections have changed](/events/projections/definitions) since `--write FILE` |
| `projections fingerprint --accept Order` | Say that a change makes no difference to the documents |
| `projections rebuild -p Order --resume` | Do the rest of a [rebuild by identity](/events/projections/rebuilding#by-identity) that was interrupted; `--abandon` gives it up |
| `projections parked` | List, replay or discard [parked](/events/projections/failures) documents |
| `projections floor` | Show or change after which event a projection starts |
| `event-query --stream 0b5a... --format Text` | Find events |
| `stream-query` | Find streams |
| `projection-run Order --stream 0b5a...` | Show the state after each event |
| `marten --advance`, `marten --reset` | Move the high water mark, or **delete all data** |

Each has `--help`. With several databases, `--database` or `--tenant` picks one.

## In a script of your own

`run` does the same for a store that you have at hand, and returns the exit code. `main` finds it as the command does:

snippet: sample_run_cli
