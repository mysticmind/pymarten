# Partitions

PostgreSQL can split a large table into parts, so that a query for some values only looks at one of them:

snippet: sample_partitions

| Class | Splits by |
|---|---|
| `ListPartitions` | Certain values |
| `RangePartitions` | Ranges, each with its first value but not its last |
| `HashPartitions` | Nothing in particular. All parts get about the same number of documents |
| `RollingPartitions` | Periods of time |
| `Metadata.DELETED` | Whether a document is [soft-deleted](./deletes#soft-deletes). `DocumentDefaults(partition_by_deletion=True)` does this for all types that have soft deletes |

Without `partitions`, something other than the store manages them. The field becomes part of the primary key, so ids are only unique within a partition.

::: warning
Splitting a table that has documents copies them. Do that while nothing else runs.
:::

## By time

`RollingPartitions` has a partition for each `Period`, from `behind` periods ago to `ahead` periods from now:

snippet: sample_rolling_partitions

Dropping a partition is much faster than deleting its documents one by one. To separate the two steps:

snippet: sample_rolling_partitions_apart

## By tenant

See [Tenants in shared tables](./multi-tenancy#partitions).
