# Health Checks

`pymarten.health` has checks for the health endpoint of an application:

snippet: sample_health

| `HealthCheck` | Finds |
|---|---|
| `ProjectionLagCheck` | Projections that are too far behind |
| `HighWaterCheck` | That no daemon looks for new events any more |
| `ParkedIdentitiesCheck` | Documents that were [parked](/events/projections/failures) |

Each returns a `HealthReport` with a `HealthStatus`, a description and details, and never raises an error. `DEGRADED` means that somebody should look at it, but a restart would not help.
