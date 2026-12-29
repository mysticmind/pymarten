# Going to Production

What to look at before you go live:

- **Schema.** Leave `auto_create` at `NONE`, and update the database when you [deploy](/schema/migrations).
- **Daemon.** Run it in every process with `DaemonMode.HOT_COLD`, or in one of its own with
  [`pymarten projections run`](/configuration/cli).
- **Failures.** Know what happens if a [projection fails](/events/projections/failures), and add the [health checks](/health).
- **Personal data.** Have a [rule to remove it](/events/protection) before somebody asks.
- **Change.** Events live long. Read how to [change their types](/events/versioning) and to
  [deploy new versions of projections](/events/projections/versioning).
- **Growth.** [Archive](/events/archiving) streams that are done, and see [Optimizing performance](/events/optimizing).
- **Monitoring.** Connect [OpenTelemetry](/otel).
