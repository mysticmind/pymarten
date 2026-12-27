// How far projections are, how they are doing, and waiting for them.

using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Projections;
using Marten.Storage;

public record WeightMeasured(bool Fails);

public class Weighing
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(WeightMeasured e)
    {
        if (e.Fails) throw new InvalidOperationException("too heavy");
        Count++;
    }
}

public static class Progress
{
    public static async Task<JsonNode> HandleAsync(Request request)
    {
        await using var store = DocumentStore.For(opts =>
        {
            opts.Connection(request.Connection);
            opts.DatabaseSchemaName = request.Schema!;
            opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
            opts.DisableNpgsqlLogging = true;
            opts.Events.AddEventType<WeightMeasured>();
            opts.Projections.Snapshot<Weighing>(SnapshotLifecycle.Async);
            if (request.Start == "look")
            {
                opts.Projections.EnableLateEventDetection = true;
                opts.Projections.LateEventProbeInterval = TimeSpan.FromMilliseconds(100);
                opts.Projections.StaleSequenceThreshold = TimeSpan.FromMilliseconds(200);
                opts.Projections.SkipStaleGapsDespiteLiveTransactionsAfter = TimeSpan.FromMilliseconds(300);
                opts.Projections.SlowPollingTime = opts.Projections.FastPollingTime = TimeSpan.FromMilliseconds(50);
            }

            opts.Projections.Errors.ApplyErrors = JasperFx.Events.Daemon.ProjectionErrorAction.Pause;
        });
        switch (request.Start)
        {
            case "append":
                await using (var session = store.LightweightSession())
                {
                    session.Events.StartStream(Guid.Parse(request.Stream!), new WeightMeasured(request.Broken));
                    await session.SaveChangesAsync();
                    return new JsonObject { ["position"] = session.LastAppendedPosition!.ToString() };
                }
            case "wait":
                var result = await store.WaitForProjectionsAsync(EventStorePosition.Parse(request.Taken!),
                    [typeof(Weighing)], TimeSpan.FromSeconds(request.TimeoutSeconds));
                return new JsonObject
                {
                    ["status"] = result.Status.ToString(), ["sequence"] = result.Shards.Single().Sequence
                };
            case "run":
                using (var daemon = await store.BuildProjectionDaemonAsync())
                {
                    await daemon.StartAllAsync();
                    await store.WaitForProjectionsAsync(EventStorePosition.Parse(request.Taken!), [typeof(Weighing)],
                        TimeSpan.FromSeconds(request.TimeoutSeconds));
                    // The reason is written shortly after the daemon knows.
                    await Task.Delay(500);
                    await daemon.StopAllAsync();
                }

                return new JsonObject();
            case "look":
                using (var daemon = await store.BuildProjectionDaemonAsync())
                {
                    await daemon.StartAllAsync();
                    await Task.Delay(TimeSpan.FromSeconds(request.RunSeconds));
                    await daemon.StopAllAsync();
                }

                return new JsonObject();
            case "progress":
                var states = await store.Storage.Database.AllProjectionProgress();
                return new JsonObject(states.Select(x => KeyValuePair.Create(x.ShardName, (JsonNode?)new JsonObject
                {
                    ["sequence"] = x.Sequence, ["status"] = x.AgentStatus, ["reason"] = x.PauseReason,
                    ["category"] = x.Failure?.Category.ToString(), ["event"] = x.Failure?.Event?.Sequence,
                    ["type"] = x.Failure?.Event?.EventTypeName, ["heartbeat"] = x.LastHeartbeat != null
                })));
            default:
                throw new InvalidOperationException($"unknown step {request.Start}");
        }
    }
}
