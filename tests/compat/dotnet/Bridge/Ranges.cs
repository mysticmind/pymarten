// A projection whose streams are shared among several shards. `Number` is how many.

using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Aggregation;

public class SlicedParcel
{
    public Guid Id { get; set; }
    public List<string> Carriers { get; set; } = [];
    public static bool Broken { get; set; }

    public void Apply(OrderShipped e)
    {
        if (Broken && e.Carrier == "poison") throw new InvalidOperationException("no such carrier");
        Carriers.Add(e.Carrier);
    }
}

public class KeyedSlicedParcel
{
    public string Id { get; set; } = "";
    public List<string> Carriers { get; set; } = [];
    public void Apply(OrderShipped e) => Carriers.Add(e.Carrier);
}

public static class Ranges
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
        if (request.Start is "rebuild by identity" or "resume" or "abandon")
        {
            opts.Projections.DefaultRebuildStrategy = RebuildStrategy.ByIdentity;
            opts.Projections.RebuildErrors.ApplyErrors = ProjectionErrorAction.Pause;
            opts.Projections.Errors.ApplyErrors = ProjectionErrorAction.Pause;
        }

        if (request.StringIds) opts.Projections.Snapshot<KeyedSlicedParcel>(SnapshotLifecycle.Async, o => o.ShardCount = request.Number);
        else opts.Projections.Snapshot<SlicedParcel>(SnapshotLifecycle.Async, o => o.ShardCount = request.Number);
    }

    // Does what `Start` says: "run", "rebuild", "rebuild by identity", "resume" or "abandon".
    public static async Task<JsonNode> HandleAsync(DocumentStore store, Request request)
    {
        SlicedParcel.Broken = request.Broken;
        await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
        var shards = ((IEventStore<IDocumentOperations, IQuerySession>)store).AllShards().Select(x => x.Name).ToList();
        var locks = new JsonObject();
        foreach (var shard in shards) locks[shard.Identity] = ProjectionLockIds.Compute("public", shard, 4444);

        using var daemon = await store.BuildProjectionDaemonAsync();
        var timeout = TimeSpan.FromSeconds(request.TimeoutSeconds);
        if (request.Start!.StartsWith("rebuild")) await daemon.RebuildProjectionAsync(shards[0].Name, timeout, default);
        else if (request.Start == "resume") await daemon.ResumeRebuildAsync(shards[0].Name, null, default);
        else if (request.Start == "abandon") await daemon.AbandonRebuildAsync(shards[0].Name, null, default);
        else
        {
            // Unlike StartAllAsync, this tells why a shard does not start.
            foreach (var shard in shards) await daemon.StartAgentAsync(shard, default);
            await daemon.WaitForNonStaleData(timeout);
        }

        await daemon.StopAllAsync();
        return new JsonObject { ["locks"] = locks };
    }
}
