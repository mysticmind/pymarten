// How projections were defined, as the database remembers it.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx.Core;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Aggregation;
using Marten.Events.Projections;

public class Haul
{
    public Guid Id { get; set; }
    public List<string> Carriers { get; set; } = [];
}

public partial class HaulProjection : SingleStreamProjection<Haul, Guid>
{
    public HaulProjection() => Name = "Haul";

    public void Apply(OrderShipped e, Haul haul) => haul.Carriers.Add(e.Carrier);
}

public static class Definitions
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.Projections.Add(new HaulProjection(), ProjectionLifecycle.Async);
        opts.Projections.TrackDefinitions(ProjectionDefinitionTracking.Warn);
    }

    public static async Task<JsonNode> HandleAsync(DocumentStore store, Request request)
    {
        await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
        if (request.Start == "run")
        {
            using var daemon = await store.BuildProjectionDaemonAsync();
            await daemon.StartAllAsync();
            await daemon.WaitForNonStaleData(20.Seconds());
            await daemon.StopAllAsync();
        }

        if (request.Start == "accept") await store.Advanced.AcceptProjectionDefinitionAsync("Haul", default);
        var states = await store.Advanced.FetchProjectionDefinitionsAsync(default);
        return new JsonObject { ["states"] = JsonSerializer.SerializeToNode(states.Select(x => new object[]
        {
            x.Name, x.Version, x.IsMixed, x.Stored.Current.Components, x.Stored.History.Count
        })) };
    }
}
