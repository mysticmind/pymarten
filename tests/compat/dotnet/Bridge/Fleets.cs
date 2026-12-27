// Documents of many streams with a slice index, so that one of them can be parked.

using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Projections;

public class Fleet
{
    public int Id { get; set; }
    public List<string> Carriers { get; set; } = [];
}

// "12x" belongs to the fleets 1 and 2, of which only 1 cannot handle the "x" while this is broken.
public partial class FleetProjection: MultiStreamProjection<Fleet, int>
{
    public static bool Broken { get; set; }

    public FleetProjection()
    {
        Name = "My Fleets";
        Identities<OrderShipped>(e => e.Carrier.Where(char.IsDigit).Select(c => c - '0').ToList());
        Options.UseSliceIndex().KeepEverything();
    }

    public void Apply(OrderShipped e, Fleet fleet)
    {
        if (Broken && fleet.Id == 1 && e.Carrier.EndsWith('x')) throw new InvalidOperationException("no such carrier");
        fleet.Carriers.Add(e.Carrier);
    }
}

public static class Fleets
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
        opts.Projections.Add(new FleetProjection(), ProjectionLifecycle.Async);
    }

    public static async Task<JsonNode> HandleAsync(DocumentStore store, Request request)
    {
        FleetProjection.Broken = request.Broken;
        await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
        if (request.Start == "check")
        {
            await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
            return new JsonObject();
        }

        using var daemon = await store.BuildProjectionDaemonAsync();
        await daemon.StartAllAsync();
        await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
        object id = request.Number;
        string? outcome = null;
        switch (request.Start)
        {
            case "replay":
                outcome = (await daemon.ReplayParkedIdentityAsync("My Fleets", request.Tenant, id, default)).Outcome.ToString();
                break;
            case "discard":
                outcome = (await daemon.DiscardParkedIdentityAsync("My Fleets", request.Tenant, id, default)).Outcome.ToString();
                break;
            case "rebuild one":
                await daemon.RebuildIdentityAsync("My Fleets", request.Tenant, id, default);
                break;
            case "rebuild":
                await daemon.RebuildProjectionAsync("My Fleets", default);
                break;
        }

        // What went wrong is noted after the answer.
        if (outcome == "FailedAgain") await Task.Delay(500);
        await daemon.StopAllAsync();
        return new JsonObject { ["outcome"] = outcome };
    }
}
