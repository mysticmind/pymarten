using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Projections;

public class TenantLoad
{
    public string Id { get; set; } = "";
    public List<string> Carriers { get; set; } = [];
}

public partial class TenantLoadProjection: MultiStreamProjection<TenantLoad, string>
{
    public TenantLoadProjection() => RollUpByTenant();

    public void Apply(OrderShipped e, TenantLoad load) => load.Carriers.Add(e.Carrier);
}

public class CarrierLoad
{
    public string Id { get; set; } = "";
    public List<string> Shipments { get; set; } = [];
}

public partial class CarrierLoadProjection: MultiStreamProjection<CarrierLoad, string>
{
    public CarrierLoadProjection()
    {
        TenancyGrouping = JasperFx.Events.Grouping.TenancyGrouping.AcrossTenants;
        Identity<OrderShipped>(e => e.Carrier);
    }

    public void Apply(IEvent<OrderShipped> e, CarrierLoad load) => load.Shipments.Add($"{e.TenantId} {e.Sequence}");
}

// Projections whose documents belong to no tenant, although the events do.
public static class AcrossTenants
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        var lifecycle = request.Number == 0 ? ProjectionLifecycle.Async : ProjectionLifecycle.Inline;
        opts.Projections.Add(new TenantLoadProjection(), lifecycle);
        opts.Projections.Add(new CarrierLoadProjection(), lifecycle);
    }

    public static async Task<JsonNode> HandleAsync(DocumentStore store, IDocumentSession session, Request request)
    {
        await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
        Bridge.Append(session, request);
        await session.SaveChangesAsync();
        if (request.Number != 0) return new JsonObject();
        using var daemon = await store.BuildProjectionDaemonAsync();
        await daemon.StartAllAsync();
        await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(20));
        await daemon.StopAllAsync();
        return new JsonObject();
    }
}
