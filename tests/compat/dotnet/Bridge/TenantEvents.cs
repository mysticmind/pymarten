// Events in a partition for each tenant.

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using JasperFx;
using JasperFx.Core;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Events;
using Marten.Events.Aggregation;

public record Heaped(int By, string Sort);
[JsonConverter(typeof(SortJson))]
public record Sort(string Value);
public class SortJson() : ValueJson<Sort, string>(x => new(x), x => x.Value);

public class Heap
{
    public Guid Id { get; set; }
    public int Total { get; set; }
}

public class KeyedHeap
{
    public string Id { get; set; } = "";
    public int Total { get; set; }
}

public partial class HeapProjection : SingleStreamProjection<Heap, Guid>
{
    public HeapProjection() => Name = "Heap";
    public void Apply(Heaped e, Heap heap) => heap.Total += e.By;
}

public partial class KeyedHeapProjection : SingleStreamProjection<KeyedHeap, string>
{
    public KeyedHeapProjection() => Name = "KeyedHeap";
    public void Apply(Heaped e, KeyedHeap heap) => heap.Total += e.By;
}

public class SortedHeap
{
    public Guid Id { get; set; }

    [NaturalKey]
    public Sort? Sort { get; set; }
}

public partial class SortedHeapProjection : SingleStreamProjection<SortedHeap, Guid>
{
    [NaturalKeySource]
    public static Sort KeyOf(Heaped e) => new(e.Sort);

    public void Apply(Heaped e, SortedHeap heap) => heap.Sort = new Sort(e.Sort);
}

public static class TenantEvents
{
    public static void Configure(StoreOptions opts, Request request)
    {
        bool Has(string name) => request.Setup?.Contains(name) == true;
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Events.TenancyStyle = TenancyStyle.Conjoined;
        opts.Events.UseTenantPartitionedEvents = !Has("together");
        opts.Events.StreamIdentity = Has("strings") ? StreamIdentity.AsString : StreamIdentity.AsGuid;
        opts.Events.AddEventType<Heaped>();
        opts.Policies.AllDocumentsAreMultiTenanted();
        if (Has("documents")) opts.Policies.PartitionMultiTenantedDocumentsUsingMartenManagement(request.Schema!);
        if (Has("metadata")) opts.Events.MetadataConfig.EnableAll();
        if (Has("strict")) opts.Events.EnableStrictStreamIdentityEnforcement = true;
        if (Has("tags") || Has("hstore")) opts.Events.RegisterTagType<Sort>("sort");
        if (Has("hstore")) opts.Events.DcbStorageMode = DcbStorageMode.HStore;
        if (Has("keys")) opts.Projections.Add<SortedHeapProjection>(ProjectionLifecycle.Inline);
        if (Has("global") && Has("strings")) opts.Projections.AddGlobalProjection(new KeyedHeapProjection(), ProjectionLifecycle.Async);
        else if (Has("global")) opts.Projections.AddGlobalProjection(new HeapProjection(), ProjectionLifecycle.Async);
        else if (Has("strings")) opts.Projections.Add<KeyedHeapProjection>(ProjectionLifecycle.Async);
        else opts.Projections.Add<HeapProjection>(ProjectionLifecycle.Async);
    }

    public static async Task<JsonNode> HandleAsync(DocumentStore store, IDocumentSession session, Request request)
    {
        switch (request.Start)
        {
            case "create":
                await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
                break;
            case "assert":
                await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
                break;
            case "add":
                await store.Advanced.AddMartenManagedTenantsAsync(CancellationToken.None,
                    request.Taken!.Split(',').ToDictionary(x => x.Split('=')[0], x => x.Split('=')[1]));
                break;
            case "remove":
                await store.Advanced.RemoveMartenManagedTenantsAsync(request.Taken!.Split(','), CancellationToken.None);
                break;
            case "erase":
                await store.Advanced.DeleteAllTenantDataAsync(request.Taken!, CancellationToken.None);
                break;
            case "append":
                object data = request.Number == 0 ? new Archived("done") : new Heaped(request.Number, "fine");
                if (request.Setup!.Contains("strings")) session.Events.Append(request.Stream!, data);
                else session.Events.Append(Guid.Parse(request.Stream!), data);
                await session.SaveChangesAsync();
                break;
            case "daemon":
                using (var daemon = await store.BuildProjectionDaemonAsync())
                {
                    await daemon.StartAllAsync();
                    await daemon.WaitForNonStaleData(20.Seconds());
                    await daemon.StopAllAsync();
                }

                break;
            case "load":
                return JsonSerializer.SerializeToNode(new
                {
                    total = request.Setup!.Contains("strings")
                        ? (await session.LoadAsync<KeyedHeap>(request.Stream!))?.Total
                        : (await session.LoadAsync<Heap>(Guid.Parse(request.Stream!)))?.Total,
                    versions = (request.Setup!.Contains("strings")
                        ? await session.Events.FetchStreamAsync(request.Stream!)
                        : await session.Events.FetchStreamAsync(Guid.Parse(request.Stream!))).Select(x => new[] { x.Version, x.Sequence })
                })!;
        }

        return new JsonObject();
    }
}
