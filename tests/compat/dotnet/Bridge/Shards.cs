// A pool of databases to which tenants are assigned. Setup has the names and connection strings of the databases.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Core;
using JasperFx.Events;
using JasperFx.Events.Projections;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Storage;

public static class Shards
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Schema.For<Berth>();
        opts.Events.AddEventType<Heaped>();
        opts.Projections.Add<HeapProjection>(ProjectionLifecycle.Async);
        opts.MultiTenantedWithShardedDatabases(x =>
        {
            x.ConnectionString = request.Connection;
            x.SchemaName = "pool";
            x.PartitionSchemaName = "parts";
            foreach (var each in request.Setup!)
            {
                var parts = each.Split('|');
                x.AddDatabase(parts[0], parts[1]);
            }

            if (request.Number == 1) x.UseSmallestDatabaseAssignment();
            if (request.Number == 2) x.UseExplicitAssignment();
        });
        opts.Events.UseTenantPartitionedEvents = request.Inline;
    }

    public static async Task<JsonNode> HandleAsync(DocumentStore store, Request request)
    {
        var tenancy = (ShardedTenancy)store.Options.Tenancy;
        var tenants = request.Taken?.Split(',') ?? [];
        var result = new JsonObject();
        foreach (var tenant in tenants)
        {
            switch (request.Start)
            {
                case "find":
                    try
                    {
                        result[tenant] = (await tenancy.GetTenantAsync(tenant)).Database.Identifier;
                    }
                    catch (Exception e)
                    {
                        result[tenant] = e.GetType().Name;
                    }

                    break;
                case "assign":
                    await tenancy.AssignTenantAsync(tenant.Split('=')[0], tenant.Split('=')[1], default);
                    break;
                case "disable":
                    await ((IDynamicTenantSource<string>)tenancy).DisableTenantAsync(tenant);
                    break;
                case "enable":
                    await ((IDynamicTenantSource<string>)tenancy).EnableTenantAsync(tenant);
                    break;
                case "remove":
                    await tenancy.RemoveTenantAsync(tenant, default);
                    break;
                case "full":
                    await tenancy.MarkDatabaseFullAsync(tenant, default);
                    break;
                case "append":
                    await using (var session = await store.LightweightSerializableSessionAsync(tenant))
                    {
                        session.Store(new Berth { Id = "one" });
                        session.Events.Append(Guid.Parse(request.Stream!), new Heaped(1, "fine"));
                        await session.SaveChangesAsync();
                    }

                    break;
                case "load":
                    await using (var session = await store.LightweightSerializableSessionAsync(tenant))
                    {
                        result[tenant] = JsonSerializer.SerializeToNode(new object?[]
                        {
                            (await session.LoadAsync<Berth>("one"))?.Id,
                            (await session.LoadAsync<Heap>(Guid.Parse(request.Stream!)))?.Total,
                            (await session.Events.FetchStreamAsync(Guid.Parse(request.Stream!))).Count
                        });
                    }

                    break;
            }
        }

        if (request.Start == "daemon")
        {
            foreach (var database in (await tenancy.BuildDatabases()).OfType<MartenDatabase>())
            {
                using var daemon = await store.BuildProjectionDaemonAsync(database.Identifier);
                await daemon.StartAllAsync();
                await daemon.WaitForNonStaleData(20.Seconds());
                await daemon.StopAllAsync();
            }
        }

        return result;
    }
}
