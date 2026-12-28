// Several databases: "red" has the first one, and "blue" and "green" share the second. With number 1, they are listed
// in a table of the main database.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Events.Daemon.Coordination;
using Marten.Events.Projections;
using Marten.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

public class Berth
{
    public string Id { get; set; } = "";
}

public static class Databases
{

    public static void Configure(StoreOptions opts, Request request)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Events.TenancyStyle = request.Inline ? TenancyStyle.Conjoined : TenancyStyle.Single;
        opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
        opts.Projections.Add(new FleetProjection(), ProjectionLifecycle.Async);
        if (request.Start == "elect")
        {
            opts.Projections.AsyncMode = DaemonMode.HotCold;
            opts.Projections.LeadershipPollingTime = 100;
            opts.Projections.Snapshot<InvoiceTotal>(SnapshotLifecycle.Async);
        }

        if (request.Number == 1)
        {
            opts.MultiTenantedDatabasesWithMasterDatabaseTable(x => x.ConnectionString = request.Connection);
        }
        else
        {
            opts.MultiTenantedDatabases(x =>
            {
                x.AddMultipleTenantDatabase(request.Setup![0], "first").ForTenants("red");
                x.AddMultipleTenantDatabase(request.Setup![1], "second").ForTenants("blue", "green");
            });
        }
    }

    public static async Task<JsonNode> HandleAsync(DocumentStore store, Request request)
    {
        FleetProjection.Broken = request.Broken;
        // Without conjoined tenancy, tenants of one database cannot have a stream with the same id. In the table, one
        // is disabled.
        string[] tenants = request.Inline && request.Number != 1 ? ["red", "blue", "green"] : ["red", "blue"];
        switch (request.Start)
        {
            case "register":
                var tenancy = (MasterTableTenancy)store.Options.Tenancy;
                await tenancy.AddDatabaseRecordAsync("red", request.Setup![0]);
                await tenancy.AddDatabaseRecordAsync("blue", request.Setup![1]);
                await tenancy.AddDatabaseRecordAsync("green", request.Setup![1]);
                await tenancy.DisableTenantAsync("green");
                return new JsonObject();

            case "append":
                var positions = new JsonArray();
                foreach (var tenant in tenants)
                {
                    await using var session = await store.LightweightSerializableSessionAsync(tenant);
                    session.Events.Append(Guid.Parse(request.Stream!), new OrderShipped("1" + tenant), new OrderShipped("2" + tenant));
                    session.Store(new Berth { Id = tenant });
                    await session.SaveChangesAsync();
                    positions.Add(session.LastAppendedPosition?.ToString());
                }

                return new JsonObject { ["positions"] = positions };

            case "read":
                var found = new JsonObject();
                foreach (var tenant in tenants)
                {
                    await using var session = await store.LightweightSerializableSessionAsync(tenant);
                    found[tenant] = new JsonObject
                    {
                        ["events"] = (await session.Events.FetchStreamAsync(Guid.Parse(request.Stream!))).Count,
                        ["fleet"] = JsonSerializer.SerializeToNode(await session.LoadAsync<Fleet>(1)),
                        ["berth"] = (await session.LoadAsync<Berth>(tenant))?.Id
                    };
                }

                return found;

            case "wait":
                var result = await ((IEventStore)store).WaitForProjectionsAsync(
                    JasperFx.Events.EventStorePosition.Parse(request.Taken!), [typeof(Fleet)], TimeSpan.FromSeconds(request.TimeoutSeconds), default);
                return new JsonObject { ["reached"] = result.Reached };

            // Wants to run everything for a while. Returns what it ran in each database, and all locks there.
            case "elect":
                var elected = new JsonObject();
                await using (var coordinator = new ProjectionCoordinator(store, NullLogger<ProjectionCoordinator>.Instance))
                {
                    await coordinator.StartAsync(default);
                    await Task.Delay(TimeSpan.FromSeconds(request.RunSeconds));
                    foreach (var database in await store.Storage.AllDatabases())
                    {
                        var daemon = await coordinator.DaemonForDatabase(database.Identifier);
                        await using var connection = database.CreateConnection();
                        await connection.OpenAsync();
                        await using var command = new NpgsqlCommand(
                            "select objid::bigint from pg_locks join pg_database d on d.oid = database"
                            + " where locktype = 'advisory' and datname = current_database() and classid = 0", connection);
                        var locks = new JsonArray();
                        await using var reader = await command.ExecuteReaderAsync();
                        while (await reader.ReadAsync()) locks.Add(reader.GetInt64(0));
                        elected[database.Identifier] = new JsonObject
                        {
                            ["running"] = new JsonArray(daemon.CurrentAgents()
                                .Where(x => x.Status == AgentStatus.Running)
                                .Select(x => x.Name.Identity).Order().Select(x => (JsonNode)x).ToArray()),
                            ["locks"] = locks
                        };
                    }

                    await coordinator.StopAsync(default);
                }

                return elected;

            default: // "project"
                foreach (var database in await store.Storage.AllDatabases())
                {
                    using var daemon = await store.BuildProjectionDaemonAsync(database.Identifier);
                    await daemon.StartAllAsync();
                    await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
                    await daemon.StopAllAsync();
                }

                return new JsonObject
                {
                    ["databases"] = new JsonArray((await store.Storage.AllDatabases()).Select(x => (JsonNode)x.Identifier!).ToArray())
                };
        }
    }
}
