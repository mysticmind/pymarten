// Settings that change the tables of events.

using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.Storage;

public static class EventOptions
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Events.EnableUniqueIndexOnEventId = true;
        opts.Events.EnableEventTypeIndex = true;
        opts.Events.UseMandatoryStreamTypeDeclaration = true;
        var setup = request.Setup ?? [];
        opts.Events.UseArchivedStreamPartitioning = setup.Contains("archived");
        opts.Events.UseTenantPartitionedEvents = setup.Contains("tenants");
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var storage = session.DocumentStore.Storage;
        if (request.Start is not null) await storage.ApplyAllConfiguredChangesToDatabaseAsync();
        var migration = await storage.Database.CreateMigrationAsync();
        var writer = new StringWriter();
        migration.WriteAllUpdates(writer, new Weasel.Postgresql.PostgresqlMigrator(), AutoCreate.All);
        return new JsonObject
        {
            ["changes"] = new JsonArray(writer.ToString().Split(";\n").Where(x => x.Contains("idx_mt_events_event"))
                .Select(x => (JsonNode)x.Trim()).ToArray()),
        };
    }
}
