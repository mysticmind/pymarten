// Settings for all document types, and tables without the columns that only inform.

using System.Text.Json.Nodes;
using JasperFx;
using Marten;

public class Leaflet
{
    public string Id { get; set; } = "";
    public string Text { get; set; } = "";
}

public class Contract
{
    public string Id { get; set; } = "";
    public string Text { get; set; } = "";
}

public static class Policies
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Policies.AllDocumentsSoftDeletedWithPartitioning();
        opts.Policies.DisableInformationalFields();
        opts.Policies.ForAllDocuments(x => x.Metadata.CorrelationId.Enabled = true);
        opts.Schema.For<Leaflet>();
        opts.Schema.For<Contract>().UseOptimisticConcurrency(true);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var storage = session.DocumentStore.Storage;
        if (request.Start is not null) await storage.ApplyAllConfiguredChangesToDatabaseAsync();
        var migration = await storage.Database.CreateMigrationAsync();
        var writer = new StringWriter();
        migration.WriteAllUpdates(writer, new Weasel.Postgresql.PostgresqlMigrator(), AutoCreate.All);
        var changes = writer.ToString();
        session.Store(new Leaflet { Id = "dotnet", Text = "dotnet" });
        if (request.Start is null) session.Store(new Contract { Id = "dotnet", Text = "dotnet" });
        await session.SaveChangesAsync();
        return new JsonObject
        {
            ["changes"] = new JsonArray(changes.Split(";\n").Where(x => x.Contains("mt_doc_"))
                .Select(x => (JsonNode)x.Trim()).ToArray()),
            ["found"] = new JsonArray((await session.Query<Leaflet>().OrderBy(x => x.Id).ToListAsync())
                .Select(x => (JsonNode)x.Text).ToArray()),
        };
    }
}
