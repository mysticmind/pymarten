// Tables that TimescaleDB splits by time.

using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.TimescaleDB;

public class Observation
{
    public string Id { get; set; } = "";
    public DateTimeOffset SeenAt { get; set; }
    public double Amount { get; set; }
}

public static class Times
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.UseTimescaleDB(ts => ts.DocumentAsHypertable<Observation>(x => x.SeenAt, hyper =>
        {
            hyper.ChunkInterval = TimeSpan.FromDays(1);
            hyper.CompressAfter = TimeSpan.FromDays(30);
            hyper.RetainFor = TimeSpan.FromDays(36500);
            hyper.ContinuousAggregate("each_day", "1 day", "count(*) as seen");
        }));
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var storage = session.DocumentStore.Storage;
        if (request.Start is not null) await storage.ApplyAllConfiguredChangesToDatabaseAsync();
        var migration = await storage.Database.CreateMigrationAsync();
        var writer = new StringWriter();
        migration.WriteAllUpdates(writer, new Weasel.Postgresql.PostgresqlMigrator(), AutoCreate.All);
        session.Store(new Observation { Id = "dotnet", SeenAt = new DateTimeOffset(2026, 3, 1, 10, 0, 0, TimeSpan.Zero), Amount = 1 });
        await session.SaveChangesAsync();
        var all = await session.Query<Observation>().OrderBy(x => x.SeenAt).ToListAsync();
        return new JsonObject
        {
            ["changes"] = new JsonArray(writer.ToString().Split(";\n").Where(x => x.Contains("observation") || x.Contains("each_day"))
                .Select(x => (JsonNode)x.Trim()).ToArray()),
            ["found"] = new JsonArray(all.Select(x => (JsonNode)x.Id).ToArray()),
        };
    }
}
