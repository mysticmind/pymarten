// Lists with columns of their own.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.Linq;

public class RackPart
{
    public string Name { get; set; } = "";
}

public class Rack
{
    public int Id { get; set; }
    public string[] Labels { get; set; } = [];
    public int[] Sizes { get; set; } = [];
    public Guid[] Keys { get; set; } = [];
    public RackPart[] Parts { get; set; } = [];
}

public static class Racks
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Schema.For<Rack>().Duplicate(x => x.Labels).Duplicate(x => x.Sizes).Duplicate(x => x.Keys);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentStore store, IDocumentSession session)
    {
        session.Store(new Rack
        {
            Id = 1, Labels = ["a", "b\"c"], Sizes = [1, 2], Keys = [Guid.Parse("00000000-0000-0000-0000-000000000005")]
        });
        await session.SaveChangesAsync();
        var migration = await store.Storage.Database.CreateMigrationAsync();
        var changed = migration.Deltas.Where(x => x.Difference != Weasel.Core.SchemaPatchDifference.None)
            .Select(x => x.SchemaObject.Identifier.Name).Where(x => x.Contains("rack")).ToArray();
        var labelled = await Marten.QueryableExtensions.ToListAsync(
            session.Query<Rack>().Where(x => x.Labels.Contains("a")).OrderBy(x => x.Id).Select(x => x.Id));
        return new JsonObject
        {
            ["labelled"] = JsonSerializer.SerializeToNode(labelled), ["changed"] = JsonSerializer.SerializeToNode(changed)
        };
    }
}
