// Documents with a column for their bytes.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using Marten;

public class Scan : IBinaryDocument
{
    public string Id { get; set; } = "";
    public string Shelf { get; set; } = "";
    public byte[]? BinaryData { get; set; }
}

public class ColorScan : Scan
{
    public int Depth { get; set; }
}

public static class BinaryDocuments
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Schema.For<Scan>().Duplicate(x => x.Shelf).SoftDeleted().AddSubClass<ColorScan>();
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session)
    {
        session.Store(
            new Scan { Id = "dotnet", Shelf = "A", BinaryData = [0, 159, 146, 150] },
            new ColorScan { Id = "empty", Shelf = "B", Depth = 8, BinaryData = [] },
            new Scan { Id = "none", Shelf = "C" });
        await session.SaveChangesAsync();
        var scans = await session.Query<Scan>().OrderBy(x => x.Id).ToListAsync();
        return JsonSerializer.SerializeToNode(scans.ToDictionary(x => x.Id, x => x.BinaryData))!;
    }
}
