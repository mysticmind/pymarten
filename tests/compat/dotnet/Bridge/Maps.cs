// Places and areas, with PostGIS.

using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.PostGIS;
using NetTopologySuite.Geometries;

public class Landmark
{
    public string Id { get; set; } = "";
    public Geometry? Shape { get; set; }
}

public static class Maps
{
    private static readonly GeometryFactory Factory = new(new PrecisionModel(), 4326);

    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.UsePostGIS();
        opts.RegisterDocumentType<Landmark>();
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session)
    {
        Coordinate At(double x, double y) => new(x, y);
        session.Store(
            new Landmark { Id = "point", Shape = Factory.CreatePoint(At(-122.33, 47.61)) },
            new Landmark { Id = "line", Shape = Factory.CreateLineString([At(-123, 47.6), At(-122, 47.6)]) },
            new Landmark { Id = "area", Shape = Factory.CreatePolygon([At(-122.5, 47.5), At(-122.1, 47.5), At(-122.1, 47.9), At(-122.5, 47.5)]) },
            new Landmark { Id = "points", Shape = Factory.CreateMultiPointFromCoords([At(1, 2), At(3, 4)]) });
        await session.SaveChangesAsync();
        var here = Factory.CreatePoint(At(-122.3, 47.6));
        var near = await session.WithinDistanceAsync<Landmark>(x => x.Shape, here, 5000);
        var nearest = await session.NearestToAsync<Landmark>(x => x.Shape, here, 3);
        var shapes = await session.Query<Landmark>().Where(x => x.Id.StartsWith("python")).ToListAsync();
        return new JsonObject
        {
            ["near"] = new JsonArray(near.Select(x => (JsonNode)x.Id).ToArray()),
            ["nearest"] = new JsonArray(nearest.Select(x => (JsonNode)x.Id).ToArray()),
            ["shapes"] = new JsonObject(shapes.Select(x => KeyValuePair.Create(x.Id, (JsonNode?)x.Shape?.AsText()))),
        };
    }
}
