// Searches for vectors, and for those together with text.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events.Vectors;
using Marten;
using Marten.PgVector;
using Marten.PgVector.Projection;
using JasperFx.Events.Projections;
using IEmbeddingProvider = JasperFx.Events.Vectors.IEmbeddingProvider;
using DistanceFunction = JasperFx.Events.Vectors.DistanceFunction;

public static class Vectors
{
    public static void ConfigureProjection(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.UsePgVector();
        var projection = new TaleVectors();
        opts.Projections.Add(projection, ProjectionLifecycle.Inline);
        opts.Storage.ExtendedSchemaObjects.Add(projection.BuildTable(opts));
        opts.Events.AddEventType<TaleTold>();
        opts.Events.AddEventType<TaleRetitled>();
        opts.Events.AddEventType<TaleForgotten>();
    }

    public static async Task<JsonNode> ProjectAsync(IDocumentSession session, Request request)
    {
        if (request.Start is not null)
        {
            await session.DocumentStore.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
            session.Events.Append("dotnet", new TaleTold("The fox", "in the snow"));
            session.Events.Append("forgotten", new TaleTold("The bear", "asleep"));
            await session.SaveChangesAsync();
            session.Events.Append("dotnet", new TaleRetitled("The snow fox"));
            session.Events.Append("forgotten", new TaleForgotten("bye"));
            await session.SaveChangesAsync();
        }

        var found = await session.VectorProjectionSearchAsync<string>(
            "tale_vectors", new float[] { 1f, 0f, 1f }, 10, DistanceFunction.L2);
        return JsonSerializer.SerializeToNode(found)!;
    }

    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.UsePgVector();
        opts.Schema.For<Melody>().SoftDeleted().FullTextIndex(x => x.Lyrics);
        opts.VectorIndex<Melody>(x => x.MainTheme, 3, m: 8, efConstruction: 32);
        opts.VectorIndex<Melody>(x => x.MainTheme, 3, DistanceFunction.L2);
        opts.VectorIndex<Melody>(x => x.MainTheme, 3, DistanceFunction.InnerProduct);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        if (request.Start is not null)
        {
            session.Store(new Melody { Id = "dotnet", Lyrics = "a fox at dusk", MainTheme = [0.8f, 0.6f, 0f] });
            await session.SaveChangesAsync();
        }

        var results = new Dictionary<string, object>();
        foreach (var distance in Enum.GetValues<DistanceFunction>())
        {
            var found = await session.VectorSearchWithScoresAsync<Melody>(
                x => x.MainTheme, new float[] { 1f, 0.5f, 0f }, 10, distance);
            results[distance.ToString()] = found.Select(x => new { x.Document.Id, x.Distance });
        }

        var hybrid = await session.HybridSearchWithScoresAsync<Melody>(
            x => x.MainTheme, "fox", new float[] { 0f, 0f, 1f }, 10,
            new HybridSearchOptions(Distance: DistanceFunction.Cosine));
        results["hybrid"] = hybrid.Select(x => new { x.Document.Id, Distance = x.Score });
        return JsonSerializer.SerializeToNode(results)!;
    }
}

public class Melody
{
    public string Id { get; set; } = "";
    public string Lyrics { get; set; } = "";
    public float[]? MainTheme { get; set; }
}

public record TaleTold(string Title, string Body);

public record TaleRetitled(string Title);

public record TaleForgotten(string Reason);

public class TaleVectors(): VectorProjection<string>("tale_vectors", new CharacterCounts())
{
    protected override void Configure(VectorProjectionMap<string> map)
    {
        map.Map<TaleTold>(e => $"{e.Data.Title} {e.Data.Body}", e => e.StreamKey!);
        map.Map<TaleRetitled>(e => e.Data.Title, e => e.StreamKey!);
        map.Delete<TaleForgotten>(e => e.StreamKey!);
    }
}

public class CharacterCounts: IEmbeddingProvider
{
    public int Dimensions => 3;

    public Task<ReadOnlyMemory<float>[]> GenerateEmbeddingsAsync(string[] texts, CancellationToken token = default) =>
        Task.FromResult(texts
            .Select(x => new ReadOnlyMemory<float>([x.Length, x.Count(c => c == 'e'), x.Count(c => c == 'o')]))
            .ToArray());
}
