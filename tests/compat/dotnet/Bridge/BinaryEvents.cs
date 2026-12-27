// Events that are stored as compressed JSON.

using System.IO.Compression;
using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx.Events;
using Marten;

public record EngineSampled(string Sensor, int[] Samples);

public sealed class GzipEvents : IEventBinarySerializer
{
    public byte[] Serialize(Type type, object data)
    {
        using var output = new MemoryStream();
        using (var gzip = new GZipStream(output, CompressionLevel.Fastest))
        {
            JsonSerializer.Serialize(gzip, data, type);
        }

        return output.ToArray();
    }

    public object Deserialize(Type type, byte[] data)
    {
        using var gzip = new GZipStream(new MemoryStream(data), CompressionMode.Decompress);
        return JsonSerializer.Deserialize(gzip, type)!;
    }
}

public static class BinaryEvents
{
    public static void Configure(StoreOptions opts) => opts.Events.UseBinarySerializer<EngineSampled>(new GzipEvents());

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        object[] events = [new EngineSampled("dotnet", [1, 2, 3])];
        if (request.StringIds) session.Events.Append(request.Stream!, events);
        else session.Events.Append(Guid.Parse(request.Stream!), events);
        await session.SaveChangesAsync();
        var stored = request.StringIds
            ? await session.Events.FetchStreamAsync(request.Stream!)
            : await session.Events.FetchStreamAsync(Guid.Parse(request.Stream!));
        return JsonSerializer.SerializeToNode(stored.Select(x => (EngineSampled)x.Data))!;
    }
}
