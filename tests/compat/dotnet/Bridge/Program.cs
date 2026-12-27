// Lets the Python tests drive .NET Marten. Reads one JSON request per line, and answers each with one line of JSON.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Storage;

while (await Console.In.ReadLineAsync() is { } line)
{
    JsonNode response;
    try
    {
        response = await Bridge.HandleAsync(JsonSerializer.Deserialize<Request>(line, JsonSerializerOptions.Web)!);
    }
    catch (Exception e)
    {
        response = new JsonObject { ["error"] = e.GetType().Name, ["message"] = e.Message };
    }

    Console.WriteLine(response.ToJsonString());
}

public static class Bridge
{
    public static async Task<JsonNode> HandleAsync(Request request)
    {
        await using var store = DocumentStore.For(opts =>
        {
            opts.Connection(request.Connection);
            // The tests load the exported schema, so .NET must accept it as it is.
            opts.AutoCreateSchemaObjects = AutoCreate.None;
            opts.DisableNpgsqlLogging = true;
            opts.Events.StreamIdentity = request.StringIds ? StreamIdentity.AsString : StreamIdentity.AsGuid;
            opts.Events.TenancyStyle = request.Tenant is null ? TenancyStyle.Single : TenancyStyle.Conjoined;
            opts.Events.AddEventType<OrderPlaced>();
            opts.Events.AddEventType<OrderShipped>();
        });
        await using var session = request.Tenant is null
            ? store.LightweightSession()
            : store.LightweightSession(request.Tenant);

        switch (request.Command)
        {
            case "assert_schema":
                await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
                break;

            case "append":
                Append(session, request);
                await session.SaveChangesAsync();
                break;

            case "append_and_fail":
                // The append draws sequence numbers, then starting a stream that exists fails the save.
                Append(session, request);
                if (request.StringIds) session.Events.StartStream(request.Taken!, new OrderShipped("late"));
                else session.Events.StartStream(Guid.Parse(request.Taken!), new OrderShipped("late"));
                try
                {
                    await session.SaveChangesAsync();
                }
                catch
                {
                    // Marten 10.7.0 loses tombstones if the store closes at once (GH-6453, fixed after 10.7.0).
                    await Task.Delay(500);
                    throw;
                }

                break;

            case "read":
                return await ReadAsync(session, request);

            default:
                throw new ArgumentException($"Unknown command {request.Command}");
        }

        return new JsonObject();
    }

    private static void Append(IDocumentSession session, Request request)
    {
        var events = request.Events!.Select(e => e.Type switch
        {
            "order_placed" => (object)e.Data.Deserialize<OrderPlaced>()!,
            "order_shipped" => e.Data.Deserialize<OrderShipped>()!,
            _ => throw new ArgumentException($"Unknown event type {e.Type}")
        }).ToArray();

        if (request.StringIds) session.Events.Append(request.Stream!, events);
        else session.Events.Append(Guid.Parse(request.Stream!), events);
    }

    private static async Task<JsonNode> ReadAsync(IDocumentSession session, Request request)
    {
        var id = request.StringIds ? Guid.Empty : Guid.Parse(request.Stream!);
        var events = request.StringIds
            ? await session.Events.FetchStreamAsync(request.Stream!)
            : await session.Events.FetchStreamAsync(id);
        var order = request.StringIds
            ? (await session.Events.AggregateStreamAsync<KeyedOrder>(request.Stream!))?.Summary
            : (await session.Events.AggregateStreamAsync<Order>(id))?.Summary;

        return JsonSerializer.SerializeToNode(new
        {
            events = events.Select(e => new
            {
                type = e.EventTypeName, version = e.Version, tenant = e.TenantId, data = e.Data
            }),
            aggregate = order
        })!;
    }
}

public record Request(
    string Command, string Connection, bool StringIds, string? Tenant, string? Stream, string? Taken,
    EventData[]? Events);

public record EventData(string Type, JsonElement Data);

public enum Priority { Normal, Express, SameDay }

public record Address(string City);

public record OrderPlaced(
    Guid CustomerId, decimal Total, Priority Priority, TimeSpan? Window, DateTimeOffset PlacedAt, string? Note,
    Address? ShipTo);

public record OrderShipped(string Carrier);

public record OrderSummary(decimal Total, string? Carrier)
{
    public static readonly OrderSummary Empty = new(0, null);
}

public partial class Order
{
    public Guid Id { get; set; }
    public OrderSummary Summary { get; set; } = OrderSummary.Empty;
    public void Apply(OrderPlaced e) => Summary = Summary with { Total = Summary.Total + e.Total };
    public void Apply(OrderShipped e) => Summary = Summary with { Carrier = e.Carrier };
}

public partial class KeyedOrder
{
    public string Id { get; set; } = "";
    public OrderSummary Summary { get; set; } = OrderSummary.Empty;
    public void Apply(OrderPlaced e) => Summary = Summary with { Total = Summary.Total + e.Total };
    public void Apply(OrderShipped e) => Summary = Summary with { Carrier = e.Carrier };
}
