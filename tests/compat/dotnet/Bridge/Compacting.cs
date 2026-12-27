// Replaces the events of a stream by a snapshot, and reads streams that Python has compacted.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx.Events;
using Marten;

public record TankFilled(int Litres);

public class Tank
{
    public Guid Id { get; set; }
    public int Litres { get; set; }
    public int Fillings { get; set; }

    public void Apply(TankFilled e)
    {
        Litres += e.Litres;
        Fillings++;
    }
}

public class KeyedTank
{
    public string Id { get; set; } = "";
    public int Litres { get; set; }
    public int Fillings { get; set; }

    public void Apply(TankFilled e)
    {
        Litres += e.Litres;
        Fillings++;
    }
}

public static class Compacting
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.Events.AddEventType<TankFilled>();
        // Without these, .NET looks for the name of the class, which Python does not store.
        opts.Events.AddEventType<Compacted<Tank>>();
        opts.Events.AddEventType<Compacted<KeyedTank>>();
    }

    // Start says what to do first: fill the tank three times, or compact it up to version Number.
    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var id = request.StringIds ? Guid.Empty : Guid.Parse(request.Stream!);
        if (request.Start == "fill")
        {
            object[] events = [new TankFilled(10), new TankFilled(20), new TankFilled(30)];
            if (request.StringIds) session.Events.Append(request.Stream!, events);
            else session.Events.Append(id, events);
        }
        else if (request.Start == "compact")
        {
            if (request.StringIds)
                await session.Events.CompactStreamAsync<KeyedTank>(request.Stream!, x => x.Version = request.Number);
            else
                await session.Events.CompactStreamAsync<Tank>(id, x => x.Version = request.Number);
        }

        await session.SaveChangesAsync();
        object? tank = request.StringIds
            ? await session.Events.AggregateStreamAsync<KeyedTank>(request.Stream!)
            : await session.Events.AggregateStreamAsync<Tank>(id);
        var state = request.StringIds
            ? await session.Events.FetchStreamStateAsync(request.Stream!)
            : await session.Events.FetchStreamStateAsync(id);
        return JsonSerializer.SerializeToNode(new { tank, state!.Version, state.CompactedVersion })!;
    }
}
