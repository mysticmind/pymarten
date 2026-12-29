// Events with tags, and decisions that depend on them.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Tags;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Events;
using Marten.Storage;
using Npgsql;

public record GuestId(Guid Value);
public record RoomCode(string Value);
public record SeatNumber(int Value);
public record TicketNumber(long Value);
public record NightOf(DateOnly Value);

public record RoomBooked(string Name);
public record RoomLeft(string Name);

public class Stay
{
    public int Count { get; set; }
    public void Apply(RoomBooked e) => Count++;
    public void Apply(RoomLeft e) => Count++;
}

public record TagValues(string Name, Guid? Guest, string? Room, int? Seat, long? Ticket, DateOnly? Night)
{
    public object[] All => new object?[]
    {
        Guest is { } g ? new GuestId(g) : null, Room is { } r ? new RoomCode(r) : null,
        Seat is { } s ? new SeatNumber(s) : null, Ticket is { } t ? new TicketNumber(t) : null,
        Night is { } n ? new NightOf(n) : null
    }.OfType<object>().ToArray();
}

public static class Tags
{
    // A decision that is still to be saved.
    private static DocumentStore? _store;
    private static IDocumentSession? _session;
    private static IEventBoundary<Stay>? _boundary;

    private static DocumentStore Open(Request request)
    {
        var setup = request.Setup ?? [];
        return DocumentStore.For(opts =>
        {
            opts.Connection(request.Connection);
            opts.DatabaseSchemaName = request.Schema!;
            opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
            opts.DisableNpgsqlLogging = true;
            opts.Events.StreamIdentity = request.StringIds ? StreamIdentity.AsString : StreamIdentity.AsGuid;
            opts.Events.TenancyStyle = request.Tenant is null ? TenancyStyle.Single : TenancyStyle.Conjoined;
            opts.Events.AddEventType<RoomBooked>();
            opts.Events.AddEventType<RoomLeft>();
            if (setup.Contains("hstore")) opts.Events.DcbStorageMode = DcbStorageMode.HStore;
            opts.Events.UseArchivedStreamPartitioning = setup.Contains("partitions");
            if (setup.Contains("metadata"))
            {
                opts.Events.MetadataConfig.EnableAll();
            }

            opts.Events.RegisterTagType<GuestId>("guest");
            opts.Events.RegisterTagType<RoomCode>();
            opts.Events.RegisterTagType<SeatNumber>();
            opts.Events.RegisterTagType<TicketNumber>();
            opts.Events.RegisterTagType<NightOf>();
        });
    }

    private static IDocumentSession OpenSession(DocumentStore store, Request request) =>
        request.Tenant is null ? store.LightweightSession() : store.LightweightSession(request.Tenant);

    private static IEvent[] Build(IDocumentSession session, Request request) => request.Events!.Select(e =>
    {
        var values = e.Data.Deserialize<TagValues>(JsonSerializerOptions.Web)!;
        object data = e.Type == "room_booked" ? new RoomBooked(values.Name) : new RoomLeft(values.Name);
        return session.Events.BuildEvent(data).WithTag(values.All);
    }).ToArray();

    // Several workers book until there are as many events as Number allows. Each decides on what it has read.
    private static async Task<JsonNode> RaceAsync(DocumentStore store, Request request, EventTagQuery query)
    {
        await using (var warm = OpenSession(store, request)) await warm.Events.FetchForWritingByTags<Stay>(query);
        await using (var connection = new NpgsqlConnection(request.Connection))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand(
                $"select pg_advisory_lock_shared({request.StartLock}); select pg_advisory_unlock_shared({request.StartLock})",
                connection);
            await command.ExecuteNonQueryAsync();
        }

        var results = await Task.WhenAll(Enumerable.Range(0, request.Workers).Select(async _ =>
        {
            int saved = 0, refused = 0;
            while (true)
            {
                await using var session = OpenSession(store, request);
                var boundary = await session.Events.FetchForWritingByTags<Stay>(query);
                if ((boundary.Aggregate?.Count ?? 0) >= request.Number) return (saved, refused);
                boundary.AppendMany(Build(session, request));
                try
                {
                    await session.SaveChangesAsync();
                    saved++;
                }
                catch (DcbConcurrencyException)
                {
                    refused++;
                }
            }
        }));
        return new JsonObject { ["saved"] = results.Sum(x => x.saved), ["refused"] = results.Sum(x => x.refused) };
    }

    // Start is what to do, and Taken is the guest that it is about.
    public static async Task<JsonNode> HandleAsync(Request request)
    {
        if (request.Start == "save")
        {
            await using var kept = _store!;
            await using var decision = _session!;
            _boundary!.AppendMany(Build(decision, request));
            await decision.SaveChangesAsync();
            return new JsonObject();
        }

        var store = Open(request);
        var session = OpenSession(store, request);
        var query = Guid.TryParse(request.Taken, out var guest) ? new EventTagQuery().Or(new GuestId(guest)) : null;
        if (request.Start == "fetch")
        {
            if (request.Number == 1) query = query!.AndEventsOfType<RoomBooked>();
            _boundary = await session.Events.FetchForWritingByTags<Stay>(query!);
            (_store, _session) = (store, session);
            return new JsonObject { ["count"] = _boundary.Aggregate?.Count ?? 0 };
        }

        await using var _ = store;
        await using var __ = session;
        if (request.Start == "race") return await RaceAsync(store, request, query!);
        switch (request.Start)
        {
            case "setup":
                await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
                break;
            case "check":
                await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
                break;
            case "append" when request.StringIds:
                session.Events.Append(request.Stream!, Build(session, request).Cast<object>().ToArray());
                break;
            case "append":
                session.Events.Append(Guid.Parse(request.Stream!), Build(session, request).Cast<object>().ToArray());
                break;
            case "tombstone" when request.StringIds:
                session.Events.TombstoneStream(request.Stream!);
                break;
            case "tombstone":
                session.Events.TombstoneStream(Guid.Parse(request.Stream!));
                break;
            case "archive" when request.StringIds:
                session.Events.ArchiveStream(request.Stream!);
                break;
            case "archive":
                session.Events.ArchiveStream(Guid.Parse(request.Stream!));
                break;
            case "unarchive" when request.StringIds:
                session.Events.UnArchiveStream(request.Stream!);
                break;
            case "unarchive":
                session.Events.UnArchiveStream(Guid.Parse(request.Stream!));
                break;
            case "assign" when request.StringIds:
                session.Events.AssignTagWhere(e => e.StreamKey == request.Stream, new GuestId(guest));
                break;
            case "assign":
                var stream = Guid.Parse(request.Stream!);
                session.Events.AssignTagWhere(e => e.StreamId == stream, new GuestId(guest));
                break;
            case "read":
                var events = await session.Events.QueryByTagsAsync(query!, true);
                return new JsonObject
                {
                    ["events"] = JsonSerializer.SerializeToNode(events.Select(e => new
                    {
                        type = e.EventTypeName,
                        tags = e.Tags!.Select(t => t.Value.ToString()).Order()
                    }))
                };
        }

        await session.SaveChangesAsync();
        return new JsonObject();
    }
}
