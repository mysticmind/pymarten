// Events that are named after the classes that they are nested in.

using System.Text.Json.Nodes;
using JasperFx.Events;
using Marten;

public class GroupEvents
{
    public record Created(string Name);

    public class OfMembers
    {
        public record MemberAdded(string Name);

        public record Moved<T>(T Name);
    }
}

public class UserEvents
{
    public record Created(string Name);

    public record Changed<T>(T Name);
}

public record Renamed<T>(T Name);

public record UserRemoved(string Name);

public static class EventNames
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.Events.StreamIdentity = StreamIdentity.AsString;
        if (request.Start is not null) opts.Events.EventNamingStyle = EventNamingStyle.SmarterTypeName;
        opts.Events.AddEventTypes([
            typeof(GroupEvents.Created), typeof(GroupEvents.OfMembers.MemberAdded), typeof(UserRemoved),
            typeof(UserEvents.Changed<UserRemoved>), typeof(UserEvents.Changed<GroupEvents.OfMembers.MemberAdded>),
            typeof(UserEvents.Changed<string>), typeof(UserEvents.Changed<int>), typeof(UserEvents.Changed<bool>),
            typeof(UserEvents.Changed<Guid>), typeof(UserEvents.Changed<decimal>), typeof(UserEvents.Changed<double>),
            typeof(UserEvents.Changed<DateTimeOffset>), typeof(UserEvents.Changed<DateOnly>),
            typeof(GroupEvents.OfMembers.Moved<UserRemoved>), typeof(Renamed<string>), typeof(Renamed<UserRemoved>),
            typeof(UserEvents.Changed<List<string>>), typeof(UserEvents.Changed<Renamed<int>>),
            typeof(UserEvents.Changed<long>), typeof(UserEvents.Changed<TimeSpan>), typeof(UserEvents.Changed<TimeOnly>),
            typeof(UserEvents.Changed<Dictionary<string, int>>),
        ]);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var id = Guid.Parse("11111111-2222-3333-4444-555555555555");
        var removed = new UserRemoved("d");
        session.Events.Append("dotnet", new GroupEvents.Created("a"), new GroupEvents.OfMembers.MemberAdded("b"), removed,
            new UserEvents.Changed<UserRemoved>(removed),
            new UserEvents.Changed<GroupEvents.OfMembers.MemberAdded>(new GroupEvents.OfMembers.MemberAdded("e")),
            new UserEvents.Changed<string>("f"), new UserEvents.Changed<int>(1), new UserEvents.Changed<bool>(true),
            new UserEvents.Changed<Guid>(id), new UserEvents.Changed<decimal>(1.5m), new UserEvents.Changed<double>(2.5),
            new UserEvents.Changed<DateTimeOffset>(DateTimeOffset.UnixEpoch),
            new UserEvents.Changed<DateOnly>(new DateOnly(2026, 1, 2)),
            new GroupEvents.OfMembers.Moved<UserRemoved>(removed), new Renamed<string>("g"),
            new Renamed<UserRemoved>(removed), new UserEvents.Changed<List<string>>(["h"]),
            new UserEvents.Changed<Renamed<int>>(new Renamed<int>(3)), new UserEvents.Changed<long>(4),
            new UserEvents.Changed<TimeSpan>(TimeSpan.FromHours(1)), new UserEvents.Changed<TimeOnly>(new TimeOnly(1, 2)),
            new UserEvents.Changed<Dictionary<string, int>>(new() { ["i"] = 5 }), new Archived("done"));
        await session.SaveChangesAsync();
        var events = await session.Events.FetchStreamAsync(request.Stream!);
        return new JsonArray(events.Select(x => (JsonNode)x.EventTypeName).ToArray());
    }
}
