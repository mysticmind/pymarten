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

public class Versions
{
    public class V1
    {
        public record CustomerCreated(string Name);
    }

    public class V2
    {
        public record CustomerCreated(string Name, string Email);
    }
}

public class Outer
{
    public class Kept
    {
        public string Id { get; set; } = "";
    }

    public class Inner
    {
        public class Kept
        {
            public string Id { get; set; } = "";
        }

        public class Held<T>
        {
            public string Id { get; set; } = "";
            public T? Value { get; set; }
        }
    }
}

public class Pair<TA, TB>
{
    public string Id { get; set; } = "";
    public TA? First { get; set; }
    public TB? Second { get; set; }
}

public class Counted<T>
{
    public int Id { get; set; }
    public T? Value { get; set; }
}

public static class EventNames
{
    public static async Task<JsonNode> CountAsync(IDocumentSession session)
    {
        var counted = new Counted<string> { Value = "dotnet" };
        session.Store(counted);
        await session.SaveChangesAsync();
        return new JsonObject { ["id"] = counted.Id };
    }

    public static JsonNode Tables(IDocumentStore store) => new JsonArray(new[]
    {
        typeof(Outer.Kept), typeof(Outer.Inner.Kept), typeof(Outer.Inner.Held<int>), typeof(Pair<string, int>),
        typeof(Pair<long, bool>), typeof(Pair<double, decimal>), typeof(Pair<Guid, DateTimeOffset>),
        typeof(Pair<DateOnly, TimeOnly>), typeof(Pair<TimeSpan, UserRemoved>),
        typeof(Pair<List<string>, Dictionary<string, UserRemoved>>), typeof(Pair<Outer.Kept, Outer.Inner.Held<string>>),
    }.Select(x => (JsonNode)store.Options.FindOrResolveDocumentType(x).TableName.Name).ToArray());

    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.Events.StreamIdentity = StreamIdentity.AsString;
        // Not registered in "unknown", so that only the names of the classes are left to go by.
        if (request.Start == "versions")
            opts.Events.AddEventTypes([typeof(Versions.V1.CustomerCreated), typeof(Versions.V2.CustomerCreated)]);
        if (request.Start is "versions" or "unknown") return;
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
        if (request.Start is "versions" or "unknown")
        {
            if (request.Start == "versions")
            {
                session.Events.Append("dotnet", new Versions.V1.CustomerCreated("Ann"),
                    new Versions.V2.CustomerCreated("Bob", "bob@example.com"));
                await session.SaveChangesAsync();
            }

            var found = await session.Events.FetchStreamAsync(request.Stream!);
            return new JsonArray(found.Select(x => (JsonNode)$"{x.EventTypeName}: {x.Data}").ToArray());
        }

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
