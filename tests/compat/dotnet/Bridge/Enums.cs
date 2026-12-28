// Columns that have enums in another form than the JSON.

using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using JasperFx;
using Marten;
using Weasel.Core;

public class Curtain
{
    public string Id { get; set; } = "";
    public Shade Shade { get; set; }
    public Shade? Lining { get; set; }
}

public enum Handover
{
    Home,
    [JsonStringEnumMemberName("pick-up & go")] PickUp,
    Locker
}

public class HandedOver
{
    public string Id { get; set; } = "";
    public Handover Handover { get; set; }
    public List<Handover> Tried { get; set; } = [];
    public Dictionary<Handover, int> Costs { get; set; } = new();
}

public class Bookmark
{
    public string Id { get; set; } = "";
    public Uri? Link { get; set; }
    public List<Uri> More { get; set; } = [];
}

public static class Enums
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.UseSystemTextJsonForSerialization(request.Setup!.Contains("json_names") ? EnumStorage.AsString : EnumStorage.AsInteger);
        opts.Advanced.DuplicatedFieldEnumStorage =
            request.Setup!.Contains("column_names") ? EnumStorage.AsString : EnumStorage.AsInteger;
        if (request.Setup!.Contains("duplicated"))
        {
            opts.Schema.For<Curtain>().Duplicate(x => x.Shade).Duplicate(x => x.Lining);
            opts.Schema.For<HandedOver>().Duplicate(x => x.Handover);
        }
    }

    public static async Task<JsonNode> HandleAsync(IDocumentStore store, IDocumentSession session, Request request)
    {
        if (request.Setup!.Contains("bookmarks"))
        {
            return await BookmarksAsync(session, request);
        }

        if (request.Setup!.Contains("crates"))
        {
            return await CratesAsync(session, request);
        }

        if (request.Start is not null)
        {
            session.Store(new Curtain { Id = request.Start, Shade = Shade.DarkBlue, Lining = Shade.Red },
                new Curtain { Id = request.Start + "-plain" });
            await session.SaveChangesAsync();
        }

        await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
        await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
        return new JsonObject
        {
            ["blue"] = Ids(await session.Query<Curtain>().Where(x => x.Shade == Shade.DarkBlue).OrderBy(x => x.Id).Select(x => x.Id).ToListAsync()),
            ["lined"] = Ids(await session.Query<Curtain>().Where(x => x.Lining == Shade.Red).OrderBy(x => x.Id).Select(x => x.Id).ToListAsync()),
            ["ordered"] = Ids(await session.Query<Curtain>().OrderBy(x => x.Shade).ThenBy(x => x.Id).Select(x => x.Id).ToListAsync()),
        };
    }

    private static async Task<JsonNode> BookmarksAsync(IDocumentSession session, Request request)
    {
        // Marten cannot search for a Uri, and has no column for one.
        session.Store(new Bookmark { Id = request.Start!, Link = new Uri("https://example.com/a?b=1"), More = [new Uri("ftp://example.com/x")] });
        await session.SaveChangesAsync();
        var all = await session.Query<Bookmark>().OrderBy(x => x.Id).ToListAsync();
        return new JsonObject { ["read"] = new JsonArray([.. all.Select(x => JsonValue.Create($"{x.Id} {x.Link} {string.Join('+', x.More)}"))]) };
    }

    private static async Task<JsonNode> CratesAsync(IDocumentSession session, Request request)
    {
        session.Store(
            new HandedOver { Id = request.Start!, Handover = Handover.PickUp, Tried = [Handover.Home, Handover.PickUp], Costs = { [Handover.PickUp] = 3 } },
            new HandedOver { Id = request.Start + "-plain" });
        await session.SaveChangesAsync();
        var crates = await session.Query<HandedOver>().OrderBy(x => x.Id).ToListAsync();
        Handover[] wanted = [Handover.PickUp];
        return new JsonObject
        {
            ["picked"] = Ids(await session.Query<HandedOver>().Where(x => x.Handover == Handover.PickUp).OrderBy(x => x.Id).Select(x => x.Id).ToListAsync()),
            // Marten 10.7.0 compares a column with the form that enums have in the JSON here.
            ["wanted"] = request.Setup!.Contains("duplicated") ? null : Ids(await session.Query<HandedOver>().Where(x => wanted.Contains(x.Handover)).OrderBy(x => x.Id).Select(x => x.Id).ToListAsync()),
            ["tried"] = Ids(await session.Query<HandedOver>().Where(x => x.Tried.Contains(Handover.PickUp)).OrderBy(x => x.Id).Select(x => x.Id).ToListAsync()),
            ["read"] = new JsonArray([.. crates.Select(x => JsonValue.Create(
                $"{x.Handover} {string.Join('+', x.Tried)} {(x.Costs.TryGetValue(Handover.PickUp, out var cost) ? cost : 0)}"))]),
        };
    }

    private static JsonArray Ids(IReadOnlyList<string> ids) => new([.. ids.Select(x => JsonValue.Create(x))]);
}
