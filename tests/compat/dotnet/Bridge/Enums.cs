// Columns that have enums in another form than the JSON.

using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Weasel.Core;

public class Curtain
{
    public string Id { get; set; } = "";
    public Shade Shade { get; set; }
    public Shade? Lining { get; set; }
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
        }
    }

    public static async Task<JsonNode> HandleAsync(IDocumentStore store, IDocumentSession session, Request request)
    {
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

    private static JsonArray Ids(IReadOnlyList<string> ids) => new([.. ids.Select(x => JsonValue.Create(x))]);
}
