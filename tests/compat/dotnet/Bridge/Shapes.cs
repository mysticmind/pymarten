// Documents with calculated properties, enums as keys, and properties that can have several types.

using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using JasperFx;
using Marten;
using Marten.Linq.CursorPaging;
using Weasel.Core;

public enum Shade { Red, DarkBlue }

[JsonPolymorphic]
[JsonDerivedType(typeof(ByCard), "card")]
[JsonDerivedType(typeof(ByCash), "cash")]
public abstract class Payment;

public class ByCard : Payment
{
    public string Digits { get; set; } = "";
}

public class ByCash : Payment
{
    public decimal Given { get; set; }
}

public class Hamper
{
    public string Id { get; set; } = "";
    public decimal Price { get; set; }
    public int Count { get; set; }
    public decimal Total => Price * Count;
    public Dictionary<Shade, int> Stock { get; set; } = new();
    public Payment? Payment { get; set; }
}

public static class Shapes
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Schema.For<Hamper>().Duplicate(x => x.Total);
        if (request.Number == 1)
        {
            opts.UseSystemTextJsonForSerialization(EnumStorage.AsString, Casing.CamelCase);
        }
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        if (request.Start is not null)
        {
            var page = await session.Query<Hamper>().OrderByDescending(x => x.Total).ThenBy(x => x.Id)
                .ToJsonPageByCursorAsync(request.Start == "" ? null : request.Start, 1);
            return new JsonObject { ["items"] = page.ItemsJson, ["next"] = page.NextCursor };
        }

        session.Store(
            new Hamper { Id = "dotnet", Price = 2.5m, Count = 4, Stock = { [Shade.DarkBlue] = 7 }, Payment = new ByCash { Given = 20 } },
            new Hamper { Id = "dotnet-card", Payment = new ByCard { Digits = "1234" } });
        await session.SaveChangesAsync();
        var hampers = await session.Query<Hamper>().OrderBy(x => x.Id).ToListAsync();
        var answer = new JsonObject
        {
            ["expensive"] = new JsonArray([.. (await session.Query<Hamper>().Where(x => x.Total > 5).OrderBy(x => x.Id)
                .Select(x => x.Id).ToListAsync()).Select(x => JsonValue.Create(x))]),
        };
        foreach (var hamper in hampers)
        {
            answer[hamper.Id] = new JsonObject
            {
                ["total"] = hamper.Total,
                ["blue"] = hamper.Stock.TryGetValue(Shade.DarkBlue, out var count) ? count : null,
                ["payment"] = hamper.Payment switch { ByCard card => card.Digits, ByCash cash => cash.Given.ToString("0.#"), _ => null },
            };
        }

        return answer;
    }
}
