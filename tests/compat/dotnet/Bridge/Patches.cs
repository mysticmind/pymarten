// The same patches as in test_patching.py, by name.

using System.Text.Json.Nodes;
using JasperFx.Events;
using Marten;
using Marten.Patching;

public static class Patches
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        if (request.Tenant is not null) opts.Policies.AllDocumentsAreMultiTenanted();
        var basket = opts.Schema.For<Basket>().Duplicate(x => x.Name).Duplicate(x => x.Count)
            .Duplicate(x => x.Inner!.Sku).Duplicate(x => x.State);
        if (request.Broken) basket.UseNumericRevisions(true);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var id = Guid.Parse(request.Stream!);
        var line = new Line { Sku = "new", Quantity = 9, Price = 1.50m };
        var first = new Line { Sku = "a", Quantity = 1, Price = 0.5m };
        var p = request.Start == "where"
            ? session.Patch<Basket>(x => x.Id == id && x.Count > 1)
            : session.Patch<Basket>(id);
        _ = request.Start switch
        {
            "set" => p.Set(x => x.Name, "it's 100% \"new\"").Set(x => x.State, Priority.SameDay)
                .Set(x => x.At, new DateTimeOffset(2026, 12, 27, 1, 2, 3, TimeSpan.Zero)).Set(x => x.Price, 12.50m),
            "set_deep" => p.Set(x => x.Inner!.Sku, "deep").Set(x => x.Inner!.Quantity, 7),
            "set_object" => p.Set(x => x.Inner, line),
            "set_null" => p.Set(x => x.Inner, null),
            "set_list" => p.Set(x => x.Numbers, new[] { 7, 8 }),
            "set_in_nothing" => p.Set(x => x.Nothing!.Sku, "lost"),
            "set_by_name" => p.Set("Extra", 5).Set("Note", x => x.Inner, "n"),
            "where" => p.Set(x => x.Count, 0),
            "increment" => p.Increment(x => x.Count).Increment(x => x.Long, 5L).Increment(x => x.Weight, 2.5)
                .Increment(x => x.Price, 0.25m).Increment(x => x.ByKey["tea"], 3).Increment(x => x.ByKey["milk"], 2),
            "append" => p.Append(x => x.Numbers, 1).Append(x => x.Lines, line).Append(x => x.ByKey, "milk", 4)
                .Append(x => x.LinesByKey, "k", line),
            "append_missing" => p.AppendIfNotExists(x => x.Numbers, 2).AppendIfNotExists(x => x.Numbers, 5)
                .AppendIfNotExists(x => x.Lines, first).AppendIfNotExists(x => x.Lines, line)
                .AppendIfNotExists(x => x.ByKey, "tea", 9).AppendIfNotExists(x => x.ByKey, "milk", 9),
            "append_where" => p.AppendIfNotExists(x => x.Lines, line, x => x.Sku == "a")
                .AppendIfNotExists(x => x.Lines, line, x => x.Quantity > 100),
            "append_to_nothing" => p.Append(x => x.Missing!, 3).Insert(x => x.MissingWords!, "w", 4),
            "insert" => p.Insert(x => x.Numbers, 0, 0).Insert(x => x.Numbers, 9).Insert(x => x.Words, "m", 1)
                .Insert(x => x.Words, "end", 99),
            "insert_missing" => p.InsertIfNotExists(x => x.Numbers, 2, 0).InsertIfNotExists(x => x.Numbers, 6, 1)
                .InsertIfNotExists(x => x.Lines, line, x => x.Sku == "a", 0)
                .InsertIfNotExists(x => x.Lines, line, x => x.Sku == "zz", 0),
            "remove" => p.Remove(x => x.Numbers, 2).Remove(x => x.Lines, first).Remove(x => x.ByKey, "tea"),
            "remove_every" => p.Remove(x => x.Numbers, 2, RemoveAction.RemoveAll),
            "remove_where" => p.Remove(x => x.Lines, x => x.Quantity > 1 && x.Sku != "c"),
            "remove_every_where" => p.Remove(x => x.Lines, x => x.Sku == "a" || x.Price >= 3m, RemoveAction.RemoveAll),
            "rename" => p.Set(x => x.Count, 50).Rename("Name", x => x.Nick!).Increment(x => x.Count),
            "rename_deep" => p.Rename("Sku", x => x.Inner!.Note!),
            "duplicate" => p.Set(x => x.Name, "copied").Duplicate(x => x.Name, x => x.Nick!, x => x.Inner!.Sku, x => x.Nothing!.Sku),
            "delete" => p.Delete(x => x.Inner).Delete("Name").Delete("Sku", x => x.LinesByKey["one"]),
            "dotted" => p.Set(x => x.ByKey["north.east"], 7).Increment(x => x.ByKey["north.east"], 2)
                .Set(x => x.LinesByKey["v1.2"], line).Set(x => x.LinesByKey["v1.2"].Note, "n")
                .Rename("Sku", x => x.LinesByKey["v1.2"].Note!).Duplicate(x => x.ByKey["north.east"], x => x.Count)
                .Delete("Sku", x => x.LinesByKey["one"]),
            "gone" => p.Rename("Unknown", x => x.Nick!).Duplicate(x => x.LinesByKey["none"].Sku, x => x.Nick!)
                .Set(x => x.Count, 6),
            "nothing" => p,
            _ => throw new ArgumentException($"Unknown patch {request.Start}")
        };
        await session.SaveChangesAsync();
        return new JsonObject();
    }
}

public class Line
{
    public string Sku { get; set; } = "";
    public int Quantity { get; set; }
    public decimal Price { get; set; }
    public string? Note { get; set; }
}

public class Basket
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public string? Nick { get; set; }
    public int Count { get; set; }
    public long Long { get; set; }
    public double Weight { get; set; }
    public decimal Price { get; set; }
    public Priority State { get; set; }
    public DateTimeOffset At { get; set; }
    public int[] Numbers { get; set; } = [];
    public List<string> Words { get; set; } = [];
    public List<Line> Lines { get; set; } = [];
    public int[]? Missing { get; set; }
    public List<string>? MissingWords { get; set; }
    public Line? Inner { get; set; }
    public Line? Nothing { get; set; }
    public Dictionary<string, int> ByKey { get; set; } = [];
    public Dictionary<string, Line> LinesByKey { get; set; } = [];
}
