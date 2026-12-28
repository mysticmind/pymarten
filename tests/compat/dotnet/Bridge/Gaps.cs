// Conditions on lists whose items leave out some values.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.Linq;

public class BasinItem
{
    public string? Name { get; set; }
    public int? Rank { get; set; }
    public bool Fragile { get; set; }
}

public class Basin
{
    public int Id { get; set; }
    public string? Label { get; set; }
    public List<BasinItem> Items { get; set; } = new();
    public List<string> Words { get; set; } = new();
}

public static class Gaps
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.None;
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session)
    {
        var answers = new JsonObject();

        async Task Ask(string name, Func<IQueryable<Basin>, IQueryable<Basin>> conditions)
        {
            try
            {
                var query = (IMartenQueryable<Basin>)conditions(session.Query<Basin>());
                var found = await Marten.QueryableExtensions.ToListAsync(query.OrderBy(x => x.Id));
                answers[name] = JsonSerializer.SerializeToNode(found.Select(x => x.Id));
            }
            catch (Exception e)
            {
                answers[name] = e.GetType().Name;
            }
        }

        await Ask("label ne", q => q.Where(x => x.Label != "a"));
        await Ask("label not startswith", q => q.Where(x => !x.Label!.StartsWith("a")));
        await Ask("label not eq", q => q.Where(x => !(x.Label == "a")));
        await Ask("any ne", q => q.Where(x => x.Items.Any(i => i.Name != "a")));
        await Ask("any not eq", q => q.Where(x => x.Items.Any(i => !(i.Name == "a"))));
        await Ask("any rank ne", q => q.Where(x => x.Items.Any(i => i.Rank != 1)));
        await Ask("any rank gt", q => q.Where(x => x.Items.Any(i => i.Rank > 1)));
        await Ask("any rank not gt", q => q.Where(x => x.Items.Any(i => !(i.Rank > 1))));
        await Ask("any not startswith", q => q.Where(x => x.Items.Any(i => !i.Name!.StartsWith("a"))));
        await Ask("any not contains", q => q.Where(x => x.Items.Any(i => !i.Name!.Contains("a"))));
        await Ask("any not endswith", q => q.Where(x => x.Items.Any(i => !i.Name!.EndsWith("a"))));
        await Ask("any null", q => q.Where(x => x.Items.Any(i => i.Name == null)));
        await Ask("any not null", q => q.Where(x => x.Items.Any(i => i.Name != null)));
        await Ask("any not fragile", q => q.Where(x => x.Items.Any(i => !i.Fragile)));
        await Ask("any fragile ne", q => q.Where(x => x.Items.Any(i => i.Fragile != true)));
        await Ask("any both", q => q.Where(x => x.Items.Any(i => i.Name != "a" && i.Rank == 1)));
        await Ask("any either", q => q.Where(x => x.Items.Any(i => i.Name != "a" || i.Rank == 5)));
        await Ask("all ne", q => q.Where(x => x.Items.All(i => i.Name != "a")));
        await Ask("all eq", q => q.Where(x => x.Items.All(i => i.Name == "a")));
        await Ask("all rank gt", q => q.Where(x => x.Items.All(i => i.Rank > 0)));
        await Ask("all null", q => q.Where(x => x.Items.All(i => i.Name == null)));
        await Ask("count ne", q => q.Where(x => x.Items.Count(i => i.Name != "a") == 1));
        await Ask("count eq", q => q.Where(x => x.Items.Count(i => i.Name == "a") == 1));
        await Ask("words ne", q => q.Where(x => x.Words.Any(w => w != "a")));
        await Ask("words all ne", q => q.Where(x => x.Words.All(w => w != "a")));
        await Ask("not any eq", q => q.Where(x => !x.Items.Any(i => i.Name == "a")));
        await Ask("not any ne", q => q.Where(x => !x.Items.Any(i => i.Name != "a")));
        return answers;
    }
}
