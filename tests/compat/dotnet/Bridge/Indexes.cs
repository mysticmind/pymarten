// All kinds of indexes, and the searches that use them.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.Schema;
using Marten.Schema.Indexing.FullText;
using Marten.Schema.Indexing.Unique;
using Weasel.Postgresql.Tables;

public static class Indexes
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Advanced.UseNGramSearchWithUnaccent = request.Number == 1;
        opts.Schema.For<Flyer>().FillFactor(90).StorageParameter("autovacuum_vacuum_scale_factor", 0.01);
        opts.Schema.For<Pamphlet>().MultiTenanted().SoftDeletedWithIndex()
            .Duplicate(x => x.Shelf)
            .Duplicate(x => x.Editor!, configure: x => x.SortOrder = SortOrder.Desc)
            .Index(x => x.Title, x => x.Casing = ComputedIndex.Casings.Lower)
            .Index(x => x.Pages, x =>
            {
                x.SortOrder = SortOrder.Desc;
                x.NullsSortOrder = NullsSortOrder.Last;
                x.Predicate = "(data ->> 'Pages')::int > 10";
            })
            .Index(x => x.Printer.City, x => x.Method = IndexMethod.hash)
            .Index(x => new { x.Title, x.PrintedOn }, x =>
            {
                x.IsUnique = true;
                x.TenancyScope = TenancyScope.PerTenant;
                x.NullsNotDistinct = true;
                x.IncludeColumns = ["shelf"];
            })
            .Index(x => x.Body, x => { x.Collation = "C"; x.Name = "body_in_order"; x.FillFactor = 80; })
            .IndexLastModified()
            .IndexCreatedAt()
            .IndexTenantId()
            .GinIndexJsonData()
            .GinIndexJsonDataMember(x => x.Chapters)
            .GinIndexJsonDataMember(x => x.Printer.Branches)
            .FullTextIndex(x => x.Title, x => x.Body)
            .FullTextIndex("italian", x => x.Shelf)
            .WeightedFullTextIndex(x => x
                .Weighted(p => p.Title, TextSearchWeight.A)
                .Weighted(p => p.Body, TextSearchWeight.C), "simple", "weighted")
            .NgramIndex(x => x.Title)
            .NgramIndex(x => x.Printer.City);
        opts.Schema.For<Pamphlet>().NgramIndex(x => x.Shelf);
        opts.Schema.For<Flyer>().FullTextIndex();
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var tenant = session.ForTenant("acme");
        var term = request.Start ?? "";
        return JsonSerializer.SerializeToNode(new
        {
            web = await tenant.Query<Pamphlet>().Where(x => x.WebStyleSearch(term, "simple"))
                .OrderByTextRank(term, TextSearchFunction.WebStyle, "simple").Select(x => x.Id).ToListAsync(),
            plain = await tenant.Query<Pamphlet>().Where(x => x.PlainTextSearch(term))
                .OrderBy(x => x.Id).Select(x => x.Id).ToListAsync(),
            phrase = await tenant.Query<Pamphlet>().Where(x => x.PhraseSearch(term))
                .OrderBy(x => x.Id).Select(x => x.Id).ToListAsync(),
            prefix = await tenant.Query<Pamphlet>().Where(x => x.PrefixSearch(term))
                .OrderBy(x => x.Id).Select(x => x.Id).ToListAsync(),
            ngram = await tenant.Query<Pamphlet>().Where(x => x.Title.NgramSearch(term))
                .OrderBy(x => x.Id).Select(x => x.Id).ToListAsync(),
            ranked = await tenant.Query<Pamphlet>().Where(x => x.Title.NgramSearch(term))
                .OrderByNgramRank(x => x.Title, term).Select(x => x.Id).ToListAsync(),
            whole = await session.Query<Flyer>().Where(x => x.PlainTextSearch(term))
                .OrderBy(x => x.Id).Select(x => x.Id).ToListAsync()
        })!;
    }
}

public class Pamphlet
{
    public string Id { get; set; } = "";
    public string Title { get; set; } = "";
    public string Body { get; set; } = "";
    public string Shelf { get; set; } = "";
    public string? Editor { get; set; }
    public int Pages { get; set; }
    public DateOnly PrintedOn { get; set; }
    public Printer Printer { get; set; } = new();
    public List<Chapter> Chapters { get; set; } = [];
}

public class Printer
{
    public string City { get; set; } = "";
    public List<string> Branches { get; set; } = [];
}

public class Chapter
{
    public string Name { get; set; } = "";
}

public class Flyer
{
    public string Id { get; set; } = "";
    public string Text { get; set; } = "";
    public List<string> Tags { get; set; } = [];
}
