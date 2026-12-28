// Ids that are made of numbers from mt_hilo.

using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Weasel.Core.Sequences;

public class Receipt
{
    public int Id { get; set; }
}

public class GiftCard
{
    public string Id { get; set; } = "";
}

public static class Numbers
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Advanced.HiloSequenceDefaults.MaxLo = 3;
        opts.Schema.For<Receipt>().HiloSettings(new HiloSettings { MaxLo = 5, SequenceName = "Paper" });
        opts.Schema.For<GiftCard>().UseIdentityKey().DocumentAlias("gift");
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session)
    {
        var receipts = Enumerable.Range(0, 7).Select(_ => new Receipt()).ToArray();
        var vouchers = Enumerable.Range(0, 4).Select(_ => new GiftCard()).ToArray();
        session.Store(receipts);
        session.Store(vouchers);
        await session.SaveChangesAsync();
        return new JsonObject
        {
            ["receipts"] = new JsonArray(receipts.Select(x => (JsonNode)x.Id).ToArray()),
            ["vouchers"] = new JsonArray(vouchers.Select(x => (JsonNode)x.Id).ToArray()),
        };
    }
}
