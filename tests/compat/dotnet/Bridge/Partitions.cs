// One document type whose table is split in many ways, to compare the tables, and to share documents.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Schema;
using Marten.Schema.Indexing.Unique;
using Marten.Storage;
using Weasel.Core;
using Weasel.Core.Partitioning;
using Weasel.Postgresql.Tables.Partitioning;

public static class Partitions
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        var consignment = opts.Schema.For<Consignment>();
        bool Has(string setting) => request.Setup!.Contains(setting);

        if (Has("deleted")) consignment.SoftDeletedWithPartitioning();
        if (Has("young")) consignment.PartitionOn(x => x.Age, x => x.ByRange().AddRange("young", 0, 20).AddRange("Older", 20, 70));
        if (Has("old")) consignment.PartitionOn(x => x.Age, x => x.ByRange().AddRange("young", 0, 20).AddRange("Older", 20, 40).AddRange("old", 40, 90));
        if (Has("months"))
            consignment.PartitionOn(x => x.SentAt, x => x.ByRange().AddRange("m1", Month(1), Month(2)).AddRange("m2", Month(2), Month(3)));
        if (Has("days")) consignment.PartitionOn(x => x.Day, x => x.ByRange().AddRange("d1", new DateOnly(2026, 1, 1), new DateOnly(2026, 2, 1)));
        if (Has("list")) consignment.PartitionOn(x => x.City, x => x.ByList().AddPartition("Pune", "it's Pune").AddPartition("south", "Chennai", "Kochi"));
        if (Has("hash")) consignment.PartitionOn(x => x.City, x => x.ByHash("one", "two"));
        if (Has("id")) consignment.PartitionOn(x => x.Id, x => x.ByHash("one", "two", "three"));
        if (Has("external")) consignment.PartitionOn(x => x.Age, x => x.ByExternallyManagedRangePartitions());
        if (Has("rolling")) consignment.PartitionOn(x => x.SentAt, x => x.ByRollingRange(PartitionPeriod.Week, 2, 1));
        if (Has("tenants")) opts.Policies.AllDocumentsAreMultiTenanted();
        if (Has("tenant_list")) opts.Policies.AllDocumentsAreMultiTenantedWithPartitioning(x => x.ByList().AddPartition("acme", "acme"));
        if (Has("tenant_hash")) opts.Policies.AllDocumentsAreMultiTenantedWithPartitioning(x => x.ByHash("one", "two"));
        if (Has("managed"))
        {
            opts.Policies.AllDocumentsAreMultiTenanted();
            opts.Policies.PartitionMultiTenantedDocumentsUsingMartenManagement($"{request.Schema}_t");
        }

        if (Has("optimistic")) consignment.UseOptimisticConcurrency(true);
        if (Has("revisions")) consignment.UseNumericRevisions(true);
        if (Has("unique")) consignment.UniqueIndex(UniqueIndexType.Computed, x => x.Label);
        if (Has("sender"))
        {
            consignment.ForeignKey<Sender>(x => x.SenderId);
            if (Has("deleted")) opts.Schema.For<Sender>().SoftDeletedWithPartitioning();
        }
    }

    public static async Task<JsonNode> HandleAsync(DocumentStore store, IDocumentSession session, Request request)
    {
        var id = Guid.TryParse(request.Stream, out var given) ? given : Guid.Empty;
        switch (request.Start)
        {
            case "create":
                await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
                break;
            case "assert":
                await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
                break;
            case "add":
                // Such as "acme=warm,globex=warm"
                await store.Advanced.AddMartenManagedTenantsAsync(CancellationToken.None,
                    request.Taken!.Split(',').ToDictionary(x => x.Split('=')[0], x => x.Split('=')[1]));
                break;
            case "remove":
                await store.Advanced.RemoveMartenManagedTenantsAsync(request.Taken!.Split(','), CancellationToken.None);
                break;
            case "erase":
                await store.Advanced.DeleteAllTenantDataAsync(request.Taken!, CancellationToken.None);
                break;
            case "store":
                session.Store(new Consignment
                {
                    Id = id, Age = request.Number, Label = $"net {request.Number}", City = "Kochi", SentAt = Month(1), Day = new DateOnly(2026, 1, 5)
                });
                break;
            case "change":
                var consignment = await session.LoadAsync<Consignment>(id);
                consignment!.Age = request.Number;
                consignment.Label = $"net {request.Number}";
                session.Store(consignment);
                break;
            case "delete":
                session.Delete<Consignment>(id);
                break;
        }

        await session.SaveChangesAsync();
        if (request.Start is "create" or "assert" or "add" or "remove" or "erase") return new JsonObject();
        return JsonSerializer.SerializeToNode(new
        {
            loaded = id == Guid.Empty ? null : (await session.LoadAsync<Consignment>(id))?.Label,
            found = await session.Query<Consignment>().OrderBy(x => x.Label).Select(x => x.Label).ToListAsync()
        })!;
    }

    private static DateTimeOffset Month(int month) => new(2026, month, 1, 0, 0, 0, TimeSpan.Zero);
}

public class Consignment
{
    public Guid Id { get; set; }
    public int Age { get; set; }
    public string Label { get; set; } = "";
    public string City { get; set; } = "";
    public DateTimeOffset SentAt { get; set; }
    public DateOnly Day { get; set; }
    public Guid? SenderId { get; set; }
}

public class Sender
{
    public Guid Id { get; set; }
}
