// One document type and an event store, configured in many ways, to compare how both sides change a schema.

using JasperFx.Events;
using JasperFx.MultiTenancy;
using Marten;

public static class Migrations
{
    public static void Configure(StoreOptions opts, Request request)
    {
        bool Has(string setting) => request.Setup!.Contains(setting);

        opts.DatabaseSchemaName = request.Schema!;
        opts.Events.StreamIdentity = Has("string_streams") ? StreamIdentity.AsString : StreamIdentity.AsGuid;
        opts.Events.TenancyStyle = Has("tenants") ? TenancyStyle.Conjoined : TenancyStyle.Single;
        if (Has("event_metadata")) opts.Events.MetadataConfig.EnableAll();
        if (Has("only_events")) return;

        if (Has("tenants")) opts.Policies.AllDocumentsAreMultiTenanted();
        var crate = opts.Schema.For<Crate>();
        if (Has("soft_deleted")) crate.SoftDeleted();
        if (Has("optimistic")) crate.UseOptimisticConcurrency(true);
        if (Has("revisions")) crate.UseNumericRevisions(true);
        if (Has("gin")) crate.GinIndexJsonData();
        if (Has("indexes")) crate.Index(x => x.Label).Index(x => x.CheckedAt);
        if (Has("unique")) crate.UniqueIndex(x => x.Name);
        if (Has("renamed_index")) crate.Index(x => x.Name, index => index.Name = "crate_index");
        if (Has("changed_index")) crate.Index(x => x.Weight, index => index.Name = "crate_index");
        if (Has("duplicated"))
        {
            crate.Duplicate(x => x.Name).Duplicate(x => x.Weight).Duplicate(x => x.PackedAt).Duplicate(x => x.Priority)
                .Duplicate(x => x.OwnerId).Duplicate(x => x.Sealed).Duplicate(x => x.To!.City);
        }

        if (Has("metadata"))
        {
            crate.Metadata(m =>
            {
                m.CreatedAt.Enabled = true;
                m.CorrelationId.Enabled = true;
                m.CausationId.Enabled = true;
                m.LastModifiedBy.Enabled = true;
                m.Headers.Enabled = true;
            });
        }

        if (Has("numbered")) opts.Schema.For<Invoice>();
    }

    public static async Task FillAsync(DocumentStore store, Request request)
    {
        var tenants = request.Setup!.Contains("tenants") ? new[] { "acme", "globex" } : [null];
        foreach (var tenant in tenants)
        {
            await using var session = tenant is null ? store.LightweightSession() : store.LightweightSession(tenant);
            var n = tenant == "globex" ? 10 : 0;
            if (!request.Setup!.Contains("only_events"))
            {
                session.Store(
                    new Crate
                    {
                        Id = Id(n + 1), Name = "it's 100%", Weight = 12.50m, Priority = Priority.Express, Sealed = true,
                        PackedAt = new DateTimeOffset(2026, 12, 27, 8, 20, 0, TimeSpan.Zero), OwnerId = Id(9),
                        To = new Destination { City = "Chennai" }
                    },
                    new Crate { Id = Id(n + 2), Name = "empty" });
            }

            if (request.Setup!.Contains("string_streams"))
                session.Events.StartStream($"order-{n}", new OrderShipped("DHL"), new OrderShipped("FedEx"));
            else session.Events.StartStream(Id(n + 3), new OrderShipped("DHL"), new OrderShipped("FedEx"));
            await session.SaveChangesAsync();
        }
    }

    private static Guid Id(int n) => new(n, 0, 0, new byte[8]);
}

public class Crate
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public string Label { get; set; } = "";
    public DateTimeOffset CheckedAt { get; set; }
    public decimal Weight { get; set; }
    public Priority Priority { get; set; }
    public bool Sealed { get; set; }
    public DateTimeOffset PackedAt { get; set; }
    public Guid? OwnerId { get; set; }
    public Destination? To { get; set; }
}
