// Projections that PyMarten has too: a flat table, and a composite of several stages.

using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Aggregation;
using Marten.Events.Projections;
using Marten.Events.Projections.Flattened;

public class Shipments: FlatTableProjection
{
    public Shipments(bool stringIds): base("shipments", SchemaNameSource.EventSchema)
    {
        Name = "Shipments";
        if (stringIds) Table.AddColumn<string>("id").AsPrimaryKey();
        else Table.AddColumn<Guid>("id").AsPrimaryKey();

        // .NET cannot derive the type of a column for an enum.
        Table.AddColumn<int>("priority");

        Project<OrderPlaced>(map =>
        {
            map.Map(x => x.CustomerId);
            map.Map(x => x.Total);
            map.Map(x => x.Priority);
            map.Map(x => x.PlacedAt);
            map.Map(x => x.Note);
            map.Map(x => x.ShipTo!.City);
            map.Decrement(x => x.Total, "balance");
            map.Increment("revision");
            map.Decrement("countdown");
            map.SetValue("carrier", "open");
        });
        Project<OrderShipped>(map =>
        {
            map.Map(x => x.Carrier);
            map.Increment("revision");
            map.Decrement("countdown");
        });
        Delete<OrderCancelled>();
    }
}

public record OrderCancelled(string Reason);

public partial class Bundle
{
    public Guid Id { get; set; }
    public int Version { get; set; }
    public decimal Total { get; set; }
    public string? Carrier { get; set; }
    public void Apply(OrderPlaced e) => Total += e.Total;
    public void Apply(OrderShipped e) => Carrier = e.Carrier;
    public bool ShouldDelete(OrderCancelled e) => true;
}

public class Digest
{
    public string Id { get; set; } = "";
    public int Version { get; set; }
    public List<string> Log { get; set; } = [];
}

public partial class DigestProjection: MultiStreamProjection<Digest, string>
{
    public DigestProjection()
    {
        Identity<OrderShipped>(_ => "all");
        Identity<OrderCancelled>(_ => "all");
        Identity<Updated<Bundle>>(_ => "all");
        Identity<ProjectionDeleted<Bundle, Guid>>(_ => "all");
    }

    public void Apply(IEvent<OrderShipped> e, Digest digest) => digest.Log.Add($"shipped {e.Data.Carrier} {e.Sequence}");
    public void Apply(IEvent<OrderCancelled> e, Digest digest) => digest.Log.Add($"cancelled {e.Sequence}");

    public void Apply(IEvent<Updated<Bundle>> e, Digest digest) =>
        digest.Log.Add($"updated {e.Data.Entity.Total} {e.Data.Entity.Carrier} v{e.Data.Entity.Version} "
            + $"seq={e.Sequence} ver={e.Version} stream={e.StreamId != Guid.Empty} tenant={e.TenantId}");

    public void Apply(IEvent<ProjectionDeleted<Bundle, Guid>> e, Digest digest) =>
        digest.Log.Add($"deleted seq={e.Sequence} ver={e.Version} stream={e.StreamId != Guid.Empty} tenant={e.TenantId}");
}
