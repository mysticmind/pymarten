// The document types that the Python tests exchange with .NET Marten.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Linq.SoftDeletes;

public static class Documents
{
    public static void Configure(StoreOptions opts, Request request)
    {
        if (request.Tenant is not null) opts.Policies.AllDocumentsAreMultiTenanted();
        opts.Schema.For<Parcel>()
            .SoftDeleted()
            .UseOptimisticConcurrency(true)
            .Index(x => x.Name)
            .Index(x => x.PlacedAt)
            .Index(x => x.ShipTo!.Street!)
            .Index(x => new { x.Count, x.CustomerId })
            .UniqueIndex(x => x.Reference)
            .Duplicate(x => x.ShipTo!.City)
            .Duplicate(x => x.Priority)
            .Duplicate(x => x.Total)
            .Duplicate(x => x.CustomerId)
            .GinIndexJsonData()
            .Metadata(m =>
            {
                m.CreatedAt.Enabled = true;
                m.CorrelationId.Enabled = true;
                m.CausationId.Enabled = true;
                m.LastModifiedBy.Enabled = true;
                m.Headers.Enabled = true;
            });
        opts.Schema.For<Invoice>();
        opts.Schema.For<Meter>();
        opts.Schema.For<Note>();
        opts.Schema.For<Tally>().UseNumericRevisions(true);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var id = Guid.TryParse(request.Stream, out var parsed) ? parsed : Guid.Empty;
        switch (request.Command)
        {
            case "store_parcel":
                session.CorrelationId = "from .NET";
                session.Store(new Parcel
                {
                    Id = id, Name = "நன்றி", Reference = request.Stream!, Count = 3, Total = 12345678901234567.89m,
                    Priority = Priority.SameDay, Window = new TimeSpan(1, 2, 0, 0),
                    PlacedAt = new DateTimeOffset(2026, 12, 27, 2, 50, 29, TimeSpan.Zero),
                    ShipTo = new Destination { City = "Chennai", Floor = 4 }, Tags = ["a", "b"], Secret = "keep me"
                });
                await session.SaveChangesAsync();
                return new JsonObject();

            case "change_parcel":
                var parcel = await session.LoadAsync<Parcel>(id);
                parcel!.Count++;
                session.Store(parcel);
                await session.SaveChangesAsync();
                return new JsonObject();

            case "read_parcel":
                var since = new DateTimeOffset(2026, 12, 27, 0, 0, 0, TimeSpan.Zero);
                return JsonSerializer.SerializeToNode(new
                {
                    parcel = await session.LoadAsync<Parcel>(id),
                    found = await session.Query<Parcel>().CountAsync(x =>
                        x.Id == id && x.ShipTo!.City == "Chennai" && x.Priority == Priority.SameDay &&
                        x.PlacedAt > since && x.Tags.Contains("a") && x.Total > 1),
                    deleted = await session.Query<Parcel>().Where(x => x.IsDeleted() && x.Id == id).CountAsync()
                })!;

            case "store_invoice":
                var invoice = new Invoice { Customer = ".NET" };
                session.Store(invoice);
                session.Store(new Meter());
                await session.SaveChangesAsync();
                return JsonSerializer.SerializeToNode(invoice)!;

            case "revise_invoice":
                var loaded = await session.LoadAsync<Invoice>(request.Number);
                loaded!.Version++;
                session.Store(loaded);
                await session.SaveChangesAsync();
                return JsonSerializer.SerializeToNode(loaded)!;

            default:
                throw new ArgumentException($"Unknown command {request.Command}");
        }
    }
}

public class Destination
{
    public string City { get; set; } = "";
    public string? Street { get; set; }
    // Python does not know this one.
    public int Floor { get; set; }
}

public class Parcel
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public string Reference { get; set; } = "";
    public int Count { get; set; }
    public decimal Total { get; set; }
    public Guid CustomerId { get; set; }
    public Priority Priority { get; set; }
    public TimeSpan Window { get; set; }
    public DateTimeOffset PlacedAt { get; set; }
    public Destination? ShipTo { get; set; }
    public List<string> Tags { get; set; } = [];
    // Nor this one.
    public string? Secret { get; set; }
}

public class Invoice : IRevisioned
{
    public int Id { get; set; }
    public string Customer { get; set; } = "";
    public int Version { get; set; }
}

public class Meter { public long Id { get; set; } }

public class Note { public string Id { get; set; } = ""; }

public class Tally { public Guid Id { get; set; } }
