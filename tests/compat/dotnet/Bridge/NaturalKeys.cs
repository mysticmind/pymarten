// Streams that are found by natural keys.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Projections;

public record CabinBuilt(VoucherCode Code, int Number, long Serial);
public record CabinRenamed(VoucherCode Code);
public record CabinClosed;

public partial class Cabin
{
    public Guid Id { get; set; }

    [NaturalKey]
    public VoucherCode? Code { get; set; }

    [NaturalKeySource]
    public void Apply(CabinBuilt e) => Code = e.Code;

    [NaturalKeySource]
    public void Apply(CabinRenamed e) => Code = e.Code;

    [NaturalKeySource]
    public static VoucherCode? CodeAfter(CabinClosed e) => null;

    public void Apply(CabinClosed e) => Code = null;
}

public partial class KeyedCabin
{
    public string Id { get; set; } = "";

    [NaturalKey]
    public VoucherCode? Code { get; set; }

    [NaturalKeySource]
    public void Apply(CabinBuilt e) => Code = e.Code;

    [NaturalKeySource]
    public void Apply(CabinRenamed e) => Code = e.Code;

    [NaturalKeySource]
    public static VoucherCode? CodeAfter(CabinClosed e) => null;

    public void Apply(CabinClosed e) => Code = null;
}

public partial class CabinNumber
{
    public Guid Id { get; set; }

    [NaturalKey]
    public int Number { get; set; }

    [NaturalKeySource]
    public void Apply(CabinBuilt e) => Number = e.Number;
}

public partial class CabinSerial
{
    public Guid Id { get; set; }

    [NaturalKey]
    public long Serial { get; set; }

    [NaturalKeySource]
    public void Apply(CabinBuilt e) => Serial = e.Serial;
}

public static class NaturalKeys
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Events.UseArchivedStreamPartitioning = request.Setup?.Contains("partitions") == true;
        opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
        opts.Events.AddEventType<CabinBuilt>();
        opts.Events.AddEventType<CabinRenamed>();
        opts.Events.AddEventType<CabinClosed>();
        if (request.StringIds)
        {
            opts.Projections.Snapshot<KeyedCabin>(SnapshotLifecycle.Inline);
            return;
        }

        opts.Projections.Snapshot<Cabin>(SnapshotLifecycle.Inline);
        opts.Projections.Snapshot<CabinNumber>(SnapshotLifecycle.Inline);
        opts.Projections.Snapshot<CabinSerial>(SnapshotLifecycle.Inline);
    }

    // Start says what to do with the stream, and Taken is the code.
    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        var code = new VoucherCode(request.Taken!);
        object? e = request.Start switch
        {
            "build" => new CabinBuilt(code, request.Number, 1L << 40 | (long)request.Number),
            "rename" => new CabinRenamed(code),
            "close" => new CabinClosed(),
            _ => null
        };
        if (e is not null)
        {
            if (request.StringIds) session.Events.Append(request.Stream!, e);
            else session.Events.Append(Guid.Parse(request.Stream!), e);
            await session.SaveChangesAsync();
        }

        if (request.StringIds)
        {
            var keyed = await session.Events.FetchLatest<KeyedCabin, VoucherCode>(code);
            return JsonSerializer.SerializeToNode(new { by_code = keyed?.Id })!;
        }

        return JsonSerializer.SerializeToNode(new
        {
            by_code = (await session.Events.FetchLatest<Cabin, VoucherCode>(code))?.Id,
            by_number = (await session.Events.FetchLatest<CabinNumber, int>(request.Number))?.Id,
            by_serial = (await session.Events.FetchLatest<CabinSerial, long>(1L << 40 | (long)request.Number))?.Id
        })!;
    }
}
