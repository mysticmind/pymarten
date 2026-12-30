// Lets the Python tests drive .NET Marten. Reads one JSON request per line, and answers each with one line of JSON.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Events.Projections;
using Marten.Exceptions;
using Marten.Storage;
using Marten.Subscriptions;
using Npgsql;

// Marten logs to the console, so keep the answers apart.
var answers = Console.Out;
Console.SetOut(Console.Error);

while (await Console.In.ReadLineAsync() is { } line)
{
    JsonNode response;
    try
    {
        response = await Bridge.HandleAsync(JsonSerializer.Deserialize<Request>(line, JsonSerializerOptions.Web)!);
    }
    catch (Exception e)
    {
        response = new JsonObject { ["error"] = e.GetType().Name, ["message"] = e.Message };
    }

    await answers.WriteLineAsync(response.ToJsonString());
    await answers.FlushAsync();
}

public static class Bridge
{
    private static readonly HashSet<string> Prepared = [];

    // Comparing the whole schema takes longer than most requests, so do it once for each database and configuration.
    public static async Task PrepareAsync(DocumentStore store, Request request)
    {
        if (Prepared.Contains(KeyOf(request))) return;
        await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
        // Flat tables only work in a store that has done this itself.
        if (request.Start != "table") Prepared.Add(KeyOf(request));
    }

    private static string KeyOf(Request request) =>
        $"{request.Connection} {request.Command} {request.Tenant is null} {request.Inline} {request.Number}"
        + $" {string.Join(',', request.Setup ?? [])}";

    public static async Task<JsonNode> HandleAsync(Request request)
    {
        if (request.Command == "tags") return await Tags.HandleAsync(request);
        if (request.Command == "progress") return await Progress.HandleAsync(request);
        var recorder = new Recorder();
        var outbox = new Outbox();
        var log = new List<object?[]>();
        await using var store = DocumentStore.For(opts =>
        {
            opts.Connection(request.Connection);
            // The tests load the exported schema, so .NET must accept it as it is.
            opts.AutoCreateSchemaObjects = AutoCreate.None;
            opts.DisableNpgsqlLogging = true;
            opts.Projections.SlowPollingTime = opts.Projections.FastPollingTime = TimeSpan.FromMilliseconds(50);
            opts.Events.StreamIdentity = request.StringIds ? StreamIdentity.AsString : StreamIdentity.AsGuid;
            opts.Events.TenancyStyle = request.Tenant is null ? TenancyStyle.Single : TenancyStyle.Conjoined;
            opts.Events.AddEventType<OrderPlaced>();
            opts.Events.AddEventType<OrderShipped>();
            if (request.Command == "side_effects") Effects.Configure(opts, request, outbox);
            else if (request.Command == "listen") Listening.Configure(opts, request, log);
            else if (request.Command == "compact") Compacting.Configure(opts, request);
            else if (request.Command == "binary") BinaryEvents.Configure(opts);
            else if (request.Command == "binary_documents") BinaryDocuments.Configure(opts, request);
            else if (request.Command == "shapes") Shapes.Configure(opts, request);
            else if (request.Command == "enums") Enums.Configure(opts, request);
            else if (request.Command == "gaps") Gaps.Configure(opts, request);
            else if (request.Command == "racks") Racks.Configure(opts, request);
            else if (request.Command == "natural_keys") NaturalKeys.Configure(opts, request);
            else if (request.Command == "patch") Patches.Configure(opts, request);
            else if (request.Command == "typed_ids") TypedIds.Configure(opts, request);
            else if (request.Command == "foreign_keys") ForeignKeys.Configure(opts, request);
            else if (request.Command == "partitions") Partitions.Configure(opts, request);
            else if (request.Command == "tenant_events") TenantEvents.Configure(opts, request);
            else if (request.Command == "metadata") MappedMetadata.Configure(opts, request);
            else if (request.Command == "indexes") Indexes.Configure(opts, request);
            else if (request.Command == "times") Times.Configure(opts, request);
            else if (request.Command == "event_options") EventOptions.Configure(opts, request);
            else if (request.Command == "policies") Policies.Configure(opts, request);
            else if (request.Command == "event_names") EventNames.Configure(opts, request);
            else if (request.Command == "numbers") Numbers.Configure(opts, request);
            else if (request.Command == "maps") Maps.Configure(opts, request);
            else if (request.Command == "vectors") Vectors.Configure(opts, request);
            else if (request.Command == "vector-projection") Vectors.ConfigureProjection(opts, request);
            else if (request.Command == "fleets") Fleets.Configure(opts, request);
            else if (request.Command == "ranges") Ranges.Configure(opts, request);
            else if (request.Command == "telemetry") Telemetry.Configure(opts, request);
            else if (request.Command == "across_tenants") AcrossTenants.Configure(opts, request);
            else if (request.Command == "databases") Databases.Configure(opts, request);
            else if (request.Command == "shards") Shards.Configure(opts, request);
            else if (request.Command == "definitions") Definitions.Configure(opts, request);
            else if (request.Setup is not null) Migrations.Configure(opts, request);
            else if (request.Schema is not null)
            {
                opts.DatabaseSchemaName = request.Schema;
                Documents.Configure(opts, request);
            }

            if (request.Inline && request.Command is not ("archive" or "side_effects" or "listen" or "shards"))
            {
                opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
                opts.Projections.Add(new CarrierProjection(), ProjectionLifecycle.Inline);
                opts.Projections.Add(new ShipmentProjection(), ProjectionLifecycle.Inline);
                if (request.StringIds) opts.Projections.Snapshot<KeyedInvoiceTotal>(SnapshotLifecycle.Inline);
                else opts.Projections.Snapshot<InvoiceTotal>(SnapshotLifecycle.Inline);
            }

            if (request.Command == "project")
            {
                opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
                opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
                opts.Projections.Add(new CarrierProjection(), ProjectionLifecycle.Async);
                opts.Projections.Add(new ShipmentProjection(), ProjectionLifecycle.Async);
                if (request.StringIds) opts.Projections.Snapshot<KeyedOrder>(SnapshotLifecycle.Async);
                else opts.Projections.Snapshot<Order>(SnapshotLifecycle.Async);
                // Never skip a gap, so that one the tests did not expect stops the daemon.
                opts.Projections.StaleSequenceThreshold = TimeSpan.FromHours(1);
            }

            if (request.Command == "routes")
            {
                opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
                opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
                if (request.StringIds) opts.Projections.Snapshot<KeyedRoute>(SnapshotLifecycle.Async);
                else opts.Projections.Snapshot<Route>(SnapshotLifecycle.Async);
            }

            if (request.Command == "archive")
            {
                opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
                opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
                var lifecycle = request.Inline ? SnapshotLifecycle.Inline : SnapshotLifecycle.Async;
                if (request.StringIds) opts.Projections.Snapshot<KeyedRoute>(lifecycle);
                else opts.Projections.Snapshot<Route>(lifecycle);
            }

            if (request.Command == "views")
            {
                opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
                opts.Events.AddEventType<OrderCancelled>();
                opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
                if (request.Start == "table")
                {
                    var lifecycle = request.Number == 0 ? ProjectionLifecycle.Async : ProjectionLifecycle.Inline;
                    opts.Projections.Add(new Shipments(request.StringIds), lifecycle);
                }
                else
                {
                    opts.Projections.CompositeProjectionFor("Fulfilment", composite =>
                    {
                        composite.Version = (uint)Math.Max(request.Number, 1);
                        composite.Snapshot<Bundle>();
                        composite.Add(new DigestProjection(), 2);
                    });
                }
            }

            if (request.Command == "subscribe")
            {
                recorder.Version = (uint)Math.Max(request.Number, 1);
                if (request.Start == "present") recorder.Options.SubscribeFromPresent();
                if (request.Start == "first_run") recorder.Options.SubscribeFromFirstRun();
                if (request.Start == "after_inline") recorder.Options.SubscribeAsInlineToAsync();
                if (request.Start == "prior_version") recorder.Options.SubscribeFromPriorVersionMark("history");
                if (long.TryParse(request.Start, out var sequence)) recorder.Options.SubscribeFromSequence(sequence);
                opts.Projections.Subscribe(recorder);
            }

            if (Prepared.Contains(KeyOf(request))) opts.AutoCreateSchemaObjects = AutoCreate.None;
        });
        if (request.Command == "databases") return await Databases.HandleAsync(store, request);
        if (request.Command == "shards") return await Shards.HandleAsync(store, request);
        if (request.Command == "definitions") return await Definitions.HandleAsync(store, request);

        await using var session = request.Tenant is null
            ? store.LightweightSession()
            : store.LightweightSession(request.Tenant);

        switch (request.Command)
        {
            case "migrate":
                await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync(Enum.Parse<AutoCreate>(request.Start!));
                break;

            case "fill":
                await Migrations.FillAsync(store, request);
                break;

            case "assert_schema":
                await store.Storage.Database.AssertDatabaseMatchesConfigurationAsync();
                break;

            case "append":
                Append(session, request);
                await session.SaveChangesAsync();
                break;

            case "append_and_fail":
                // The append draws sequence numbers, then starting a stream that exists fails the save.
                Append(session, request);
                if (request.StringIds) session.Events.StartStream(request.Taken!, new OrderShipped("late"));
                else session.Events.StartStream(Guid.Parse(request.Taken!), new OrderShipped("late"));
                try
                {
                    await session.SaveChangesAsync();
                }
                catch
                {
                    // Marten 10.7.0 loses tombstones if the store closes at once (GH-6453, fixed after 10.7.0).
                    await Task.Delay(500);
                    throw;
                }

                break;

            case "append_many":
                return await AppendManyAsync(store, request);

            case "project":
                return await ProjectAsync(store, session, request);

            case "views":
                using (var daemon = await store.BuildProjectionDaemonAsync())
                {
                    await PrepareAsync(store, request);
                    if (request.Events is { Length: > 0 })
                    {
                        Append(session, request);
                        await session.SaveChangesAsync();
                    }

                    if (request.Broken) await daemon.RebuildProjectionAsync("Fulfilment", CancellationToken.None);
                    if (request.TimeoutSeconds == 0) break;
                    await daemon.StartAllAsync();
                    await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
                    await daemon.StopAllAsync();
                }

                break;

            case "archive":
                return await ArchiveAsync(store, session, request);

            case "listen":
                return await Listening.RunAsync(store, session, request, log);

            case "side_effects":
                return await Effects.RunAsync(store, session, request, outbox);

            case "query":
                return await Queries.RunAsync(session, request);

            case "routes":
                return await RoutesAsync(store, request);

            case "across_tenants":
                return await AcrossTenants.HandleAsync(store, session, request);

            case "telemetry":
                return await Telemetry.HandleAsync(store, request);

            case "fleets":
                return await Fleets.HandleAsync(store, request);

            case "ranges":
                return await Ranges.HandleAsync(store, request);

            case "subscribe":
                using (var daemon = await store.BuildProjectionDaemonAsync())
                {
                    await daemon.StartAllAsync();
                    await Task.Delay(TimeSpan.FromSeconds(request.RunSeconds));
                    await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
                    await daemon.StopAllAsync();
                }

                return new JsonObject { ["received"] = JsonSerializer.SerializeToNode(recorder.Received) };

            case "fetch_total":
                object? total = request.StringIds
                    ? (await session.Events.FetchForWriting<KeyedInvoiceTotal>(request.Stream!)).Aggregate
                    : (await session.Events.FetchForWriting<InvoiceTotal>(Guid.Parse(request.Stream!))).Aggregate;
                return new JsonObject { ["total"] = JsonSerializer.SerializeToNode(total) };

            case "read_shipments":
                return JsonSerializer.SerializeToNode(new
                {
                    carrier = await session.LoadAsync<Carrier>(request.Taken!),
                    shipments = await session.Query<Shipment>().Where(x => x.Carrier == request.Taken).CountAsync()
                })!;

            case "lock_id":
                return new JsonObject
                {
                    ["id"] = JasperFx.Events.Daemon.ProjectionLockIds.Compute(
                        request.Schema!, new ShardName(request.Taken!), 4444)
                };

            case "bulk_events":
                await PrepareAsync(store, request);
                return await BulkEvents.RunAsync(store, request);
            case "compact":
                return await Compacting.HandleAsync(session, request);

            case "binary":
                return await BinaryEvents.HandleAsync(session, request);

            case "shapes":
                return await Shapes.HandleAsync(session, request);
            case "enums":
                return await Enums.HandleAsync(store, session, request);

            case "gaps":
                return await Gaps.HandleAsync(session);
            case "racks":
                return await Racks.HandleAsync(store, session);

            case "binary_documents":
                return await BinaryDocuments.HandleAsync(session);

            case "natural_keys":
                return await NaturalKeys.HandleAsync(session, request);

            case "patch":
                return await Patches.HandleAsync(session, request);

            case "vector-projection":
                return await Vectors.ProjectAsync(session, request);

            case "times":
                return await Times.HandleAsync(session, request);

            case "event_options":
                return await EventOptions.HandleAsync(session, request);

            case "count_generic":
                return await EventNames.CountAsync(session);

            case "table_names":
                return EventNames.Tables(store);

            case "event_names":
                return await EventNames.HandleAsync(session, request);

            case "policies":
                return await Policies.HandleAsync(session, request);

            case "numbers":
                return await Numbers.HandleAsync(session);

            case "maps":
                return await Maps.HandleAsync(session);

            case "vectors":
                return await Vectors.HandleAsync(session, request);

            case "indexes":
                return await Indexes.HandleAsync(session, request);

            case "metadata":
                return await MappedMetadata.HandleAsync(session, request);

            case "foreign_keys":
                return await ForeignKeys.HandleAsync(session, request);

            case "partitions":
                return await Partitions.HandleAsync(store, session, request);

            case "tenant_events":
                return await TenantEvents.HandleAsync(store, session, request);

            case "typed_ids":
                return await TypedIds.HandleAsync(session, request);

            case "hierarchy":
                return await Migrations.HierarchyAsync(session, request);

            case "read":
                return await ReadAsync(session, request);

            default:
                return await Documents.HandleAsync(session, request);
        }

        return new JsonObject();
    }

    public static void Append(IDocumentSession session, Request request)
    {
        var events = request.Events!.Select(e => e.Type switch
        {
            "order_placed" => (object)e.Data.Deserialize<OrderPlaced>()!,
            "order_shipped" => e.Data.Deserialize<OrderShipped>()!,
            "archived" => e.Data.Deserialize<Archived>()!,
            "order_cancelled" => e.Data.Deserialize<OrderCancelled>()!,
            _ => throw new ArgumentException($"Unknown event type {e.Type}")
        }).ToArray();

        if (request.StringIds) session.Events.Append(request.Stream!, events);
        else session.Events.Append(Guid.Parse(request.Stream!), events);
    }

    // Many saves at once. Each appends to both streams, in either order.
    private static async Task<JsonNode> AppendManyAsync(DocumentStore store, Request request)
    {
        // The tests hold this lock until both sides are ready.
        await using (var connection = new NpgsqlConnection(request.Connection))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand($"select pg_advisory_lock_shared({request.StartLock})", connection);
            await command.ExecuteNonQueryAsync();
        }

        var saved = await Task.WhenAll(Enumerable.Range(0, request.Workers).Select(async worker =>
        {
            var count = 0;
            for (var i = 0; i < request.SavesPerWorker; i++)
            {
                await using var session = request.Tenant is null
                    ? store.LightweightSession()
                    : store.LightweightSession(request.Tenant);
                string[] streams = (worker + i) % 2 == 0
                    ? [request.Stream!, request.Taken!]
                    : [request.Taken!, request.Stream!];
                foreach (var stream in streams) Append(session, request with { Stream = stream });

                try
                {
                    await session.SaveChangesAsync();
                    count++;
                }
                catch (MartenCommandException e) when (e.InnerException is PostgresException
                {
                    SqlState: PostgresErrorCodes.UniqueViolation, TableName: "mt_streams"
                })
                {
                    // Another save created the stream at the same moment. Marten 10.7.0 does not translate this.
                }
                catch (MartenCommandException e) when (e.InnerException is PostgresException
                {
                    SqlState: PostgresErrorCodes.DeadlockDetected
                })
                {
                    // Two saves created both streams, in opposite order. Rows that do not exist yet cannot be locked.
                }
            }

            return count;
        }));
        // As in append_and_fail: let 10.7.0 finish its tombstones.
        await Task.Delay(500);
        return new JsonObject { ["saved"] = saved.Sum() };
    }

    private static async Task<JsonNode> ProjectAsync(DocumentStore store, IDocumentSession session, Request request)
    {
        await PrepareAsync(store, request);
        using var daemon = await store.BuildProjectionDaemonAsync();
        await daemon.StartAllAsync();
        await Task.Delay(TimeSpan.FromSeconds(request.RunSeconds));
        await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
        await daemon.StopAllAsync();

        var order = request.StringIds
            ? (await session.LoadAsync<KeyedOrder>(request.Stream!))?.Summary
            : (await session.LoadAsync<Order>(Guid.Parse(request.Stream!)))?.Summary;
        return JsonSerializer.SerializeToNode(new { aggregate = order })!;
    }

    // Runs the daemon, and perhaps replays or discards what is parked.
    private static async Task<JsonNode> RoutesAsync(DocumentStore store, Request request)
    {
        CarrierLog.Broken = request.Broken;
        await PrepareAsync(store, request);
        using var daemon = await store.BuildProjectionDaemonAsync();
        await daemon.StartAllAsync();
        await Task.Delay(TimeSpan.FromSeconds(request.RunSeconds));
        await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));

        var name = request.StringIds ? nameof(KeyedRoute) : nameof(Route);
        object id = request.StringIds ? request.Stream! : Guid.Parse(request.Stream!);
        var result = request.Start switch
        {
            "replay" => await daemon.ReplayParkedIdentityAsync(name, request.Tenant, id, CancellationToken.None),
            "discard" => await daemon.DiscardParkedIdentityAsync(name, request.Tenant, id, CancellationToken.None),
            _ => null
        };
        // What went wrong is noted after the answer.
        if (result?.Outcome.ToString() == "FailedAgain") await Task.Delay(500);
        await daemon.StopAllAsync();
        return new JsonObject { ["outcome"] = result?.Outcome.ToString() };
    }

    // Does what `Start` lists: "append", "archive", "unarchive", "tombstone", "save", "daemon", "rebuild", "replay".
    private static async Task<JsonNode> ArchiveAsync(DocumentStore store, IDocumentSession session, Request request)
    {
        CarrierLog.Broken = request.Broken;
        await PrepareAsync(store, request);
        var name = request.StringIds ? nameof(KeyedRoute) : nameof(Route);
        object id = request.StringIds ? request.Stream! : Guid.Parse(request.Stream!);
        string? outcome = null;
        using var daemon = await store.BuildProjectionDaemonAsync();
        foreach (var action in request.Start!.Split(' '))
        {
            switch (action)
            {
                case "append": Append(session, request); break;
                case "archive" when id is Guid guid: session.Events.ArchiveStream(guid); break;
                case "archive": session.Events.ArchiveStream(request.Stream!); break;
                case "unarchive" when id is Guid guid: session.Events.UnArchiveStream(guid); break;
                case "unarchive": session.Events.UnArchiveStream(request.Stream!); break;
                case "tombstone" when id is Guid guid: session.Events.TombstoneStream(guid); break;
                case "tombstone": session.Events.TombstoneStream(request.Stream!); break;
                case "save": await session.SaveChangesAsync(); break;
                case "rebuild": await daemon.RebuildProjectionAsync(name, CancellationToken.None); break;
                case "daemon":
                case "replay":
                    await daemon.StartAllAsync();
                    await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
                    if (action == "replay")
                    {
                        outcome = (await daemon.ReplayParkedIdentityAsync(name, request.Tenant, id, CancellationToken.None))
                            .Outcome.ToString();
                    }

                    await daemon.StopAllAsync();
                    break;
                default: throw new ArgumentException($"Unknown action {action}");
            }
        }

        return new JsonObject { ["outcome"] = outcome };
    }

    private static async Task<JsonNode> ReadAsync(IDocumentSession session, Request request)
    {
        var id = request.StringIds ? Guid.Empty : Guid.Parse(request.Stream!);
        var events = request.StringIds
            ? await session.Events.FetchStreamAsync(request.Stream!)
            : await session.Events.FetchStreamAsync(id);
        var order = request.StringIds
            ? (await session.Events.AggregateStreamAsync<KeyedOrder>(request.Stream!))?.Summary
            : (await session.Events.AggregateStreamAsync<Order>(id))?.Summary;

        return JsonSerializer.SerializeToNode(new
        {
            events = events.Select(e => new
            {
                type = e.EventTypeName, version = e.Version, tenant = e.TenantId, data = e.Data
            }),
            aggregate = order
        })!;
    }
}

public record Request(
    string Command, string Connection, bool StringIds, string? Tenant, string? Stream, string? Taken,
    EventData[]? Events, int Workers, int SavesPerWorker, int StartLock, int TimeoutSeconds, int RunSeconds, string? Schema, string[]? Setup, int Number,
    bool Inline, string? Start, bool Broken);

public record EventData(string Type, JsonElement Data);

public enum Priority { Normal, Express, SameDay }

public record Address(string City);

public record OrderPlaced(
    Guid CustomerId, decimal Total, Priority Priority, TimeSpan? Window, DateTimeOffset PlacedAt, string? Note,
    Address? ShipTo);

public record OrderShipped(string Carrier);

public record OrderSummary(decimal Total, string? Carrier)
{
    public static readonly OrderSummary Empty = new(0, null);
}

public partial class Order
{
    public Guid Id { get; set; }
    public OrderSummary Summary { get; set; } = OrderSummary.Empty;
    public void Apply(OrderPlaced e) => Summary = Summary with { Total = Summary.Total + e.Total };
    public void Apply(OrderShipped e) => Summary = Summary with { Carrier = e.Carrier };
}

public class Carrier
{
    public string Id { get; set; } = "";
    public int Version { get; set; }
    public int Shipments { get; set; }
}

public partial class CarrierProjection : MultiStreamProjection<Carrier, string>
{
    public CarrierProjection() => Identity<OrderShipped>(e => e.Carrier);
    public void Apply(OrderShipped e, Carrier carrier) => carrier.Shipments++;
}

// Notes what it receives. Cannot handle shipments with the carrier "bad".
public class Recorder : SubscriptionBase
{
    public List<long> Received { get; } = [];

    public override async Task<IChangeListener> ProcessEventsAsync(
        EventRange page, ISubscriptionController controller, IDocumentOperations operations, CancellationToken token)
    {
        foreach (var e in page.Events)
        {
            if (e.Data is OrderShipped { Carrier: "bad" })
                await controller.RecordDeadLetterEventAsync(e, new InvalidOperationException("no such carrier"));
            else Received.Add(e.Sequence);
        }

        return NullChangeListener.Instance;
    }
}

public class Shipment
{
    public Guid Id { get; set; }
    public string Carrier { get; set; } = "";
}

public partial class ShipmentProjection : EventProjection
{
    public Shipment Create(IEvent<OrderShipped> e) => new() { Id = e.Id, Carrier = e.Data.Carrier };
}

// Ignores OrderShipped.
public partial class InvoiceTotal
{
    public Guid Id { get; set; }
    public int Version { get; set; }
    public decimal Total { get; set; }
    public void Apply(OrderPlaced e) => Total += e.Total;
}

public partial class KeyedInvoiceTotal
{
    public string Id { get; set; } = "";
    public int Version { get; set; }
    public decimal Total { get; set; }
    public void Apply(OrderPlaced e) => Total += e.Total;
}

public partial class KeyedOrder
{
    public string Id { get; set; } = "";
    public OrderSummary Summary { get; set; } = OrderSummary.Empty;
    public void Apply(OrderPlaced e) => Summary = Summary with { Total = Summary.Total + e.Total };
    public void Apply(OrderShipped e) => Summary = Summary with { Carrier = e.Carrier };
}

// The carriers a parcel went to. While this is broken, "x" cannot be handled.
public class CarrierLog
{
    public static bool Broken { get; set; }
    public long Version { get; set; }
    public List<string> Carriers { get; set; } = [];

    public bool ShouldDelete(OrderCancelled e) => true;

    protected void Add(OrderShipped e)
    {
        if (Broken && e.Carrier == "x") throw new InvalidOperationException("no such carrier");
        Carriers.Add(e.Carrier);
    }
}

public partial class Route : CarrierLog
{
    public Guid Id { get; set; }
    public void Apply(OrderShipped e) => Add(e);
}

public partial class KeyedRoute : CarrierLog
{
    public string Id { get; set; } = "";
    public void Apply(OrderShipped e) => Add(e);
}
