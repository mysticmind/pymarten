// Projections with side effects. The carrier of an order says what they do.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Aggregation;
using Marten.Events.Projections;
using Marten.Internal.Sessions;
using Marten.Services;

public interface ITracker
{
    List<string> Carriers { get; set; }
}

public class Tracker: ITracker
{
    public Guid Id { get; set; }
    public List<string> Carriers { get; set; } = [];
}

public class KeyedTracker: ITracker
{
    public string Id { get; set; } = "";
    public List<string> Carriers { get; set; } = [];
}

public class Roundup: ITracker
{
    public string Id { get; set; } = "";
    public List<string> Carriers { get; set; } = [];
}

public class Memo
{
    public string Id { get; set; } = "";
}

public record Seen(string Id, string? Carriers, long[] Versions);

public partial class TrackerProjection(string other): SingleStreamProjection<Tracker, Guid>
{
    public void Apply(OrderShipped e, Tracker tracker) => tracker.Carriers.Add(e.Carrier);
    public bool ShouldDelete(OrderCancelled _) => true;

    public override ValueTask RaiseSideEffects(IDocumentOperations operations, Guid id, IEventSlice<Tracker> slice) =>
        Effects.Raise(operations, id.ToString(), slice, e => slice.AppendEvent(Guid.Parse(other), e));
}

public partial class KeyedTrackerProjection(string other): SingleStreamProjection<KeyedTracker, string>
{
    public void Apply(OrderShipped e, KeyedTracker tracker) => tracker.Carriers.Add(e.Carrier);
    public bool ShouldDelete(OrderCancelled _) => true;

    public override ValueTask RaiseSideEffects(
        IDocumentOperations operations, string id, IEventSlice<KeyedTracker> slice) =>
        Effects.Raise(operations, id, slice, e => slice.AppendEvent(other, e));
}

public partial class RoundupProjection: MultiStreamProjection<Roundup, string>
{
    private readonly string _other;
    private readonly bool _keyed;

    public RoundupProjection(string other, bool keyed)
    {
        (_other, _keyed) = (other, keyed);
        Identity<OrderShipped>(e => "all");
    }

    public void Apply(OrderShipped e, Roundup roundup) => roundup.Carriers.Add(e.Carrier);

    public override ValueTask RaiseSideEffects(IDocumentOperations operations, string id, IEventSlice<Roundup> slice) =>
        Effects.Raise(operations, id, slice, e =>
        {
            if (_keyed) slice.AppendEvent(_other, e);
            else slice.AppendEvent(Guid.Parse(_other), e);
        });
}

public static class Effects
{
    public static bool Broken;

    public static ValueTask Raise<T>(IDocumentOperations operations, string id, IEventSlice<T> slice, Action<OrderShipped> other)
        where T : class, ITracker
    {
        slice.PublishMessage(new Seen(id, slice.Snapshot is null ? null : string.Join(",", slice.Snapshot.Carriers),
            slice.Events().Select(e => e.Version).ToArray()));
        foreach (var e in slice.Events().Select(e => e.Data).OfType<OrderShipped>())
        {
            switch (e.Carrier)
            {
                case "own": slice.AppendEvent(new OrderShipped("raised")); break;
                case "twice":
                    slice.AppendEvent(new OrderShipped("raised 1"));
                    slice.AppendEvent(new OrderShipped("raised 2"));
                    break;
                case "other": other(new OrderShipped("elsewhere")); break;
                case "change": slice.Snapshot!.Carriers.Add("changed"); break;
                case "store": operations.Store(new Memo { Id = id }); break;
                case "throw" when Broken: throw new InvalidOperationException("broken");
            }
        }

        return new ValueTask();
    }

    public static async Task<JsonNode> RunAsync(DocumentStore store, IDocumentSession session, Request request, Outbox outbox)
    {
        Broken = request.Broken;
        await Bridge.PrepareAsync(store, request);
        using var daemon = await store.BuildProjectionDaemonAsync();
        foreach (var action in request.Start!.Split(' '))
        {
            switch (action)
            {
                case "append":
                    session.CorrelationId = "correlation";
                    session.CausationId = "causation";
                    Bridge.Append(session, request);
                    break;
                case "save": await session.SaveChangesAsync(); break;
                case "rebuild": await daemon.RebuildProjectionAsync(request.Setup![0], CancellationToken.None); break;
                case "rebuild_stream" when request.StringIds:
                    await store.Advanced.RebuildSingleStreamAsync<KeyedTracker>(request.Stream!, session.TenantId);
                    break;
                case "rebuild_stream":
                    await store.Advanced.RebuildSingleStreamAsync<Tracker>(Guid.Parse(request.Stream!), session.TenantId);
                    break;
                case "daemon":
                    await daemon.StartAllAsync();
                    // Events that are raised make it stale again.
                    for (long before = -1, now = 0; before != now;)
                    {
                        before = now;
                        await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
                        now = (await store.Advanced.FetchEventStoreStatistics()).EventSequenceNumber;
                    }

                    await Task.Delay(50); // The messages follow the commit.
                    await daemon.StopAllAsync();
                    break;
                default: throw new ArgumentException($"Unknown action {action}");
            }
        }

        return new JsonObject { ["messages"] = JsonSerializer.SerializeToNode(outbox.Log) };
    }

    public static void Configure(StoreOptions opts, Request request, Outbox outbox)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
        opts.Schema.For<Memo>();
        opts.Events.MessageOutbox = outbox;
        opts.Events.MetadataConfig.EnableAll();
        opts.Events.AddEventType<OrderCancelled>();
        var lifecycle = request.Inline ? ProjectionLifecycle.Inline : ProjectionLifecycle.Async;
        var version = (uint)Math.Max(request.Number, 1);
        if (request.Setup![0] == nameof(Roundup))
            opts.Projections.Add(new RoundupProjection(request.Taken!, request.StringIds) { Version = version }, lifecycle);
        else if (request.StringIds) opts.Projections.Add(new KeyedTrackerProjection(request.Taken!) { Version = version }, lifecycle);
        else opts.Projections.Add(new TrackerProjection(request.Taken!) { Version = version }, lifecycle);
    }
}

public class Outbox: IMessageOutbox
{
    public List<object?[]> Log { get; } = [];

    public ValueTask<IMessageBatch> CreateBatch(DocumentSessionBase session) => new(new Batch(Log));

    private class Batch(List<object?[]> log): IMessageBatch
    {
        private readonly List<object?[]> _messages = [];

        public ValueTask PublishAsync<T>(T message, string tenantId)
        {
            var seen = (Seen)(object)message!;
            lock (_messages) _messages.Add([tenantId, seen.Id, seen.Carriers, seen.Versions, null]);
            return new ValueTask();
        }

        public ValueTask PublishAsync<T>(T message, MessageMetadata metadata)
        {
            var seen = (Seen)(object)message!;
            lock (_messages) _messages.Add([metadata.TenantId, seen.Id, seen.Carriers, seen.Versions, metadata.CorrelationId]);
            return new ValueTask();
        }

        public Task BeforeCommitAsync(IDocumentSession session, IChangeSet commit, CancellationToken token) =>
            Task.CompletedTask;

        public Task AfterCommitAsync(IDocumentSession session, IChangeSet commit, CancellationToken token)
        {
            lock (log) log.AddRange(_messages);
            return Task.CompletedTask;
        }
    }
}
