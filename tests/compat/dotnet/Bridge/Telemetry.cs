// What .NET Marten reports to OpenTelemetry while it saves, fetches and projects.

using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Projections;
using JasperFx.OpenTelemetry;
using Marten;
using Marten.Events.Projections;

public static class Telemetry
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Policies.ForAllDocuments(m => m.TenancyStyle = opts.Events.TenancyStyle);
        opts.Projections.Add(new FleetProjection(), ProjectionLifecycle.Async);
        opts.OpenTelemetry.TrackConnections = TrackLevel.Verbose;
    }

    // Saves the events and a document, fetches the stream for writing, and lets the daemon apply everything.
    public static async Task<JsonNode> HandleAsync(DocumentStore store, Request request)
    {
        FleetProjection.Broken = request.Broken;
        await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
        var stream = Guid.Parse(request.Stream!);
        // .NET only knows the id of a fleet while it projects if that is stored already.
        await using (var session = request.Tenant is null ? store.LightweightSession() : store.LightweightSession(request.Tenant))
        {
            session.Events.Append(stream, new OrderShipped("12"));
            await session.SaveChangesAsync();
        }

        await RunAsync(store, request);
        var spans = new JsonArray();
        var measured = new JsonArray();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Marten",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = span => { lock (spans) spans.Add(new JsonObject
            {
                ["name"] = span.OperationName,
                ["tags"] = Tags(span.TagObjects),
                ["events"] = new JsonArray(span.Events.Select(e => (JsonNode)new JsonObject { ["name"] = e.Name, ["tags"] = Tags(e.Tags) }).ToArray())
            }); }
        };
        ActivitySource.AddActivityListener(listener);
        using var meters = new MeterListener();
        meters.InstrumentPublished = (instrument, l) => { if (instrument.Meter.Name == "Marten") l.EnableMeasurementEvents(instrument); };
        void Note(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            lock (measured) measured.Add(new JsonObject
            {
                ["name"] = instrument.Name, ["kind"] = instrument.GetType().Name, ["unit"] = instrument.Unit,
                ["value"] = value, ["tags"] = Tags(tags.ToArray())
            });
        }
        meters.SetMeasurementEventCallback<long>((i, v, tags, _) => Note(i, v, tags));
        meters.SetMeasurementEventCallback<int>((i, v, tags, _) => Note(i, v, tags));
        meters.SetMeasurementEventCallback<double>((i, v, tags, _) => Note(i, v, tags));
        meters.Start();

        await using (var session = request.Tenant is null ? store.LightweightSession() : store.LightweightSession(request.Tenant))
        {
            session.Events.Append(stream, request.Taken!.Split(' ').Select(x => (object)new OrderShipped(x)).ToArray());
            session.Store(new Carrier { Id = "stored" });
            session.Insert(new Carrier { Id = "inserted" });
            session.Delete<Carrier>("deleted");
            await session.SaveChangesAsync();
            await session.Events.FetchForWriting<Order>(stream);
        }

        // The daemon can have caught up before it first looks for events in the background, which is what makes this span.
        bool HasPolled()
        {
            lock (spans) return spans.Any(x => (string?)x!["name"] == "marten.daemon.highwatermark");
        }
        await RunAsync(store, request, "replay", HasPolled);
        meters.RecordObservableInstruments();
        return new JsonObject { ["spans"] = spans, ["measured"] = measured };
    }

    private static async Task RunAsync(DocumentStore store, Request request, string? action = null, Func<bool>? isDone = null)
    {
        using var daemon = await store.BuildProjectionDaemonAsync();
        await daemon.StartAllAsync();
        await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
        FleetProjection.Broken = false;
        if (action == "replay") await daemon.ReplayParkedIdentityAsync("My Fleets", request.Tenant, 1, default);
        var deadline = DateTime.UtcNow.AddSeconds(request.TimeoutSeconds);
        while (isDone != null && !isDone() && DateTime.UtcNow < deadline) await Task.Delay(20);
        FleetProjection.Broken = request.Broken;
        await daemon.StopAllAsync();
    }

    private static JsonObject Tags(IEnumerable<KeyValuePair<string, object?>> tags)
    {
        var result = new JsonObject();
        foreach (var (key, value) in tags) result[key] = value?.ToString();
        return result;
    }
}
