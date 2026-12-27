using System.Text.Json.Nodes;
using JasperFx.Events;
using Marten;
using Marten.Events;

// Stores two streams at once: "new" ones, or as an import that has to "number" the events or to "keep" their numbers.
public static class BulkEvents
{
    public static async Task<JsonNode> RunAsync(DocumentStore store, Request request)
    {
        var tenant = request.Tenant ?? "*DEFAULT*";
        string[] ids = [request.Stream!, request.Taken!];
        if (request.Start == "new")
        {
            var streams = ids.Select(id => request.StringIds
                ? StreamAction.Start(store.Events, id, Data("one"), Data("two"))
                : StreamAction.Start(store.Events, Guid.Parse(id), Data("one"), Data("two"))).ToList();
            streams[0].AggregateType = typeof(Order);
            if (request.Tenant is null) await store.BulkInsertEventsAsync(streams);
            else await store.BulkInsertEventsAsync(tenant, streams);
            return new JsonObject();
        }

        var headers = ids.Select((id, i) => new BulkEventStreamHeader
        {
            Id = request.StringIds ? Guid.Empty : Guid.Parse(id),
            Key = request.StringIds ? id : null,
            Version = 2,
            AggregateTypeName = i == 0 ? "order" : null,
            IsArchived = i == 1,
            CompactedVersion = i,
            Created = DateTimeOffset.UnixEpoch,
            Timestamp = DateTimeOffset.UnixEpoch.AddDays(1),
        }).ToList();
        var mode = request.Start == "keep"
            ? BulkEventSequenceMode.PreserveSourceSequence
            : BulkEventSequenceMode.AssignFromSequence;
        await store.BulkInsertEventStreamAsync(tenant, headers, Events(), mode, 3);
        return new JsonObject();

        async IAsyncEnumerable<IEvent> Events()
        {
            await Task.Yield();
            for (var i = 0; i < 4; i++)
            {
                var e = store.Events.BuildEvent(Data(i < 2 ? "one" : "two"));
                e.Id = Guid.NewGuid();
                e.StreamId = headers[i % 2].Id;
                e.StreamKey = headers[i % 2].Key;
                e.Version = i / 2 + 1;
                e.Sequence = 10 * (i + 1);
                e.Timestamp = DateTimeOffset.UnixEpoch.AddHours(i);
                e.IsArchived = i % 2 == 1;
                yield return e;
            }
        }
    }

    private static object Data(string carrier) => new OrderShipped(carrier);
}
