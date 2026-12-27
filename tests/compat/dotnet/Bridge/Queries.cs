// The same questions about events and streams that the Python tests ask.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx.Events;
using JasperFx.Events.Documents;
using Marten;
using Marten.Events;
using Marten.Events.Archiving;
using Marten.Linq;
using Marten.Linq.SoftDeletes;

public static class Queries
{
    public static async Task<JsonNode> RunAsync(IDocumentSession session, Request request)
    {
        var answers = new JsonObject();

        async Task Ask(string name, Func<IQueryable<IEvent>, IQueryable<IEvent>> conditions)
        {
            var query = (IMartenQueryable<IEvent>)conditions(session.Events.QueryAllRawEvents());
            var found = await Marten.QueryableExtensions.ToListAsync(query.OrderBy(e => e.Sequence));
            answers[name] = JsonSerializer.SerializeToNode(found.Select(e => e.Sequence));
        }

        await Ask("all", q => q);
        await Ask("archived", q => q.Where(e => e.IsArchived));
        await Ask("maybe archived", q => q.Where(e => e.MaybeArchived()));
        await Ask("stream", request.StringIds
            ? q => q.Where(e => e.StreamKey == request.Stream)
            : q => q.Where(e => e.StreamId == Guid.Parse(request.Stream!)));
        await Ask("types", q => q.Where(e => e.EventTypesAre(typeof(OrderPlaced), typeof(OrderCancelled))));
        await Ask("version", q => q.Where(e => e.Version > 1 && e.Version <= 3));
        await Ask("type name", q => q.Where(e => e.EventTypeName == "order_shipped"));
        if (request.Tenant is not null)
        {
            await Ask("all tenants", q => q.Where(e => e.AnyTenant()));
            await Ask("other tenant", q => q.Where(e => e.TenantIsOneOf("other")));
        }

        var shipped = session.Events.QueryRawEventDataOnly<OrderShipped>();
        answers["data"] = JsonSerializer.SerializeToNode(await Marten.QueryableExtensions.ToListAsync(
            shipped.Where(e => e.Carrier != "b").OrderBy(e => e.Carrier).Select(e => e.Carrier)));

        var reader = (IReadOnlyEventStore)session.Events;
        var states = await DocumentQueryableExtensions.ToListAsync(
            reader.QueryStreamStates().Where(s => s.Version >= 2).OrderByDescending(s => s.Version));
        answers["states"] = JsonSerializer.SerializeToNode(states.Select(s => new object[] { s.Version, s.IsArchived }));
        return answers;
    }
}
