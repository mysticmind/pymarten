// Documents that show their metadata.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.Schema;

public static class MappedMetadata
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Schema.For<Dossier>().MultiTenanted().SoftDeleted().Index(x => x.ChangedBy).Metadata(m =>
        {
            m.LastModified.MapTo(x => x.ChangedAt);
            m.CreatedAt.MapTo(x => x.CreatedAt);
            m.CorrelationId.MapTo(x => x.Correlation);
            m.CausationId.MapTo(x => x.Causation);
            m.LastModifiedBy.MapTo(x => x.ChangedBy);
            m.Headers.MapTo(x => x.Headers);
            m.TenantId.MapTo(x => x.Owner);
            m.IsSoftDeleted.MapTo(x => x.Gone);
        });
        opts.Schema.For<Folder>().Metadata(m => m.CreatedAt.Enabled = true);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        if (request.Start is not null)
        {
            session.CorrelationId = "from .NET";
            session.CausationId = "a request";
            session.LastModifiedBy = "dotnet";
            session.SetHeader("Region", "eu");
            session.Store(new Folder { Id = "dotnet" });
            session.ForTenant("acme").Store(new Dossier { Id = "dotnet", ChangedBy = "nobody" });
            session.ForTenant("globex").Store(new Dossier { Id = "dotnet" });
            await session.SaveChangesAsync();
        }

        var tenant = session.ForTenant("acme");
        return JsonSerializer.SerializeToNode(new
        {
            memos = await tenant.Query<Dossier>().OrderBy(x => x.Id).ToListAsync(),
            by_python = await tenant.Query<Dossier>().Where(x => x.ChangedBy == "python").Select(x => x.Id).ToListAsync(),
            jottings = await session.Query<Folder>().CountAsync()
        })!;
    }
}

public class Dossier
{
    public string Id { get; set; } = "";
    public DateTimeOffset ChangedAt { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public string? Correlation { get; set; }
    public string? Causation { get; set; }
    public string? ChangedBy { get; set; }
    public Dictionary<string, object>? Headers { get; set; }
    public string? Owner { get; set; }
    public bool Gone { get; set; }
}

public class Folder
{
    public string Id { get; set; } = "";
}
