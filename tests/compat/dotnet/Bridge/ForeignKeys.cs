// Documents that refer to each other, and to a table that Marten does not know.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using Marten;
using Marten.Storage;
using Weasel.Core;

public static class ForeignKeys
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        if (request.Tenant is not null) opts.Policies.AllDocumentsAreMultiTenanted();
        opts.Schema.For<Writer>();
        opts.Schema.For<Agency>().SingleTenanted();
        opts.Schema.For<Book>()
            .ForeignKey<Writer>(x => x.WriterId, x => x.DeleteAction = CascadeAction.Cascade)
            .ForeignKey<Agency>(x => x.AgencyId, x =>
            {
                x.DeleteAction = CascadeAction.SetNull;
                x.UpdateAction = CascadeAction.Restrict;
            })
            .ForeignKey<Book>(x => x.SequelTo)
            .ForeignKey(x => x.Shelf, null!, "shelves", "code");
        opts.Schema.For<Biography>().ForeignKey<Writer>(x => x.Id);
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        if (request.Start is not null)
        {
            var writer = new Writer { Id = Guid.NewGuid() };
            session.Store(new Biography { Id = writer.Id });
            session.Store(new Book { Id = Guid.NewGuid(), WriterId = writer.Id, Shelf = 1 });
            session.Store(writer);
            await session.SaveChangesAsync();
        }

        return JsonSerializer.SerializeToNode(new
        {
            books = await session.Query<Book>().CountAsync(),
            biographies = await session.Query<Biography>().CountAsync()
        })!;
    }
}

public class Writer
{
    public Guid Id { get; set; }
}

public class Agency
{
    public string Id { get; set; } = "";
}

public class Book
{
    public Guid Id { get; set; }
    public Guid? WriterId { get; set; }
    public string? AgencyId { get; set; }
    public Guid? SequelTo { get; set; }
    public int? Shelf { get; set; }
}

public class Biography
{
    public Guid Id { get; set; }
}
