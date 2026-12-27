// Listeners, which record what they are told about each commit.

using System.Text.Json;
using System.Text.Json.Nodes;
using JasperFx;
using JasperFx.Events.Projections;
using Marten;
using Marten.Events.Aggregation;
using Marten.Services;

public class Jotting
{
    public string Id { get; set; } = "";
    public string Text { get; set; } = "";
}

/// <summary>Is only marked as deleted.</summary>
public class Letter
{
    public string Id { get; set; } = "";
    public string Text { get; set; } = "";
}

public class Watcher(string name, List<object?[]> log): DocumentSessionListenerBase, IChangeListener
{
    public static bool Broken;

    public override Task BeforeSaveChangesAsync(IDocumentSession session, CancellationToken token)
    {
        log.Add([$"{name} before save"]);
        return Task.CompletedTask;
    }

    public override Task AfterCommitAsync(IDocumentSession session, IChangeSet commit, CancellationToken token) =>
        Record("after commit", commit);

    public Task BeforeCommitAsync(IDocumentSession session, IChangeSet commit, CancellationToken token) =>
        Record("before commit", commit);

    private Task Record(string hook, IChangeSet commit)
    {
        log.Add([
            $"{name} {hook}",
            commit.Inserted.Select(Describe).ToArray(),
            commit.Updated.Select(Describe).ToArray(),
            commit.Deleted.Select(d => $"{d.DocumentType.Name} {d.Id}").ToArray(),
            commit.GetEvents().Select(e => $"{e.EventTypeName} {e.Version} {e.Sequence}").ToArray()
        ]);
        if (Broken) throw new InvalidOperationException("broken");
        return Task.CompletedTask;
    }

    private static string Describe(object document) => document switch
    {
        Jotting note => $"Jotting {note.Id} {note.Text}",
        Letter letter => $"Letter {letter.Id} {letter.Text}",
        Tracker tracker => $"Tracker {string.Join(",", tracker.Carriers)}",
        _ => document.GetType().Name
    };
}

public static class Listening
{
    public static void Configure(StoreOptions opts, Request request, List<object?[]> log)
    {
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.Schema.For<Jotting>();
        opts.Schema.For<Letter>().SoftDeleted();
        opts.Projections.Add(new TrackerProjection(request.Taken!) { Version = (uint)Math.Max(request.Number, 1) },
            request.Inline ? ProjectionLifecycle.Inline : ProjectionLifecycle.Async);
        opts.Listeners.Add(new Watcher("first", log));
        opts.Listeners.Add(new Watcher("second", log));
        opts.Projections.AsyncListeners.Add(new Watcher("daemon", log));
    }

    // Each action is a word, or several with colons between them, such as "store:n1:text".
    public static async Task<JsonNode> RunAsync(DocumentStore store, IDocumentSession session, Request request, List<object?[]> log)
    {
        await Bridge.PrepareAsync(store, request);
        using var daemon = await store.BuildProjectionDaemonAsync();
        foreach (var action in request.Start!.Split(' '))
        {
            var words = action.Split(':');
            var letter = words.Length > 1 && words[1].StartsWith('l');
            Watcher.Broken = false;
            switch (words[0])
            {
                case "store" when letter: session.Store(new Letter { Id = words[1], Text = words[2] }); break;
                case "store": session.Store(new Jotting { Id = words[1], Text = words[2] }); break;
                case "insert": session.Insert(new Jotting { Id = words[1], Text = words[2] }); break;
                case "update": session.Update(new Jotting { Id = words[1], Text = words[2] }); break;
                case "delete" when letter: session.Delete<Letter>(words[1]); break;
                case "delete": session.Delete<Jotting>(words[1]); break;
                case "delete_document": session.Delete(new Jotting { Id = words[1] }); break;
                case "hard_delete": session.HardDelete<Letter>(words[1]); break;
                case "delete_where": session.DeleteWhere<Jotting>(n => n.Text == words[1]); break;
                case "hard_delete_where": session.HardDeleteWhere<Letter>(n => n.Text == words[1]); break;
                case "undo_delete_where": session.UndoDeleteWhere<Letter>(n => n.Text == words[1]); break;
                case "append": Bridge.Append(session, request); break;
                case "archive": session.Events.ArchiveStream(Guid.Parse(request.Stream!)); break;
                case "save": await session.SaveChangesAsync(); break;
                case "save_broken":
                    Watcher.Broken = true;
                    try { await session.SaveChangesAsync(); }
                    catch (Exception e) { log.Add([e.GetType().Name]); }
                    break;
                case "daemon":
                    await daemon.StartAllAsync();
                    await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(request.TimeoutSeconds));
                    await Task.Delay(50); // The listeners follow the commit.
                    await daemon.StopAllAsync();
                    break;
                case "rebuild": await daemon.RebuildProjectionAsync("Tracker", CancellationToken.None); break;
                default: throw new ArgumentException($"Unknown action {action}");
            }
        }

        return new JsonObject { ["log"] = JsonSerializer.SerializeToNode(log) };
    }
}
