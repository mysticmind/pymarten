// Writes what PyMarten must reproduce exactly: the functions that all documents share, the event store schema, one SQL
// file per configuration, and the names Marten gives to event and aggregate types.
// All of it is in pg_temp, where PyMarten builds a schema before it compares it with the real one.
// Usage: dotnet run -- <src/pymarten/schema/sql> <tests/compat/schema>

using System.Text.Json;
using JasperFx.Events;
using JasperFx.MultiTenancy;
using Marten;
using Marten.Storage;

const string Schema = "pg_temp";
const string FirstTable = "CREATE TABLE";
var (output, facts) = (args[0], args[1]);

foreach (var identity in new[] { StreamIdentity.AsGuid, StreamIdentity.AsString })
foreach (var tenancy in new[] { TenancyStyle.Single, TenancyStyle.Conjoined })
foreach (var metadata in new[] { false, true })
{
    using var store = DocumentStore.For(opts =>
    {
        // Never opened: the script is built from the configuration alone.
        opts.Connection("Host=localhost;Database=unused");
        opts.DatabaseSchemaName = Schema;
        opts.Events.StreamIdentity = identity;
        opts.Events.TenancyStyle = tenancy;
        opts.Events.AddEventType<Placeholder>();
        if (metadata) opts.Events.MetadataConfig.EnableAll();
    });

    var name = $"{(identity == StreamIdentity.AsGuid ? "guid" : "string")}_{tenancy.ToString().ToLowerInvariant()}{(metadata ? "_metadata" : "")}.sql";
    var script = store.Storage.ToDatabaseScript();
    var tables = script.IndexOf(FirstTable, StringComparison.Ordinal);
    await File.WriteAllTextAsync(Path.Combine(output, name), script[tables..]);
    // Before the tables are the same functions each time, after the block that creates the schema.
    const string endOfBlock = "$$;";
    var functions = script.IndexOf(endOfBlock, StringComparison.Ordinal) + endOfBlock.Length;
    await File.WriteAllTextAsync(Path.Combine(output, "functions.sql"), script[functions..tables].Trim() + "\n");
    Console.WriteLine(name);
}

// What numeric document ids need.
using (var store = DocumentStore.For(opts =>
{
    opts.Connection("Host=localhost;Database=unused");
    opts.DatabaseSchemaName = Schema;
    opts.Schema.For<Numbered>();
}))
{
    var script = store.Storage.ToDatabaseScript();
    var start = script.IndexOf($"{FirstTable} IF NOT EXISTS {Schema}.mt_hilo", StringComparison.Ordinal);
    const string end = "LANGUAGE plpgsql;";
    var stop = script.IndexOf(end, start, StringComparison.Ordinal) + end.Length;
    await File.WriteAllTextAsync(Path.Combine(output, "hilo.sql"), script[start..stop] + "\n");
}

using (var store = DocumentStore.For("Host=localhost;Database=unused"))
{
    Type[] types =
    [
        typeof(OrderShipped), typeof(Order), typeof(HTTPRequestSent), typeof(ParsedXML), typeof(Order2Placed),
        typeof(OrderPlacedV2), typeof(V1), typeof(A), typeof(ABTest), typeof(Order_Cancelled), typeof(lowercase),
        typeof(ItemABAdded), typeof(Sha256Computed),
        typeof(OrderV2Placed), typeof(HTTP2Request), typeof(S3Upload), typeof(User1), typeof(iPhoneSold),
        typeof(Level3Reached), typeof(A1B2), typeof(AB12Cd), typeof(Order2), typeof(X2Y),
        typeof(Abc1def), typeof(ÉtéStarted)
    ];
    var names = types.ToDictionary(t => t.Name, t => new
    {
        @event = t.GetEventTypeName(),
        aggregate = ((IEventRegistry)store.Options.Events).AggregateAliasFor(t)
    });
    var json = JsonSerializer.Serialize(names, new JsonSerializerOptions { WriteIndented = true, Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
    await File.WriteAllTextAsync(Path.Combine(facts, "type_names.json"), json + "\n");
}

public class Numbered { public int Id { get; set; } }
public record Placeholder;
public record OrderShipped;
public record Order;
public record HTTPRequestSent;
public record ParsedXML;
public record Order2Placed;
public record OrderPlacedV2;
public record V1;
public record A;
public record ABTest;
public record Order_Cancelled;
public record lowercase;
public record ItemABAdded;
public record Sha256Computed;
public record OrderV2Placed;
public record HTTP2Request;
public record S3Upload;
public record User1;
public record iPhoneSold;
public record Level3Reached;
public record A1B2;
public record AB12Cd;
public record Order2;
public record X2Y;
public record Abc1def;
public record ÉtéStarted;
