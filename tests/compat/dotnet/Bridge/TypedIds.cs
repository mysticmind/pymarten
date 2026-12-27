// Documents with ids of types of their own, and with dates as ids.

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using JasperFx;
using Marten;
using Marten.Linq;

public static class TypedIds
{
    public static void Configure(StoreOptions opts, Request request)
    {
        opts.DatabaseSchemaName = request.Schema!;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.RegisterValueType(typeof(BillNumber));
        opts.Schema.For<Bill>();
        opts.Schema.For<Freight>();
        opts.Schema.For<Voucher>();
        opts.Schema.For<Coupon>().Duplicate(x => x.Bill).Index(x => x.Code);
        opts.Schema.For<DayLedger>();
        opts.Schema.For<DailyTotal>();
    }

    public static async Task<JsonNode> HandleAsync(IDocumentSession session, Request request)
    {
        if (request.Start == "store")
        {
            var bill = new Bill { Text = "dotnet" };
            session.Store(bill);
            session.Store(new Freight { Text = "dotnet" });
            session.Store(new Voucher { Id = new("dotnet"), Text = "dotnet" });
            session.Store(new Coupon { Bill = bill.Id, Code = new("dotnet"), Text = "dotnet" });
            session.Store(new DayLedger { Id = new(new DateOnly(2026, 12, 27)), Text = "dotnet" });
            session.Store(new DailyTotal { Id = new DateOnly(2026, 12, 27), Text = "dotnet" });
            await session.SaveChangesAsync();
        }

        var bills = await session.Query<Bill>().OrderBy(x => x.Id).ToListAsync();
        var last = bills[^1].Id;
        var days = await session.Query<DayLedger>().OrderBy(x => x.Id).ToListAsync();
        var totals = await session.Query<DailyTotal>().Where(x => x.Id > new DateOnly(2026, 1, 1)).OrderBy(x => x.Id).ToListAsync();
        return JsonSerializer.SerializeToNode(new
        {
            bills = bills.Select(x => $"{x.Id.Value} {x.Text}"),
            freights = (await session.Query<Freight>().OrderBy(x => x.Id).ToListAsync()).Select(x => $"{x.Id.Value} {x.Text}"),
            vouchers = (await session.Query<Voucher>().OrderBy(x => x.Text).ToListAsync()).Select(x => $"{x.Id.Value} {x.Text}"),
            coupons = (await session.Query<Coupon>().OrderBy(x => x.Text).ToListAsync())
                .Select(x => $"{x.Id.Value} {x.Bill.Value} {x.Code.Value} {x.Text}"),
            of_last_bill = (await session.Query<Coupon>().Where(x => x.Bill == last).ToListAsync()).Select(x => x.Text),
            days = days.Select(x => $"{x.Id.Value:yyyy-MM-dd} {x.Text}"),
            totals = totals.Select(x => $"{x.Id:yyyy-MM-dd} {x.Text}"),
            loaded = (await session.LoadAsync<Bill>(last))!.Text + (await session.LoadAsync<DayLedger>(days[^1].Id))!.Text
        })!;
    }
}

[JsonConverter(typeof(BillNumberJson))] public readonly record struct BillNumber(int Value);
[JsonConverter(typeof(ParcelNumberJson))] public readonly record struct ParcelNumber(long Value);
[JsonConverter(typeof(VoucherCodeJson))] public readonly record struct VoucherCode(string Value);
[JsonConverter(typeof(CouponCodeJson))] public readonly record struct CouponCode(Guid Value);
[JsonConverter(typeof(LedgerDayJson))] public readonly record struct LedgerDay(DateOnly Value);

// As the source generators that Marten recommends do it: the value alone.
public abstract class ValueJson<T, TValue>(Func<TValue, T> wrap, Func<T, TValue> unwrap) : JsonConverter<T>
{
    public override T Read(ref Utf8JsonReader reader, Type type, JsonSerializerOptions options) =>
        wrap(JsonSerializer.Deserialize<TValue>(ref reader, options)!);

    public override void Write(Utf8JsonWriter writer, T value, JsonSerializerOptions options) =>
        JsonSerializer.Serialize(writer, unwrap(value), options);
}

public class BillNumberJson() : ValueJson<BillNumber, int>(x => new(x), x => x.Value);
public class ParcelNumberJson() : ValueJson<ParcelNumber, long>(x => new(x), x => x.Value);
public class VoucherCodeJson() : ValueJson<VoucherCode, string>(x => new(x), x => x.Value);
public class CouponCodeJson() : ValueJson<CouponCode, Guid>(x => new(x), x => x.Value);
public class LedgerDayJson() : ValueJson<LedgerDay, DateOnly>(x => new(x), x => x.Value);

public class Bill { public BillNumber Id { get; set; } public string Text { get; set; } = ""; }
public class Freight { public ParcelNumber Id { get; set; } public string Text { get; set; } = ""; }
public class Voucher { public VoucherCode Id { get; set; } public string Text { get; set; } = ""; }
public class DayLedger { public LedgerDay Id { get; set; } public string Text { get; set; } = ""; }
public class DailyTotal { public DateOnly Id { get; set; } public string Text { get; set; } = ""; }

public class Coupon
{
    public CouponCode Id { get; set; }
    public BillNumber Bill { get; set; }
    public VoucherCode Code { get; set; }
    public string Text { get; set; } = "";
}
