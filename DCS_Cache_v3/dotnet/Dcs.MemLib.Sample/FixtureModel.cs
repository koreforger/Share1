using System.Text.Json;
using Dcs.MemLib;

namespace Dcs.Cache.ConsoleApp;

public sealed record FixtureModel(int Version, string Kind, int WealthCount, int PaymentCount, int GeoCount, int AccountStride = 1)
{
    public const long FirstAccount = 10000000001;
    public static FixtureModel Bundled { get; } = new(1, "bundled", 3, 2, 3);
    public static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };
    public long WealthRecords => WealthCount + (Kind == "bundled" ? 1 : 0);
    public long AccountAt(int index) => FirstAccount + (long)index * AccountStride;
    public long MissingAccountAt(int index) => AccountStride == 2 ? AccountAt(index) + 1 : -1L - index;
    public GeoLocationKey GeoAt(int index) => Kind == "bundled" ? index switch
    {
        0 => new(-26.2041, 28.0473, true),
        1 => new(-33.9249, 18.4241, true),
        _ => new(-29.8587, 31.0218, false)
    } : new(-35 + (index / 1000) * .01, 15 + (index % 1000) * .01, index % 2 == 0);
    public PaymentFrequencyValue PaymentAt(int index) => Kind == "bundled"
        ? index == 0 ? new(1, 100, 0, 12, Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"))
            : new(2, 200, 7, 3, Guid.Parse("ffeeddcc-bbaa-9988-7766-554433221100"))
        : new(index % 10, index, index % 7, index % 100, Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"));

    public static FixtureModel Load(string path)
    {
        var m = JsonSerializer.Deserialize<FixtureModel>(File.ReadAllText(path)) ?? throw new ArgumentException("Invalid workload manifest.");
        if (m.Version != 1 || m.Kind != "generated" || m.AccountStride is not (1 or 2) || m.WealthCount is < 1 or > 100_000_000 || m.PaymentCount is < 1 or > 10_000_000 || m.GeoCount is < 1 or > 1_000_000) throw new ArgumentException("Unsupported workload manifest.");
        return m;
    }

    public static void Generate(string directory, int wealth, int payment, int geo)
    {
        var root = Path.GetFullPath(directory);
        if (Directory.Exists(root) && Directory.EnumerateFileSystemEntries(root).Any()) throw new IOException("Data directory must be new or empty.");
        Directory.CreateDirectory(root);
        var model = new FixtureModel(1, "generated", wealth, payment, geo, AccountStride: 2);
        void Write(string file, Action<Utf8JsonWriter> rows)
        {
            using var stream = new FileStream(Path.Combine(root, file), FileMode.CreateNew, FileAccess.Write, FileShare.None, 1024 * 1024);
            using var writer = new Utf8JsonWriter(stream);
            writer.WriteStartArray(); rows(writer); writer.WriteEndArray(); writer.Flush();
        }
        Write("wealth_clients.json", w => { for (var i = 0; i < wealth; i++) { w.WriteNumberValue(model.AccountAt(i)); if (i % 10000 == 0) w.Flush(); } });
        Write("payment_frequency.json", w => { for (var i = 0; i < payment; i++) { w.WriteStartObject(); w.WriteNumber("account_number", model.AccountAt(i)); w.WritePropertyName("value"); JsonSerializer.Serialize(w, model.PaymentAt(i)); w.WriteEndObject(); if (i % 10000 == 0) w.Flush(); } });
        Write("geo_locations.json", w => { for (var i = 0; i < geo; i++) { JsonSerializer.Serialize(w, model.GeoAt(i)); if (i % 10000 == 0) w.Flush(); } });
        File.WriteAllText(Path.Combine(root, "workload.json"), JsonSerializer.Serialize(model, JsonOptions));
        Console.WriteLine($"Generated {wealth:N0} wealth keys, {payment:N0} payment records and {geo:N0} points in {root}");
    }
}
