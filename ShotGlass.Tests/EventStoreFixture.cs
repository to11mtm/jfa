using Akka.Actor;
using Akka.Streams;
using GlutenFree.ShotGlass.Stiff;
using LinqToDB;
using LinqToDB.Data;
using LinqToDB.Mapping;

namespace GlutenFree.ShotGlass.Tests;

[Table("Events")]
public class EventRow : TypedKeyedSequencedRow
{
    [Column] public override long RSequenceNum { get; set; }
}

/// <summary>A fresh SQLite file and ActorSystem for each test.</summary>
public sealed class EventStoreFixture : IDataConnectionFactory, IAsyncDisposable
{
    public const string CustomTable = "CustomEvents";
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"shotglass-{Guid.NewGuid():N}.db");
    private readonly ActorSystem _system = ActorSystem.Create("shotglass-tests");

    public EventStoreFixture()
    {
        Materializer = _system.Materializer();
        using var ctx = GetConnection();
        foreach (var table in new[] { "Events", CustomTable })
        {
            ctx.Execute($@"CREATE TABLE {table} (
                ROrdering INTEGER PRIMARY KEY AUTOINCREMENT,
                RType TEXT NOT NULL,
                RKey TEXT NOT NULL,
                RSequenceNum INTEGER NOT NULL,
                RInsertTimestamp INTEGER NOT NULL DEFAULT 0,
                UNIQUE (RType, RKey, RSequenceNum))");
        }
    }

    public IMaterializer Materializer { get; }

    public DataConnection GetConnection() =>
        new(new DataOptions().UseSQLiteMicrosoft($"Data Source={_path};Pooling=False"));

    public static EventRow Row(long sequence) => new() { RType = "type", RKey = "key", RSequenceNum = sequence };

    public void Seed(IEnumerable<long> sequences)
    {
        using var ctx = GetConnection();
        foreach (var sequence in sequences) ctx.Insert(Row(sequence));
    }

    /// <summary>Stored sequence numbers, in the order they were inserted.</summary>
    public long[] Stored(string table = "Events")
    {
        using var ctx = GetConnection();
        return ctx.GetTable<EventRow>().TableName(table)
            .OrderBy(r => r.ROrdering).Select(r => r.RSequenceNum).ToArray();
    }

    public async ValueTask DisposeAsync()
    {
        await _system.Terminate();
        File.Delete(_path);
    }
}
