using System.Threading.Channels;
using GlutenFree.ShotGlass.Stiff;
using static GlutenFree.ShotGlass.Tests.EventStoreFixture;

namespace GlutenFree.ShotGlass.Tests;

public class EventStoreRegressionTests : IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);
    private readonly EventStoreFixture _store = new();

    public Task InitializeAsync() => Task.CompletedTask;
    public async Task DisposeAsync() => await _store.DisposeAsync();

    private BatchQueue<EventRow> Queue() => new(_store, 100, 50, 1, _store.Materializer);
    private static long[] Range(int count) => Enumerable.Range(1, count).Select(i => (long)i).ToArray();

    [Fact]
    public async Task Single_write_is_stored()
    {
        await using var queue = Queue();
        await queue.WriteAsync(Row(1)).AsTask().WaitAsync(Timeout);
        Assert.Equal(Range(1), _store.Stored());
    }

    [Fact]
    public async Task Concurrent_writes_are_all_stored_in_order()
    {
        await using var queue = Queue();
        await Task.WhenAll(Range(20).Select(i => queue.WriteAsync(Row(i)).AsTask())).WaitAsync(Timeout);
        Assert.Equal(Range(20), _store.Stored());
    }

    [Fact]
    public async Task Cancelled_write_is_not_stored_or_reported_as_saved()
    {
        await using var queue = Queue();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            queue.WriteAsync(Row(1), new CancellationToken(true)).AsTask().WaitAsync(Timeout));
        Assert.Empty(_store.Stored());
    }

    [Fact]
    public async Task Failed_multi_row_write_reports_the_failure_and_queue_keeps_working()
    {
        await using var queue = Queue();
        await Assert.ThrowsAsync<Microsoft.Data.Sqlite.SqliteException>(() =>
            queue.WriteAsync(new List<EventRow> { Row(1), Row(1) }).AsTask().WaitAsync(Timeout));
        Assert.Empty(_store.Stored());

        await queue.WriteAsync(Row(2)).AsTask().WaitAsync(Timeout);
        Assert.Equal(new long[] { 2 }, _store.Stored());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Rack_write_queue_uses_the_given_table(int rows)
    {
        await using var queue = new ShotGlassRack(_store, _store.Materializer).WriteQueue<EventRow>(CustomTable);
        await queue.WriteAsync(Range(rows).Select(Row).ToList()).AsTask().WaitAsync(Timeout);
        Assert.Equal(Range(rows), _store.Stored(CustomTable));
        Assert.Empty(_store.Stored());
    }

    [Theory]
    [InlineData(false, null, 10)]
    [InlineData(false, 7L, 7)]
    [InlineData(true, null, 10)]
    [InlineData(true, 7L, 7)]
    public async Task Spooler_reads_every_page_in_order(bool v2, long? endAt, int expected)
    {
        // Stored out of order: pages must follow the sequence, not the insert order.
        _store.Seed(Range(10).Reverse());
        var spooler = v2
            ? new ReadReaderV2<EventRow>(_store, null, 4).GetMappedSpooler("type", "key", 1, endAt, 3, r => r)
            : new ReadReader<EventRow>(_store, _store.Materializer, null).GetSpooler("type", "key", 1, endAt, 3);
        Assert.Equal(Range(expected), await Drain(spooler));
    }

    [Fact]
    public async Task Resequencer_fills_a_gap_without_repeating_events()
    {
        _store.Seed(Range(5));
        var input = Channel.CreateUnbounded<EventRow>();
        var output = Channel.CreateUnbounded<EventRow>();
        foreach (var sequence in new long[] { 1, 4, 5 }) input.Writer.TryWrite(Row(sequence));
        input.Writer.Complete();

        var reader = new ReadReader<EventRow>(_store, _store.Materializer, null);
        await new Resequencer<EventRow>(input.Reader, output.Writer, reader).Run(default).WaitAsync(Timeout);
        output.Writer.Complete();

        Assert.Equal(Range(5), await Drain(output.Reader));
    }

    private static async Task<long[]> Drain(ChannelReader<EventRow> reader)
    {
        using var cts = new CancellationTokenSource(Timeout);
        var read = new List<long>();
        while (await reader.WaitToReadAsync(cts.Token))
        while (reader.TryRead(out var row))
            read.Add(row.RSequenceNum);
        return read.ToArray();
    }
}
