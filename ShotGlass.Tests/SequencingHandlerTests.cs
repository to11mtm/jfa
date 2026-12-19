using GlutenFree.ShotGlass.Stiff;
using LinqToDB;
using LinqToDB.Data;

namespace GlutenFree.ShotGlass.Tests;

public class SequencingHandlerTests : IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);
    private static readonly SequencedEntity Self = new("type", "self");
    private static readonly SequencedEntity Other = new("type", "other");

    private readonly EventStoreFixture _store = new();
    private readonly Bartender<EventRow> _bartender;
    private readonly Handler _handler;

    public SequencingHandlerTests()
    {
        _bartender = new Bartender<EventRow>(_store, _store.Materializer);
        _handler = new Handler(_bartender);
    }

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        await _bartender.DisposeAsync();
        await _store.DisposeAsync();
    }

    [Fact]
    public async Task Failed_write_leaves_no_gap()
    {
        await Publish(Self, Other);
        await PublishWhileInsertsFail(Self, Other);
        await Publish(Self, Other);

        Assert.Equal(new long[] { 1, 2 }, Stored(Self));
        Assert.Equal(new long[] { 1, 2 }, Stored(Other));
    }

    [Fact]
    public async Task Failed_write_does_not_restart_an_entity_missing_from_the_last_record()
    {
        await Publish(Other, Other);
        await Publish(Self);
        await PublishWhileInsertsFail(Self);
        await Publish(Other);

        Assert.Equal(new long[] { 1, 2, 3 }, Stored(Other));
    }

    [Fact]
    public async Task New_handler_continues_an_entity_that_already_has_events()
    {
        await Publish(Other, Other);
        await new Handler(_bartender).PublishMessagesAsync(new[] { new Request(Other) }).AsTask().WaitAsync(Timeout);

        Assert.Equal(new long[] { 1, 2, 3 }, Stored(Other));
    }

    [Fact]
    public async Task Failure_while_building_records_leaves_no_gap()
    {
        await Assert.ThrowsAsync<InvalidOperationException>(() => _handler
            .PublishMessagesAsync(new[] { new Request(Self), new Request(Self, Invalid: true) })
            .AsTask().WaitAsync(Timeout));
        await Publish(Self);

        Assert.Equal(new long[] { 1 }, Stored(Self));
    }

    [Fact]
    public async Task Handler_recovers_after_another_writer_takes_its_sequence()
    {
        await Publish(Self);
        using (var ctx = _store.GetConnection())
            ctx.Insert(new EventRow { RType = Self.RType, RKey = Self.RKey, RSequenceNum = 2 });

        await Assert.ThrowsAsync<Microsoft.Data.Sqlite.SqliteException>(() => Publish(Self));
        await Publish(Self);

        Assert.Equal(new long[] { 1, 2, 3 }, Stored(Self));
    }

    [Fact]
    public async Task Concurrent_publishes_get_consecutive_sequences()
    {
        await Task.WhenAll(Enumerable.Range(0, 25).Select(_ => Task.Run(() => Publish(Self, Other)))).WaitAsync(Timeout);

        var expected = Enumerable.Range(1, 25).Select(i => (long)i).ToArray();
        Assert.Equal(expected, Stored(Self));
        Assert.Equal(expected, Stored(Other));
    }

    [Fact]
    public async Task Hooks_can_use_the_handler_without_deadlocking()
    {
        _handler.AfterWrite = async () =>
        {
            _handler.AfterWrite = null;
            await _handler.KnownSequences();
            await Publish(Other);
        };
        await Publish(Self);

        Assert.Equal(new long[] { 1 }, Stored(Self));
        Assert.Equal(new long[] { 1 }, Stored(Other));
    }

    private Task Publish(params SequencedEntity[] entities) =>
        _handler.PublishMessagesAsync(entities.Select(e => new Request(e)).ToList()).AsTask().WaitAsync(Timeout);

    private async Task PublishWhileInsertsFail(params SequencedEntity[] entities)
    {
        Execute("CREATE TRIGGER fail_inserts BEFORE INSERT ON Events BEGIN SELECT RAISE(ABORT, 'injected'); END");
        try
        {
            await Assert.ThrowsAsync<Microsoft.Data.Sqlite.SqliteException>(() => Publish(entities));
        }
        finally
        {
            Execute("DROP TRIGGER fail_inserts");
        }
    }

    private void Execute(string sql)
    {
        using var ctx = _store.GetConnection();
        ctx.Execute(sql);
    }

    private long[] Stored(SequencedEntity entity)
    {
        using var ctx = _store.GetConnection();
        return ctx.GetTable<EventRow>().Where(r => r.RType == entity.RType && r.RKey == entity.RKey)
            .OrderBy(r => r.RSequenceNum).Select(r => r.RSequenceNum).ToArray();
    }

    private sealed record Request(SequencedEntity EntityInfo, bool Invalid = false) : IPublishRequest;

    private sealed class Handler : SequencingBartenderHandlerMultiOut<Request, EventRow>
    {
        public Handler(Bartender<EventRow> bartender) : base(bartender, SequencingHandlerTests.Self) { }

        public Func<Task>? AfterWrite { get; set; }

        public override EventRow PubReqToRecord(Request req) => req.Invalid
            ? throw new InvalidOperationException("invalid request")
            : new EventRow { RType = req.EntityInfo.RType, RKey = req.EntityInfo.RKey };

        protected override async ValueTask PostWriteSuccess(IReadOnlyList<EventRow> outVars, CancellationToken token)
        {
            if (AfterWrite is { } hook) await hook();
        }

        protected override IEnumerable<SequencedEntity> GetEntitiesFromRecord(EventRow rec) =>
            Array.Empty<SequencedEntity>();
    }
}
