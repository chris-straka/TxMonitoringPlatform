using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using TxMonitoring.Detection.Worker.Features.Diagnostics;
using TxMonitoring.Detection.Worker.Features.RiskPolicy;
using TxMonitoring.Detection.Worker.Infrastructure;

namespace TxMonitoring.Detection.Tests;

[Collection("Velocity")]
public sealed class VelocityWindowTests
{
    private sealed class RedisFactAttribute : FactAttribute
    {
        public RedisFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("TX_TEST_REDIS")))
                Skip = "Set TX_TEST_REDIS to a disposable Redis endpoint.";
        }
    }

    [RedisFact]
    public async Task Delayed_events_use_event_time_with_open_lower_bounds()
    {
        await using var fixture = new Fixture();
        var id = Guid.NewGuid();
        Assert.Equal(VelocitySnapshot.Available(1, 100), await fixture.Observe(0, 100, id));
        Assert.Equal(VelocitySnapshot.Available(1, 100), await fixture.Observe(0, 100, id));
        Assert.Equal(VelocitySnapshot.Available(2, 300), await fixture.Observe(1, 200));
        Assert.Equal(VelocitySnapshot.Available(2, 600), await fixture.Observe(60_000, 300));
        Assert.Equal(VelocitySnapshot.OutOfOrder(), await fixture.Observe(59_999, 999));
        Assert.Equal(VelocitySnapshot.Available(1, 900), await fixture.Observe(300_000, 400));
    }

    [RedisFact]
    public async Task Cold_window_restores_the_watermark_and_includes_exactly_the_rebuild_limit()
    {
        await using var fixture = new Fixture();
        fixture.AddHistory(-300_001, 999);
        fixture.AddHistory(-1, 100);
        fixture.AddHistory(0, 200);
        fixture.AddHistory(1, 999, VelocityStatus.OutOfOrder);

        Assert.Equal(VelocitySnapshot.OutOfOrder(), await fixture.Observe(-1, 999));
        Assert.Equal(VelocitySnapshot.Available(3, 600), await fixture.Observe(0, 300));
    }

    [RedisFact]
    public async Task Capped_window_recovers_when_old_history_leaves_the_horizon()
    {
        await using var fixture = new Fixture();
        fixture.AddHistory(-299_999, 50);
        fixture.AddHistory(-1, 100);
        fixture.AddHistory(0, 200);
        Assert.Equal(VelocitySnapshot.Rebuilding(), await fixture.Observe(0, 300));
        Assert.Equal(VelocitySnapshot.Available(1, 900), await fixture.Observe(300_000, 900));
    }

    [RedisFact]
    public async Task Unavailable_event_rejoins_next_snapshot_even_with_a_stale_ready_marker()
    {
        await using var fixture = new Fixture();
        Assert.Equal(VelocitySnapshot.Available(1, 100), await fixture.Observe(0, 100));
        fixture.AddHistory(0, 100);
        await fixture.CorruptWatermark();
        Assert.Equal(VelocitySnapshot.Unavailable(), await fixture.Observe(1, 200));
        fixture.AddHistory(1, 200, VelocityStatus.Unavailable);
        Assert.Equal(VelocitySnapshot.Available(3, 600), await fixture.Observe(2, 300));
    }

    [RedisFact]
    public async Task Reassignment_discards_uncommitted_observations()
    {
        await using var fixture = new Fixture();
        Assert.Equal(VelocitySnapshot.Available(1, 999), await fixture.Observe(2, 999));
        fixture.AddHistory(0, 100);
        fixture.Reassign();
        Assert.Equal(VelocitySnapshot.Available(2, 300), await fixture.Observe(1, 200));
    }

    private sealed class Fixture : ITransactionHistoryRepository, IAsyncDisposable
    {
        private readonly List<MonitoredTransaction> _history = [];
        private readonly string _account = $"TEST-{Guid.NewGuid():N}";
        private readonly DateTimeOffset _start = DateTimeOffset.UtcNow.AddHours(-2);
        private readonly WorkerMetrics _metrics = new();
        private readonly RedisConnection _connection;
        private readonly VelocityGeneration _generation = new();
        private readonly RedisVelocityStore _store;

        public Fixture()
        {
            var options = Options.Create(new VelocityOptions
            {
                Configuration = Environment.GetEnvironmentVariable("TX_TEST_REDIS")!,
                KeyTtlSeconds = 600,
                LazyRebuildLimit = 2,
            });
            _connection = new RedisConnection(options, NullLogger<RedisConnection>.Instance);
            _store = new RedisVelocityStore(
                options, this, _connection, _generation, _metrics, NullLogger<RedisVelocityStore>.Instance
            );
        }

        public Task<VelocitySnapshot> Observe(int milliseconds, long amount, Guid? id = null) =>
            _store.ObserveAsync(
                _account, "CAD", id ?? Guid.NewGuid(), amount, _start.AddMilliseconds(milliseconds),
                CancellationToken.None
            );

        public void Reassign() => _generation.Reset();

        public void AddHistory(int milliseconds, long amount, VelocityStatus status = VelocityStatus.Available) =>
            _history.Add(new MonitoredTransaction
            {
                MessageId = Guid.NewGuid(),
                AccountId = _account,
                Currency = "CAD",
                OccurredAt = _start.AddMilliseconds(milliseconds),
                AmountMinor = amount,
                VelocityStatus = status.ToString(),
            });

        public Task<IReadOnlyList<(Guid MessageId, DateTimeOffset OccurredAt, long AmountMinor)>> LoadRecentAsync(
            string accountId, string currency, int limit, CancellationToken cancellationToken
        ) => throw new InvalidOperationException("Velocity must use event-time history.");

        public Task<IReadOnlyList<(Guid MessageId, DateTimeOffset OccurredAt, long AmountMinor)>> LoadVelocityAsync(
            string accountId, string currency, DateTimeOffset after, int limit, CancellationToken cancellationToken
        ) => Task.FromResult<IReadOnlyList<(Guid, DateTimeOffset, long)>>(
            TransactionHistoryRepository.VelocityRows(_history.AsQueryable(), accountId, currency, after, limit)
                .AsEnumerable()
                .Select(r => (r.MessageId, r.OccurredAt, r.AmountMinor))
                .ToList()
        );

        public async Task CorruptWatermark()
        {
            var redis = await _connection.GetAsync();
            Assert.NotNull(redis);
            await redis.GetDatabase().StringSetAsync(
                _generation.WindowKey(_account, "CAD") + ":wm", "invalid", TimeSpan.FromMinutes(10)
            );
        }

        public async ValueTask DisposeAsync()
        {
            (await _connection.GetAsync())?.Dispose();
            _metrics.Dispose();
        }
    }
}
