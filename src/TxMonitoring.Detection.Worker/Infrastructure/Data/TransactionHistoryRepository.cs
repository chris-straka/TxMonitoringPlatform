using Microsoft.EntityFrameworkCore;

using TxMonitoring.Detection.Worker.Features.Diagnostics;
using TxMonitoring.Detection.Worker.Infrastructure.Data;

namespace TxMonitoring.Detection.Worker.Features.RiskPolicy;

/// <summary>
/// Reads recent history to rebuild velocity and detector state. Both warm paths use it, so
/// restarts and rebalances converge on the same Postgres rows.
/// </summary>
public interface ITransactionHistoryRepository
{
    /// <summary>
    /// Most recent rows for one identity, newest first by detection order (DetectedAt, Id),
    /// capped at <paramref name="limit"/>.
    /// </summary>
    Task<IReadOnlyList<(Guid MessageId, DateTimeOffset OccurredAt, long AmountMinor)>> LoadRecentAsync(
        string accountId,
        string currency,
        int limit,
        CancellationToken cancellationToken
    );

    /// <summary>
    /// Filter before limiting so an account's lifetime count cannot block recovery.
    /// Include later events to restore the watermark even if the first arrival is late.
    /// </summary>
    Task<IReadOnlyList<(Guid MessageId, DateTimeOffset OccurredAt, long AmountMinor)>> LoadVelocityAsync(
        string accountId,
        string currency,
        DateTimeOffset after,
        int limit,
        CancellationToken cancellationToken
    );
}

public sealed class TransactionHistoryRepository(IDbContextFactory<AppDbContext> contextFactory)
    : ITransactionHistoryRepository
{
    public async Task<IReadOnlyList<(Guid MessageId, DateTimeOffset OccurredAt, long AmountMinor)>> LoadRecentAsync(
        string accountId,
        string currency,
        int limit,
        CancellationToken cancellationToken
    )
    {
        await using var db = await contextFactory.CreateDbContextAsync(cancellationToken);
        var rows = await db
            .Transactions.Where(r => r.AccountId == accountId && r.Currency == currency)
            .OrderByDescending(r => r.DetectedAt)
            .ThenByDescending(r => r.Id)
            .Take(limit)
            .Select(r => new { r.MessageId, r.OccurredAt, r.AmountMinor })
            .ToListAsync(cancellationToken);
        return rows.Select(r => (r.MessageId, r.OccurredAt, r.AmountMinor)).ToList();
    }

    public async Task<IReadOnlyList<(Guid MessageId, DateTimeOffset OccurredAt, long AmountMinor)>> LoadVelocityAsync(
        string accountId,
        string currency,
        DateTimeOffset after,
        int limit,
        CancellationToken cancellationToken
    )
    {
        await using var db = await contextFactory.CreateDbContextAsync(cancellationToken);
        var rows = await VelocityRows(db.Transactions, accountId, currency, after, limit)
            .Select(r => new { r.MessageId, r.OccurredAt, r.AmountMinor })
            .ToListAsync(cancellationToken);
        return rows.Select(r => (r.MessageId, r.OccurredAt, r.AmountMinor)).ToList();
    }

    internal static IQueryable<MonitoredTransaction> VelocityRows(
        IQueryable<MonitoredTransaction> transactions,
        string accountId,
        string currency,
        DateTimeOffset after,
        int limit
    ) =>
        transactions
            .Where(r => r.AccountId == accountId && r.Currency == currency
                && r.OccurredAt > after && r.VelocityStatus != nameof(VelocityStatus.OutOfOrder))
            .OrderByDescending(r => r.OccurredAt)
            .ThenByDescending(r => r.Id)
            .Take(limit);
}
